import pyspark.sql.functions as f
from loguru import logger
from pyspark.sql import DataFrame

PASS_THRESHOLD = 10
GRADE_MAX = 20
ALCOHOL_RISK_THRESHOLD = 3
ABSENCE_RISK_THRESHOLD = 10
#: Absences beyond this count as this many in Performance_Score, so its term stays in 0–1.
ABSENCE_SCORE_CAP = 50


def _validate_input_schema(df: DataFrame) -> None:
    required_cols = {
        "Tuition": "double",
        "Duration": "double",
        "Rent": "double",
        "Insurance": "double",
        "Visa_Fee": "double",
        "Country": "string",
        "City": "string",
        "University": "string",
        "Program": "string",
        "Level": "string",
    }

    actual_schema = dict(df.dtypes)
    for col, expected_type in required_cols.items():
        if col not in actual_schema:
            raise ValueError(f"Required column '{col}' not found in input")
        actual_type = actual_schema[col]
        if actual_type != expected_type:
            logger.warning(
                f"Expected type for {col}: {expected_type}, got {actual_type}. "
                "Attempting automatic cast."
            )


def transformation_education(education_cost: DataFrame, **kwargs) -> DataFrame:
    _validate_input_schema(education_cost)

    # Silver guarantees these are present: Tuition, Rent and Duration through its
    # null_rate check, Insurance and Visa_Fee by filling them with 0.
    df = education_cost
    numeric_cols = ["Tuition", "Duration", "Rent", "Insurance", "Visa_Fee"]
    for col_name in numeric_cols:
        df = df.withColumn(col_name, f.col(col_name).cast("double"))

    if "Course" in df.columns:
        key_col = f.coalesce(f.col("Course"), f.col("Program"))
    else:
        key_col = f.col("Program")

    # Total_Program_Cost is computed exactly once, here, and reused for both
    # the p75 threshold and the High_Cost_Country flag below. Previously this
    # formula was computed twice with different rounding — once as
    # round(a+b+c+d, 2) to derive the threshold, once as
    # round(a,2) + round(b,2) + c for the column actually written to Gold and
    # for the flag — which can disagree by a cent (verified: tuition=1234.565,
    # duration=1.5, rent=250.125, insurance=100.005, visa=50.0 gives 6554.10
    # vs 6554.11) and silently misclassify a row right at the p75 boundary.
    df = df.withColumn(
        "Total_Program_Cost",
        f.round(
            f.col("Tuition") * f.col("Duration")
            + (f.col("Rent") * 12 * f.col("Duration"))
            + (f.col("Insurance") * f.col("Duration"))
            + f.col("Visa_Fee"),
            2,
        ),
    ).cache()

    try:
        total_rows = df.count()
        if total_rows < 10:
            raise ValueError(
                f"Insufficient data for percentile: {total_rows} rows (need ≥10)"
            )

        costly_threshold = df.approxQuantile("Total_Program_Cost", [0.75], 0.01)[0]
        logger.info(
            f"p75 threshold for high-cost countries: ${costly_threshold:,.2f} "
            f"({total_rows} programmes)"
        )
    except Exception as e:
        logger.error(f"Percentile computation failed (check upstream data quality): {e}")
        raise ValueError(f"Cannot compute percentile: {e}") from e
    finally:
        df.unpersist()

    df = df.select(
        "*",
        f.round(f.col("Tuition") * f.col("Duration"), 2).alias("Total_Tuition"),
        f.round(
            (f.col("Rent") * 12 * f.col("Duration"))
            + (f.col("Insurance") * f.col("Duration")),
            2,
        ).alias("Total_Living_Cost"),
        f.round(
            f.col("Tuition") + (f.col("Rent") * 12) + f.col("Insurance"), 2
        ).alias("Annual_Total_Cost"),
        f.round(f.col("Rent") + (f.col("Insurance") / 12), 2).alias("Monthly_Living_Cost"),
        f.round(f.col("Duration") * 12).cast("integer").alias("Duration_Months"),
        f.when(
            f.col("Tuition").isNull() | (f.col("Tuition") == 0),
            f.lit(None).cast("double"),
        )
        .otherwise(
            f.round((f.col("Rent") * 12 + f.col("Insurance")) / f.col("Tuition"), 2)
        )
        .alias("Living_to_Tuition_Ratio"),
        f.sha2(
            f.concat_ws(
                "|", f.col("Country"), f.col("City"), f.col("University"), key_col, f.col("Level")
            ),
            256,
        ).alias("entity_id"),
        f.when(f.col("Total_Program_Cost") > costly_threshold, f.lit(1))
        .otherwise(f.lit(0))
        .cast("integer")
        .alias("High_Cost_Country"),
        f.round(
            f.when(f.col("Level") == "Masters", f.col("Tuition") / 36)
            .when(f.col("Level") == "Undergraduate", f.col("Tuition") / 30)
            .when(f.col("Level") == "Doctorate", f.col("Tuition") / 18)
            .otherwise(None),
            2,
        ).alias("Cost_per_Credit"),
    )

    return df


def transformation_student(student_cleaned: DataFrame, **kwargs) -> DataFrame:
    df = student_cleaned

    df = df.withColumn(
        "Final_Grade", f.col("G3")
    ).withColumn(
        "Passed", f.when(f.col("G3") >= PASS_THRESHOLD, 1).otherwise(0)
    ).withColumn(
        "Grade_Avg",
        f.round((f.col("G1") + f.col("G2") + f.col("G3")) / 3, 2),
    ).withColumn(
        "Grade_Improvement",
        f.when(f.col("G2").isNotNull() & f.col("G1").isNotNull(),
               f.col("G2") - f.col("G1"))
        .otherwise(f.lit(None)),
    ).withColumn(
        "Alcohol_Risk",
        f.when((f.col("Dalc") >= ALCOHOL_RISK_THRESHOLD) |
               (f.col("Walc") >= ALCOHOL_RISK_THRESHOLD), 1)
        .otherwise(0),
    ).withColumn(
        "High_Absences",
        f.when(f.col("absences") >= ABSENCE_RISK_THRESHOLD, 1)
        .otherwise(0),
    ).withColumn(
        "At_Risk",
        f.when(
            (f.col("failures") >= 2) |
            (f.col("Alcohol_Risk") == 1) |
            (f.col("High_Absences") == 1),
            1,
        ).otherwise(0),
    )

    # Every term is on a 0–1 scale. Grade_Avg is 0–20, so it is divided by
    # GRADE_MAX first; left raw it would outweigh all the other terms together.
    df = df.withColumn(
        "Performance_Score",
        f.round(
            (f.col("Grade_Avg") / GRADE_MAX) * 0.5
            + (1 - f.col("failures") / 5) * 0.2
            + (1 - f.least(f.col("absences"), f.lit(ABSENCE_SCORE_CAP)) / ABSENCE_SCORE_CAP)
            * 0.15
            + (1 - f.col("Alcohol_Risk")) * 0.1
            + f.when(f.col("higher") == "yes", 0.05).otherwise(0),
            2,
        ),
    )

    return df


# One row per university, from the study-cost records: what it offers and what it
# costs. The student records cannot take part — they come from two Portuguese
# secondary schools and share no key with these universities.
def aggregate_universities(education_cost: DataFrame, **kwargs) -> DataFrame:
    total_cost = (
        f.col("Tuition") * f.col("Duration")
        + f.col("Rent") * 12 * f.col("Duration")
        + f.col("Insurance") * f.col("Duration")
        + f.col("Visa_Fee")
    )
    return (
        education_cost.groupBy("Country", "University")
        .agg(
            f.countDistinct("Program").alias("Programs"),
            f.countDistinct("Level").alias("Levels_Offered"),
            f.count(f.lit(1)).alias("Programme_Offerings"),
            f.round(f.avg("Tuition"), 2).alias("Avg_Annual_Tuition"),
            f.round(f.min("Tuition"), 2).alias("Min_Annual_Tuition"),
            f.round(f.max("Tuition"), 2).alias("Max_Annual_Tuition"),
            f.round(f.avg("Rent"), 2).alias("Avg_Monthly_Rent"),
            f.round(f.avg("Living_Cost_Index"), 2).alias("Avg_Living_Cost_Index"),
            f.round(f.avg("Duration"), 2).alias("Avg_Duration_Years"),
            f.round(f.avg(total_cost), 2).alias("Avg_Total_Program_Cost"),
        )
        .withColumn(
            "university_id",
            f.sha2(f.concat_ws("|", f.col("Country"), f.col("University")), 256),
        )
    )
