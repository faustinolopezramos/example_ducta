import pyspark.sql.functions as f
from pyspark.sql import DataFrame

# ── clean_education ─────────────────────────────────────────────────

#: What identifies a programme: one row each in Silver (see clean_education).
PROGRAMME_KEY = ["University", "Program", "Country", "City", "Level"]

def clean_education(education_costs: DataFrame, **kwargs) -> DataFrame:
    df = education_costs.dropDuplicates().select(
        f.regexp_replace(f.col("Duration_Years"), ",", "").cast("double").alias("Duration"),
        f.regexp_replace(f.col("Tuition_USD"), ",", "").cast("double").alias("Tuition"),
        f.regexp_replace(f.col("Rent_USD"), ",", "").cast("double").alias("Rent"),
        f.regexp_replace(f.col("Visa_Fee_USD"), ",", "").cast("double").alias("Visa_Fee"),
        f.regexp_replace(f.col("Insurance_USD"), ",", "").cast("double").alias("Insurance"),
        f.regexp_replace(f.col("Exchange_Rate"), ",", "").cast("double").alias("Exchange_Rate"),
        f.regexp_replace(f.col("Living_Cost_Index"), ",", "")
        .cast("double")
        .alias("Living_Cost_Index"),
        f.col("University"),
        f.col("Program"),
        f.col("Country"),
        f.col("City"),
        f.when(f.col("Level") == "Master", "Masters")
        .when(f.col("Level") == "PhD", "Doctorate")
        .when(f.col("Level") == "Bachelor", "Undergraduate")
        .otherwise(f.col("Level"))
        .alias("Level"),
    )

    # Optional costs default to 0. Tuition, Rent and Duration do not: the
    # pipeline's null_rate check requires them, and a value that failed to
    # parse must reach that check as a null — filled with 0 it would pass as a
    # real (free) programme and skew the high-cost threshold in Gold.
    optional_cols = ["Visa_Fee", "Insurance", "Exchange_Rate", "Living_Cost_Index"]
    df = df.na.fill(0.0, subset=optional_cols)

    df = df.filter(
        (f.col("University").isNotNull())
        & (f.col("Program").isNotNull())
        & (f.col("Country").isNotNull())
    )

    # Negative costs are impossible and dropped; nulls are kept for the check.
    for col_name in ["Tuition", "Rent", "Visa_Fee", "Insurance", "Duration", "Living_Cost_Index"]:
        df = df.filter(f.col(col_name).isNull() | (f.col(col_name) >= 0.0))

    # The source lists some programmes twice with different prices (e.g. the same
    # PhD at 33,000 and 34,000). dropDuplicates() only removes identical rows, so
    # these survive and Gold would count the programme twice. One row per
    # programme, with the average of what the source says; a cost that is null
    # in every record stays null for the check.
    numeric = [
        "Duration", "Tuition", "Rent", "Visa_Fee", "Insurance",
        "Exchange_Rate", "Living_Cost_Index",
    ]
    return df.groupBy(*PROGRAMME_KEY).agg(
        *[f.round(f.avg(c), 2).alias(c) for c in numeric]
    ).select(*numeric, *PROGRAMME_KEY)


# ── clean_student ───────────────────────────────────────────────────

BOOL_COLS = [
    "schoolsup", "famsup", "paid", "activities",
    "nursery", "higher", "internet", "romantic",
]

CAT_COLS = [
    "school", "sex", "address", "famsize", "Pstatus",
    "Mjob", "Fjob", "reason", "guardian",
]

INT_COLS = [
    "age", "traveltime", "studytime", "failures",
    "famrel", "freetime", "goout", "Dalc", "Walc",
    "health", "absences", "G1", "G2", "G3",
    "Medu", "Fedu",
]

AGE_RANGE = (15, 22)
GRADE_RANGE = (0, 20)
SCALE_1_5 = (1, 5)

# The null_rate check on silver.clean_student (pipelines/silver.clean.yaml)
# requires zero nulls in exactly these columns. Filling a null here with 0 (as every
# other int column below does) would fabricate a real value — 0 is itself a
# valid grade — making a genuinely missing G3 indistinguishable from an
# actual zero (and defeating the whole point of the check, which could then
# never fail) and, worse, poisoning the ML regression target with fake zero
# grades. Rows missing any of these are dropped instead of filled.
CRITICAL_NO_FILL_COLS = ["age", "G1", "G2", "G3"]


def _standardize_yesno(df: DataFrame, cols: list[str]) -> DataFrame:
    for c in cols:
        df = df.withColumn(
            c,
            f.when(f.lower(f.trim(f.col(c))).isin("yes", "y", "1"), "yes")
            .when(f.lower(f.trim(f.col(c))).isin("no", "n", "0"), "no")
            .otherwise(f.lit(None)),
        )
    return df


def _validate_range(df: DataFrame, col: str, lo: int, hi: int) -> DataFrame:
    return df.filter(f.col(col).isNull() | f.col(col).between(lo, hi))


def clean_student(student: DataFrame, **kwargs) -> DataFrame:
    df = student.dropDuplicates()
    existing = set(df.columns)

    str_cols = [c for c in CAT_COLS if c in existing] + [
        c for c in BOOL_COLS if c in existing
    ]
    int_cols = [c for c in INT_COLS if c in existing]

    for c in str_cols:
        df = df.withColumn(c, f.trim(f.col(c)))

    df = _standardize_yesno(df, [c for c in BOOL_COLS if c in existing])

    for c in int_cols:
        df = df.withColumn(c, f.col(c).cast("int"))

    if "age" in existing:
        df = _validate_range(df, "age", *AGE_RANGE)
    if "G1" in existing:
        df = _validate_range(df, "G1", *GRADE_RANGE)
    if "G2" in existing:
        df = _validate_range(df, "G2", *GRADE_RANGE)
    if "G3" in existing:
        df = _validate_range(df, "G3", *GRADE_RANGE)
    if "failures" in existing:
        df = df.filter(f.col("failures").isNull() | f.col("failures").between(0, 4))
    if "absences" in existing:
        df = df.filter(f.col("absences").isNull() | (f.col("absences") >= 0))

    for c in ["famrel", "freetime", "goout", "Dalc", "Walc", "health"]:
        if c in existing:
            df = _validate_range(df, c, *SCALE_1_5)

    for c in ["traveltime", "studytime"]:
        if c in existing:
            df = _validate_range(df, c, 1, 4)

    fill_str = dict.fromkeys(str_cols, "unknown")
    fill_int_cols = [c for c in int_cols if c not in CRITICAL_NO_FILL_COLS]
    fill_int = dict.fromkeys(fill_int_cols, 0)
    df = df.na.fill({**fill_str, **fill_int})

    critical_present = [c for c in CRITICAL_NO_FILL_COLS if c in existing]
    if critical_present:
        df = df.na.drop(subset=critical_present)

    return df
