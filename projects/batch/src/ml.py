"""Feature assembly and training for the three XGBoost models.

Each ``train_*`` node does what is particular to its model — encode its categoricals and
choose its estimator — and hands the rest to ``ducta.mlrun.train_with_search``: the split
the pipeline file declares, the search space in ``hyperparams.yaml``, evaluation on the
held-out rows, the baseline gate, metric logging and registration.

``build_run_leaderboard`` trains nothing: it writes one table of every run of the three.

The tables these nodes return carry every row with its prediction and a ``Dataset_Split``
column (``train`` / ``test``): a score computed over all of them would include rows the
model memorised, and this says which rows to use.
"""

from typing import Any, List

import numpy as np
import pandas as pd
import pyspark.sql.functions as f
import xgboost as xgb
from loguru import logger
from pyspark.sql import DataFrame

from ducta.mlrun import train_with_search

_FALLBACK_SEED = 42
SPLIT_COLUMN = "Dataset_Split"


def _node_seed(ml_context: Any) -> int:
    """The deterministic per-node seed Ducta hands every node (42 outside a run)."""
    return int((ml_context.get("node_seed") if ml_context is not None else None) or _FALLBACK_SEED)


def _to_pandas(df: DataFrame, seed: int = _FALLBACK_SEED, max_rows: int = 1_000_000) -> pd.DataFrame:
    n = df.count()
    if n > max_rows:
        logger.warning(f"Sampling {max_rows} of {n} rows.")
        return df.sample(fraction=max_rows / n, seed=seed).toPandas()
    return df.toPandas()


def _result_table(spark_source: DataFrame, scored: pd.DataFrame, result: Any) -> DataFrame:
    """The scored rows as a Spark DataFrame, each tagged train or test.

    A missing text value goes to Spark as None. On pandas 3 (Python 3.15) it is NaN, and
    Spark's row-by-row conversion would write it as the text "nan".
    """
    frame = result.partition_frame(scored, column=SPLIT_COLUMN)
    for col in frame.columns[frame.dtypes.map(pd.api.types.is_string_dtype)]:
        frame[col] = frame[col].astype(object).where(frame[col].notna(), None)
    return spark_source.sparkSession.createDataFrame(frame)


# Predicting the final grade G3 from everything known before it is awarded.
#
# `Performance_Score` and `Grade_Avg` are deliberately EXCLUDED. Both are
# computed in the Gold layer from G3 itself (`Grade_Avg = (G1+G2+G3)/3`, and
# `Performance_Score` is a weighted function of `Grade_Avg`), so including
# either leaks the answer into the inputs: the model scores near-perfectly in
# training and collapses in production, where G3 is exactly the unknown.
#
# G1 and G2 stay. They are genuinely prior information — grades from earlier
# marking periods, available before G3 exists — so using them is forecasting,
# not leakage.
PERFORMANCE_FEATURES = [
    "school", "sex", "age", "Medu", "Fedu", "Mjob", "Fjob",
    "studytime", "failures", "absences",
    "G1", "G2",
    "traveltime", "goout", "health", "Dalc", "Walc",
    "higher", "internet", "romantic", "activities",
    "famrel", "freetime", "nursery",
    "Alcohol_Risk",
]

CAT_FEATURES_PERF = [
    "school", "sex", "Mjob", "Fjob",
    "higher", "internet", "romantic", "activities", "nursery",
]

PERF_TARGET = "G3"


def _encode_cat(df: pd.DataFrame, cat_cols: List[str]) -> pd.DataFrame:
    for c in cat_cols:
        if c in df.columns:
            df[c] = df[c].astype("category").cat.codes
    return df


def prepare_performance_features(
    student_summary: DataFrame, **kwargs,
) -> DataFrame:
    if student_summary is None:
        raise ValueError("student_summary cannot be None")

    actual = set(student_summary.columns)
    missing = [c for c in PERFORMANCE_FEATURES + [PERF_TARGET] if c not in actual]
    if missing:
        logger.warning(f"Missing columns (ignored): {missing}")

    cols = [c for c in PERFORMANCE_FEATURES + [PERF_TARGET] if c in actual]
    df = student_summary.select(*cols).dropna(subset=[PERF_TARGET])

    null_count = df.filter(f.col(PERF_TARGET).isNull()).count()
    if null_count > 0:
        raise ValueError(f"Target G3 has {null_count} null values")

    logger.info(f"Performance features: {df.count()} records, {len(cols)} columns")
    return df

def train_performance_model(
    performance_features: DataFrame,
    ml_context=None,
    **kwargs,
) -> DataFrame:
    seed = _node_seed(ml_context)
    pdf = _to_pandas(performance_features, seed=seed)

    available_features = [c for c in PERFORMANCE_FEATURES if c in pdf.columns]
    pdf = _encode_cat(pdf, CAT_FEATURES_PERF)
    pdf = pdf.dropna(subset=[PERF_TARGET] + available_features)

    X = pdf[available_features].copy()
    for c in X.select_dtypes(include="object").columns:
        X[c] = X[c].astype("category").cat.codes
    y = pdf[PERF_TARGET]

    # The mean predictor is the bar: a model that cannot beat it has learned nothing.
    result = train_with_search(
        xgb.XGBRegressor(random_state=seed, verbosity=0),
        X,
        y,
        ml_context,
        task="regression",
        baseline_metric="mae",
        name="student_performance_model",
        framework="xgboost",
    )
    logger.info(
        "RMSE={:.4f} MAE={:.4f} R2={:.4f}",
        result.metrics["test_rmse"],
        result.metrics["test_mae"],
        result.metrics["test_r2"],
    )

    scored = pdf.copy()
    scored["G3_Predicted"] = result.model.predict(X)
    scored["G3_Error"] = np.abs(scored[PERF_TARGET] - scored["G3_Predicted"])
    return _result_table(performance_features, scored, result)


# Early warning: flag a student as at-risk from *context*, not from the
# definition of risk.
#
# The Gold layer defines the target as a deterministic rule:
#
#     At_Risk = (failures >= 2) OR (Dalc >= 3 OR Walc >= 3) OR (absences >= 10)
#
# so `failures`, `absences`, `Dalc` and `Walc` are EXCLUDED here. Feeding them
# in would not be a hard learning problem — the model would simply rediscover
# the three thresholds, report ~1.00 AUC, and teach nothing. Worse, it would be
# useless in the field: by the time a student has accumulated two failures and
# ten absences, the early warning has already arrived too late.
#
# What remains are upstream signals — study habits, family context, social
# patterns, earlier grades — that correlate with the drivers without encoding
# them. That makes this a genuine prediction with an honest, sub-perfect score.
RISK_FEATURES = [
    "school", "sex", "age", "Medu", "Fedu",
    "studytime",
    "G1", "G2",
    "traveltime", "goout", "health",
    "higher", "internet", "romantic", "activities",
    "famrel", "freetime",
]

CAT_FEATURES_RISK = [
    "school", "sex", "higher", "internet", "romantic", "activities",
]

RISK_TARGET = "At_Risk"


def prepare_risk_features(
    student_summary: DataFrame, **kwargs,
) -> DataFrame:
    if student_summary is None:
        raise ValueError("student_summary cannot be None")

    actual = set(student_summary.columns)
    needed = [c for c in RISK_FEATURES + [RISK_TARGET] if c not in actual]
    if needed:
        logger.warning(f"Missing columns (ignored): {needed}")

    cols = [c for c in RISK_FEATURES + [RISK_TARGET] if c in actual]
    df = student_summary.select(*cols)

    logger.info(f"Risk features: {df.count()} records, {len(cols)} columns")
    return df

def train_risk_model(
    risk_features: DataFrame,
    ml_context=None,
    **kwargs,
) -> DataFrame:
    seed = _node_seed(ml_context)
    pdf = _to_pandas(risk_features, seed=seed)

    available_features = [c for c in RISK_FEATURES if c in pdf.columns]
    pdf = _encode_cat(pdf, CAT_FEATURES_RISK)
    pdf = pdf.dropna(subset=[RISK_TARGET])

    X = pdf[available_features].copy()
    for c in X.select_dtypes(include="object").columns:
        X[c] = X[c].astype("category").cat.codes
    X = X.fillna(X.median(numeric_only=True))
    y = pdf[RISK_TARGET].astype(int)

    pos_ratio = float(y.mean())
    logger.info(f"Target distribution: {pos_ratio:.2%} positive")

    # Gated on AUC-ROC, not F1. At_Risk is 53% positive and the majority class is the
    # positive one, so "flag every student" scores F1 = 0.69 and would beat this model's
    # F1 while being useless. AUC measures the ranking an early-warning list is used for,
    # and the trivial reference for it is a coin flip: 0.5. F1, precision and recall stay
    # in the metrics (and the run certificate), so the weak fixed-threshold behaviour
    # remains visible. min_delta keeps it an honest bar: a real margin, not rounding.
    result = train_with_search(
        xgb.XGBClassifier(
            scale_pos_weight=float((1 - pos_ratio) / max(pos_ratio, 0.01)),
            eval_metric="auc",
            random_state=seed,
            verbosity=0,
        ),
        X,
        y,
        ml_context,
        task="classification",
        baseline_metric="auc_roc",
        min_delta=0.05,
        extra_baselines={"baseline_auc_roc": 0.5},
        name="student_risk_model",
        framework="xgboost",
    )
    logger.info(
        "AUC-ROC={:.4f} F1={:.4f} Recall={:.4f}",
        result.metrics["test_auc"],
        result.metrics["test_f1"],
        result.metrics["test_recall"],
    )

    scored = pdf.copy()
    scored["At_Risk_Probability"] = result.model.predict_proba(X)[:, 1]
    scored["At_Risk_Predicted"] = result.model.predict(X).astype(int)
    return _result_table(risk_features, scored, result)


# Will this programme land in the most expensive quartile of destinations,
# judged from its country and shape rather than from its price?
#
# This is the feature set that needed the most care, because the target is not
# an independent fact — the Gold layer *defines* it as arithmetic on the cost
# columns:
#
#     Total_Program_Cost = Tuition*Duration + Rent*12*Duration
#                          + Insurance*Duration + Visa_Fee
#     High_Cost_Country  = Total_Program_Cost > p75(Total_Program_Cost)
#
# The original feature set included `Total_Program_Cost` itself, plus
# `Total_Tuition` and `Total_Living_Cost`, which sum back to it exactly. That is
# not a prediction problem at all: the model just has to rediscover a threshold
# it was handed, and reports a perfect score for doing so.
#
# So every cost component is excluded and only properties of the destination and
# the programme's shape remain:
#
#   Living_Cost_Index  cost of living in the city, independent of this tuition
#   Exchange_Rate      local currency strength
#   Duration_Months    how long the programme runs (it multiplies tuition and rent
#                      in the formula above, so it is not independent of the target;
#                      dropping it moves the score by well under 0.01 AUC)
#   Level              Undergraduate / Masters / Doctorate
#
# A caution about what the headline score measures. Living_Cost_Index and
# Exchange_Rate are constant within a city and a country, so together they
# fingerprint the place, and 63 of the 71 countries have a single value of the
# target. The held-out rows of the pipeline's random split mostly come from places the
# model has already seen, so its AUC largely measures how well it recognises them.
# What it can say about a country it has never seen is the separate metric
# `auc_roc_unseen_countries`, computed by cross-validation with every country held
# out in turn — that is the figure to quote for a new destination.
COUNTRY_FEATURES = [
    "Living_Cost_Index", "Exchange_Rate", "Duration_Months", "Level",
]

CAT_FEATURES_COUNTRY = ["Level"]

COUNTRY_TARGET = "High_Cost_Country"

#: Carried in the feature table to group rows by place; never a model feature.
COUNTRY_GROUP = "Country"


def _log_extra_metric(ml_context: Any, key: str, value: float) -> None:
    """Best-effort: record one more metric on the tracked run, as train_with_search does."""
    mlops = ml_context.get("mlops_context") if ml_context is not None else None
    run_id = ml_context.get("mlops_run_id") if ml_context is not None else None
    tracker = getattr(mlops, "experiment_tracker", None) if mlops else None
    if tracker is None or not run_id:
        return
    try:
        tracker.log_metric(run_id, key, float(value))
    except Exception as error:  # noqa: BLE001 — tracking must not fail a training run
        logger.warning("Could not log metric {} to run {}: {}", key, run_id, error)


def _auc_unseen_countries(
    X: pd.DataFrame, y: pd.Series, groups: pd.Series, params: dict, scale_pos_weight: float, seed: int,
) -> float:
    """AUC-ROC when every prediction is for a country the model was not trained on."""
    from sklearn.metrics import roc_auc_score
    from sklearn.model_selection import GroupKFold, cross_val_predict

    model = xgb.XGBClassifier(
        **params, scale_pos_weight=scale_pos_weight, random_state=seed, verbosity=0,
    )
    scores = cross_val_predict(
        model, X, y, groups=groups, cv=GroupKFold(n_splits=5), method="predict_proba",
    )[:, 1]
    return float(roc_auc_score(y, scores))


def prepare_country_features(
    education_cost_summary: DataFrame, **kwargs,
) -> DataFrame:
    if education_cost_summary is None:
        raise ValueError("education_cost_summary cannot be None")

    actual = set(education_cost_summary.columns)
    wanted = COUNTRY_FEATURES + [COUNTRY_TARGET, COUNTRY_GROUP]
    missing = [c for c in wanted if c not in actual]
    if missing:
        logger.warning(f"Missing columns (ignored): {missing}")

    cols = [c for c in wanted if c in actual]
    df = education_cost_summary.select(*cols).dropna()

    logger.info(f"Country features: {df.count()} programmes, {len(cols)} columns")
    return df

def train_country_model(
    country_features: DataFrame,
    ml_context=None,
    **kwargs,
) -> DataFrame:
    seed = _node_seed(ml_context)
    pdf = _to_pandas(country_features, seed=seed)

    # `Level` arrives as a string (Undergraduate/Masters/Doctorate); encode it the same
    # way the other two models encode their categoricals.
    pdf = _encode_cat(pdf, CAT_FEATURES_COUNTRY)
    available_features = [c for c in COUNTRY_FEATURES if c in pdf.columns]
    pdf = pdf.dropna(subset=[COUNTRY_TARGET, COUNTRY_GROUP] + available_features)

    X = pdf[available_features].copy()
    y = pdf[COUNTRY_TARGET].astype(int)

    pos_ratio = float(y.mean())
    logger.info(f"Target distribution: {pos_ratio:.2%} high-cost programmes")

    # AUC-ROC again, for the mirror reason: High_Cost_Country is about a quarter positive, so the
    # trivial predictor never predicts positive and its F1 is exactly 0 — a bar every
    # model clears. AUC against a coin flip can actually be failed. min_delta is higher
    # than the risk model's because this task is easier: cost tracks the destination's
    # cost of living, the programme length and the level closely enough that a weak model
    # would still beat random by a little. The margin has to mean something.
    result = train_with_search(
        xgb.XGBClassifier(
            scale_pos_weight=float((1 - pos_ratio) / max(pos_ratio, 0.01)),
            eval_metric="auc",
            random_state=seed,
            verbosity=0,
        ),
        X,
        y,
        ml_context,
        task="classification",
        baseline_metric="auc_roc",
        min_delta=0.15,
        extra_baselines={"baseline_auc_roc": 0.5},
        name="country_classifier_model",
        framework="xgboost",
    )
    logger.info("AUC-ROC={:.4f} F1={:.4f}", result.metrics["test_auc"], result.metrics["test_f1"])

    # The same model with the winning hyperparameters, scored only on countries it was
    # not trained on (see the note above COUNTRY_FEATURES).
    auc_unseen = _auc_unseen_countries(
        X, y, pdf[COUNTRY_GROUP], result.best_params,
        scale_pos_weight=float((1 - pos_ratio) / max(pos_ratio, 0.01)), seed=seed,
    )
    result.metrics["auc_roc_unseen_countries"] = auc_unseen
    _log_extra_metric(ml_context, "auc_roc_unseen_countries", auc_unseen)
    logger.info("AUC-ROC on unseen countries (5-fold, grouped by Country)={:.4f}", auc_unseen)

    scored = pdf.copy()
    scored["High_Cost_Probability"] = result.model.predict_proba(X)[:, 1]
    scored["High_Cost_Predicted"] = result.model.predict(X).astype(int)
    return _result_table(country_features, scored, result)


def build_run_leaderboard(ml_context: Any = None, **kwargs) -> pd.DataFrame:
    """One row per training run: ``param_*``, ``metric_*``, the registered model, its certificate.

    Reads the tracking store and model registry the three ``ml.*`` pipelines write to
    (``settings.mlops_path``) and keeps the runs that registered a model, so the Bronze,
    Silver and Gold runs of the same chain stay out. Each pipeline has its own metrics, so
    there is no single column to rank on: sort the written table by the ``metric_*`` column
    of the model you care about (``metric_test_auc``, ``metric_test_rmse``…).
    """
    from ducta.mlrun import run_summary

    table = run_summary(ml_context)
    table = table[table["model_name"].notna()] if "model_name" in table.columns else table.iloc[0:0]
    if table.empty:
        # An empty frame has no schema for Spark to write; say what is missing instead.
        raise ValueError(
            "No trained model runs in this environment's settings.mlops_path yet: run "
            "ml.student_performance, ml.student_risk or ml.country_classifier first."
        )
    return table.sort_values(["pipeline", "started_at"], ascending=[True, False]).reset_index(drop=True)
