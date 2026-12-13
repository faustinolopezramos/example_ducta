"""Modelo de detección de fraude: XGBoost frente a un baseline.

Clase positiva: fraude (Class = 1), que es ~0,17 % de las filas. Con esa proporción la
exactitud no sirve (un modelo que diga "nunca fraude" acierta el 99,8 %), así que la métrica
principal es el área bajo la curva precisión-recall (PR AUC, average precision).

Hábitos que este módulo mantiene:
  1. el split temporal lo declara pipelines/ml.fraud_detection.yaml, con la semilla del proyecto;
  2. los hiperparámetros vienen solo del bloque `hyperparams` del pipeline (y de `--hyperparams`
     en una ejecución): aquí no hay una segunda copia que pueda desincronizarse;
  3. dos referencias: predecir siempre la proporción de fraude (la cota mínima, que casi cualquier
     modelo supera) y una regresión logística (la que de verdad hay que batir). El modelo solo se
     registra si supera a ambas;
  4. el test se evalúa UNA vez, después de elegir el modelo con validación, y se informa con un
     intervalo: con unas decenas de fraudes, tres decimales de PR AUC prometen más de lo que hay.
"""

from typing import Any

import pandas as pd
from loguru import logger

# Imported with the module, not inside the node: `ducta check` imports every node function,
# so a missing XGBoost (or, on macOS, its libomp) is reported before the run instead of
# after Bronze, Silver and Gold have run.
from xgboost import XGBClassifier

TARGET = "Class"
TIME_COL = "Time"              # usado para el split, nunca como feature
MIN_PR_AUC_GAIN = 0.10         # val PR AUC debe superar al baseline en al menos este margen
MIN_ROC_AUC = 0.90             # y la ROC AUC de validación debe llegar a este valor
MIN_FRAUD_PER_SPLIT = 20       # menos casos de fraude que esto no permite evaluar nada
BOOTSTRAP_ROUNDS = 300         # remuestreos para el intervalo del PR AUC de test


def _bootstrap_ci(y_true, proba, seed: int, rounds: int = BOOTSTRAP_ROUNDS):
    """Intervalo del 95 % del PR AUC por bootstrap estratificado (fraudes y no fraudes por separado)."""
    import numpy as np
    from sklearn.metrics import average_precision_score

    rng = np.random.default_rng(seed)
    y_true = np.asarray(y_true)
    proba = np.asarray(proba)
    positives, negatives = np.flatnonzero(y_true == 1), np.flatnonzero(y_true == 0)
    scores = []
    for _ in range(rounds):
        pick = np.concatenate(
            [
                rng.choice(positives, size=len(positives), replace=True),
                rng.choice(negatives, size=len(negatives), replace=True),
            ]
        )
        scores.append(average_precision_score(y_true[pick], proba[pick]))
    low, high = np.percentile(scores, [2.5, 97.5])
    return float(low), float(high)


def train_fraud_model(features: Any, ml_context: Any = None) -> Any:
    from sklearn.dummy import DummyClassifier
    from sklearn.linear_model import LogisticRegression
    from sklearn.metrics import (
        average_precision_score,
        f1_score,
        precision_score,
        recall_score,
        roc_auc_score,
    )
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler

    from ducta.mlrun import persist_model, split_dataframe

    ml_context = ml_context or {}
    seed = int(ml_context.get("node_seed", 42))
    params = dict(ml_context.get("hyperparams") or {})

    if hasattr(features, "toPandas"):
        features = features.toPandas()

    # El split está declarado en el pipeline; ml_context lo registra en el certificado.
    train_df, val_df, test_df = split_dataframe(
        features, ml_context.get("split"), default_seed=seed, ml_context=ml_context
    )

    feature_cols = [c for c in features.columns if c not in (TARGET, TIME_COL)]
    x_train, y_train = train_df[feature_cols], train_df[TARGET].astype(int)
    x_val, y_val = val_df[feature_cols], val_df[TARGET].astype(int)
    x_test, y_test = test_df[feature_cols], test_df[TARGET].astype(int)

    for name, y in (("train", y_train), ("val", y_val), ("test", y_test)):
        if int(y.sum()) < MIN_FRAUD_PER_SPLIT:
            raise ValueError(
                f"Solo {int(y.sum())} casos de fraude en {name}; mínimo {MIN_FRAUD_PER_SPLIT}"
            )

    # Con clases muy desbalanceadas, pesar la clase fraude evita que el modelo ignore los casos raros.
    scale_pos_weight = float((y_train == 0).sum()) / float(y_train.sum())

    baseline = DummyClassifier(strategy="prior").fit(x_train, y_train)
    baseline_pr = average_precision_score(y_val, baseline.predict_proba(x_val)[:, 1])

    # El baseline anterior vale lo que la proporción de fraude (~0,001): cualquier modelo lo
    # supera por mucho. Una regresión logística con las mismas features es la referencia útil.
    reference = make_pipeline(
        StandardScaler(), LogisticRegression(max_iter=2000, class_weight="balanced")
    ).fit(x_train, y_train)
    reference_pr = average_precision_score(y_val, reference.predict_proba(x_val)[:, 1])

    model = XGBClassifier(
        **params,
        scale_pos_weight=scale_pos_weight,
        random_state=seed,
        n_jobs=-1,
    )
    model.fit(x_train, y_train)

    val_proba = model.predict_proba(x_val)[:, 1]
    val_pr = average_precision_score(y_val, val_proba)
    val_roc = roc_auc_score(y_val, val_proba)
    logger.info(
        "Validación: PR AUC {:.4f} (baseline {:.4f}, regresión logística {:.4f}), ROC AUC {:.4f}",
        val_pr, baseline_pr, reference_pr, val_roc,
    )

    # Puerta: relativa al baseline, a la regresión logística y a un mínimo absoluto. Sin todas,
    # no se registra.
    if (
        val_pr < baseline_pr + MIN_PR_AUC_GAIN
        or val_pr < reference_pr
        or val_roc < MIN_ROC_AUC
    ):
        raise ValueError(
            f"El modelo no supera la puerta: PR AUC val {val_pr:.4f} vs baseline "
            f"{baseline_pr:.4f} + {MIN_PR_AUC_GAIN} y regresión logística {reference_pr:.4f}; "
            f"ROC AUC val {val_roc:.4f} (mínimo {MIN_ROC_AUC})"
        )

    # Test: se puntúa una sola vez, con el modelo ya elegido.
    test_proba = model.predict_proba(x_test)[:, 1]
    test_pred = (test_proba >= 0.5).astype(int)
    ci_low, ci_high = _bootstrap_ci(y_test, test_proba, seed)
    metrics = {
        "val_pr_auc": float(val_pr),
        "val_roc_auc": float(val_roc),
        "baseline_pr_auc": float(baseline_pr),
        "reference_logreg_val_pr_auc": float(reference_pr),
        "test_pr_auc": float(average_precision_score(y_test, test_proba)),
        "test_pr_auc_ci95_low": ci_low,
        "test_pr_auc_ci95_high": ci_high,
        "test_roc_auc": float(roc_auc_score(y_test, test_proba)),
        "test_precision_at_0_5": float(precision_score(y_test, test_pred, zero_division=0)),
        "test_recall_at_0_5": float(recall_score(y_test, test_pred, zero_division=0)),
        "test_f1_at_0_5": float(f1_score(y_test, test_pred, zero_division=0)),
        "fraud_cases_val": int(y_val.sum()),
        "fraud_cases_test": int(y_test.sum()),
        "scale_pos_weight": scale_pos_weight,
    }
    logger.info("Test: {}", {k: round(v, 4) if isinstance(v, float) else v for k, v in metrics.items()})

    persist_model(
        model,
        ml_context,
        name="fraud-detection-model",
        framework="xgboost",
        metrics=metrics,
        hyperparameters=params,
        X=x_train,
        y=y_train,
    )
    return pd.DataFrame([metrics])
