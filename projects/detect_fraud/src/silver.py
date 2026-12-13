"""Silver: transacciones limpias y validadas.

Qué hace y por qué:
  - elimina duplicados EXACTOS (el CSV original trae ~1 081 filas repetidas);
  - descarta filas con cualquier nulo en vez de rellenarlas: inventar un monto sería mentir;
  - fija Class a entero y descarta valores fuera de {0, 1}, montos o tiempos negativos.

Las comprobaciones de calidad en pipelines/silver.clean.yaml verifican el resultado.
"""

from typing import Any, Optional

from loguru import logger


def clean_transactions(
    transactions: Any,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> Any:
    from pyspark.sql import functions as F

    if transactions is None:
        raise ValueError("transactions no puede ser None")

    cleaned = (
        transactions.drop("_ingested_at")
        .dropDuplicates()
        .dropna()
        .withColumn("Class", F.col("Class").cast("int"))
        .filter(F.col("Class").isin(0, 1))
        .filter((F.col("Amount") >= 0) & (F.col("Time") >= 0))
    )

    return cleaned
