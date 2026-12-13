"""Gold: features para el modelo.

Solo se derivan columnas de cada fila (nada que mire a otras filas ni a la etiqueta),
así que no hay fuga de información hacia el modelo.

Time NO es una feature: se conserva para el split temporal. Ojo: el dataset no trae
fecha/hora reales, solo segundos desde la primera transacción. Hour_of_day es por eso una
hora RELATIVA al inicio de los datos, no una hora del reloj.
"""

from typing import Any, Optional

V_COLUMNS = [f"V{i}" for i in range(1, 29)]


def build_features(
    transactions: Any,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> Any:
    from pyspark.sql import functions as F

    if transactions is None:
        raise ValueError("transactions no puede ser None")

    hour = (F.col("Time") % 86400) / 3600.0
    return transactions.select(
        F.col("Time"),                                              # solo para el split
        hour.alias("Hour_of_day"),
        ((hour >= 0) & (hour < 6)).cast("int").alias("Is_night"),
        F.log1p(F.col("Amount")).alias("Log_Amount"),
        (F.col("Amount") == 0).cast("int").alias("Is_zero_amount"),
        *[F.col(c) for c in V_COLUMNS],
        F.col("Class"),
    )
