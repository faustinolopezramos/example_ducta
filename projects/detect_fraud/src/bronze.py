"""Bronze: el CSV tal como llegó, con una columna de metadatos de ingesta.

No limpia nada: si Bronze cambiara los datos, nunca podríamos demostrar qué decía la fuente.
"""

from typing import Any, Optional

from loguru import logger


def land_transactions(
    raw: Any,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> Any:
    from pyspark.sql import functions as F

    if raw is None:
        raise ValueError("No hay datos de origen (source.creditcard_csv)")

    landed = raw.withColumn("_ingested_at", F.current_timestamp())
    return landed
