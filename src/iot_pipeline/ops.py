"""Utilidades operativas: marcas de agua y registro de ejecuciones."""
from __future__ import annotations

from datetime import datetime

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from .config import Settings


def get_watermark(spark: SparkSession, s: Settings, proceso: str):
    row = (spark.table(s.fqn("ops", "watermarks"))
           .filter(F.col("proceso") == proceso).select("valor").first())
    return row["valor"] if row else None


def set_watermark(spark: SparkSession, s: Settings, proceso: str, valor) -> None:
    src = spark.createDataFrame([(proceso, valor)], "proceso string, valor timestamp") \
               .withColumn("actualizado_en", F.current_timestamp())
    (DeltaTable.forName(spark, s.fqn("ops", "watermarks")).alias("t")
     .merge(src.alias("s"), "t.proceso = s.proceso")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())


def log_ejecucion(spark: SparkSession, s: Settings, *, run_id: str, tarea: str, intento: int,
                  estado: str, inicio: datetime, fin: datetime, filas: int | None = None,
                  error: str | None = None) -> None:
    spark.createDataFrame(
        [(run_id, tarea, intento, estado, inicio, fin, (fin - inicio).total_seconds(),
          filas, (error or "")[:2000] or None, s.env)],
        "run_id string, tarea string, intento int, estado string, inicio timestamp, "
        "fin timestamp, duracion_s double, filas bigint, error string, entorno string",
    ).write.format("delta").mode("append").saveAsTable(s.fqn("ops", "ejecuciones"))
