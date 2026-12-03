"""Capa BRONZE: ingesta incremental con Auto Loader de los ficheros JSONL que el
generador de datos deja en el Volume `landing`.

`trigger(availableNow=True)` + checkpoint: cada ejecución procesa sólo los
ficheros nuevos y termina (batch incremental, compatible con serverless).
Re-ejecutar el job sin ficheros nuevos no duplica nada.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from .config import Settings

CORRUPT_COL = "_corrupt_record"
RESCUED_COL = "_rescued_data"

ESTADOS_SCHEMA = StructType([
    StructField("entity_id", StringType()),
    StructField("state", StringType()),
    # attributes se lee como STRING: Spark guarda el objeto JSON en texto.
    # Así un atributo nuevo no rompe la ingesta.
    StructField("attributes", StringType()),
    StructField("last_changed", StringType()),
    StructField("last_updated", StringType()),
    StructField("_extracted_at", StringType()),
    StructField(CORRUPT_COL, StringType()),
])

ENTIDADES_SCHEMA = StructType([
    StructField(c, StringType()) for c in (
        "entity_id", "friendly_name", "device_class", "unit_of_measurement",
        "state_class", "area", "domain", "_extracted_at", CORRUPT_COL)
])

DATASETS = {
    # dataset en landing -> (tabla bronze, esquema esperado)
    "estados": ("estados_raw", ESTADOS_SCHEMA),
    "entidades": ("entidades_raw", ENTIDADES_SCHEMA),
}


def read_landing_stream(spark: SparkSession, s: Settings, dataset: str, schema: StructType) -> DataFrame:
    if s.autoloader:
        reader = (spark.readStream.format("cloudFiles")           # Auto Loader (Databricks)
                  .option("cloudFiles.format", "json")
                  .option("cloudFiles.schemaLocation", s.checkpoint(f"schema_{dataset}"))
                  .option("rescuedDataColumn", RESCUED_COL))      # schema drift: campos inesperados
    else:
        # Modo local de pruebas: lector de ficheros de Spark OSS (sin rescued data)
        reader = spark.readStream.format("json").option("recursiveFileLookup", "true")
    df = (reader
          .option("columnNameOfCorruptRecord", CORRUPT_COL)       # líneas JSON corruptas
          .option("mode", "PERMISSIVE")
          .option("pathGlobFilter", "*.jsonl")
          .schema(schema)
          .load(s.landing(dataset))
          .withColumn("_source_file", F.col("_metadata.file_path"))
          .withColumn("_ingested_at", F.current_timestamp()))
    if RESCUED_COL not in df.columns:
        df = df.withColumn(RESCUED_COL, F.lit(None).cast("string"))
    return df


def ingest(spark: SparkSession, s: Settings, dataset: str) -> int:
    """Ingesta incremental de un dataset de landing a su tabla bronze.
    Devuelve el nº de filas añadidas en esta ejecución."""
    table_name, schema = DATASETS[dataset]
    target = s.fqn("bronze", table_name)
    before = spark.table(target).count()
    (read_landing_stream(spark, s, dataset, schema)
     .writeStream.format("delta")
     .option("checkpointLocation", s.checkpoint(f"bronze_{dataset}"))
     .trigger(availableNow=True)
     .toTable(target)
     .awaitTermination())
    return spark.table(target).count() - before
