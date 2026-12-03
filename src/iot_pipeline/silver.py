"""Capa SILVER.

* `silver.lecturas`: procesamiento incremental de bronze. En cada ejecución se
  toman sólo las filas de bronze con `_ingested_at` posterior a la marca de agua,
  se validan, se separan válidas/rechazadas, se deduplican y se integran con
  MERGE por la clave de negocio (entity_id, ts).
* `silver.dim_sensor`: dimensión SCD Tipo 2 alimentada por las instantáneas
  del registro de entidades.
"""
from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from . import quality
from .config import Settings
from .ops import get_watermark, set_watermark

CLAVE = ["entity_id", "ts"]
PROCESO_LECTURAS = "silver.lecturas"
PROCESO_DIM = "silver.dim_sensor"


# --------------------------------------------------------------------------- lecturas
def deduplicar(df: DataFrame) -> DataFrame:
    """Una fila por clave de negocio; gana la versión más reciente en origen
    (last_updated) y, a igualdad, la última ingestada."""
    w = Window.partitionBy(*CLAVE).orderBy(
        F.col("last_updated_ts").desc_nulls_last(), F.col("_ingested_at").desc(),
        F.col("_source_file").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def a_esquema_silver(df: DataFrame, tz: str) -> DataFrame:
    return df.select(
        "entity_id", "ts",
        F.to_date(F.from_utc_timestamp("ts", tz)).alias("fecha"),
        "valor", "unidad", "magnitud",
        F.col("state").alias("estado_original"), "unidad_original",
        F.col("last_updated_ts").alias("last_updated"),
        "_ingested_at",
        F.current_timestamp().alias("_procesado_en"),
    )


def merge_lecturas(spark: SparkSession, s: Settings, df: DataFrame) -> dict[str, int]:
    """MERGE idempotente: inserta claves nuevas y actualiza sólo si la versión
    entrante es más reciente (corrección en origen). Los re-envíos idénticos
    no producen cambios. Devuelve las métricas del commit."""
    target = DeltaTable.forName(spark, s.fqn("silver", "lecturas"))
    (target.alias("t")
     .merge(df.alias("s"), "t.entity_id = s.entity_id AND t.ts = s.ts")
     .whenMatchedUpdateAll(condition="""
         s.last_updated > t.last_updated
         OR (s.last_updated = t.last_updated AND s.valor <> t.valor)""")
     .whenNotMatchedInsertAll()
     .execute())
    return ultimas_metricas_merge(spark, s.fqn("silver", "lecturas"))


def ultimas_metricas_merge(spark: SparkSession, table: str) -> dict[str, int]:
    """operationMetrics del último commit (equivale a DESCRIBE HISTORY ... LIMIT 1)."""
    row = DeltaTable.forName(spark, table).history(1).select("operation", "operationMetrics").first()
    if row is None or row["operation"] != "MERGE":
        return {}
    return {k: int(v) for k, v in (row["operationMetrics"] or {}).items() if str(v).isdigit()}


def procesar_lecturas(spark: SparkSession, s: Settings, run_id: str) -> int:
    """bronze.estados_raw -> silver.lecturas (+ rechazadas + métricas).
    Devuelve el nº de filas de bronze procesadas."""
    wm = get_watermark(spark, s, PROCESO_LECTURAS)
    nuevos = spark.table(s.fqn("bronze", "estados_raw"))
    if wm is not None:
        nuevos = nuevos.filter(F.col("_ingested_at") > F.lit(wm))
    nuevo_wm = nuevos.agg(F.max("_ingested_at")).first()[0]
    if nuevo_wm is None:
        print("  silver.lecturas: sin datos nuevos en bronze")
        return 0
    # Se fija el límite superior para no procesar filas que lleguen durante la ejecución
    nuevos = nuevos.filter(F.col("_ingested_at") <= F.lit(nuevo_wm))

    validado = quality.preparar(nuevos)

    # 1) Rechazados -> cuarentena con motivos
    (validado.filter(~F.col("es_valido"))
     .select("entity_id", "state", "attributes", "last_changed", "motivos",
             "_corrupt_record", "_source_file", "_ingested_at",
             F.lit(run_id).alias("_run_id"), F.current_timestamp().alias("_rechazado_en"))
     .write.format("delta").mode("append").saveAsTable(s.fqn("silver", "lecturas_rechazadas")))

    # 2) Válidos -> dedup + MERGE
    unicos = deduplicar(validado.filter("es_valido"))
    mm = merge_lecturas(spark, s, a_esquema_silver(unicos, s.timezone))

    # 3) Métricas de calidad de la ejecución
    agg = validado.agg(F.count("*").alias("n"),
                       F.sum(F.col("es_valido").cast("int")).alias("ok")).first()
    n_in, n_ok = int(agg["n"]), int(agg["ok"] or 0)
    n_unicos = unicos.count()
    ins, upd = mm.get("numTargetRowsInserted", 0), mm.get("numTargetRowsUpdated", 0)
    fila = (run_id, s.fqn("silver", "lecturas"), n_in, n_ok, n_in - n_ok, n_ok - n_unicos,
            ins, upd, n_unicos - ins - upd, quality.conteo_por_regla(validado))
    (spark.createDataFrame([fila],
        "run_id string, tabla string, filas_entrada bigint, filas_validas bigint, "
        "filas_rechazadas bigint, duplicados_lote bigint, filas_insertadas bigint, "
        "filas_actualizadas bigint, ya_existentes bigint, fallos_por_regla map<string,bigint>")
     .withColumn("registrado_en", F.current_timestamp())
     .write.format("delta").mode("append").saveAsTable(s.fqn("ops", "metricas_calidad")))

    set_watermark(spark, s, PROCESO_LECTURAS, nuevo_wm)
    print(f"  silver.lecturas: entrada={n_in} válidas={n_ok} rechazadas={n_in - n_ok} "
          f"dup_lote={n_ok - n_unicos} insertadas={ins} actualizadas={upd} "
          f"ya_existentes={n_unicos - ins - upd}")
    return n_in


# --------------------------------------------------------------------------- dim_sensor (SCD2)
ATRIBUTOS_SCD2 = ["nombre", "area", "magnitud", "unidad", "state_class"]


def normalizar_entidades(df: DataFrame) -> DataFrame:
    """bronze.entidades_raw -> instantáneas tipadas con hash de atributos."""
    return (df.filter(F.col("_corrupt_record").isNull() & F.col("entity_id").isNotNull())
            .select(
                "entity_id",
                F.col("friendly_name").alias("nombre"),
                F.coalesce(F.col("area"), F.lit("sin_area")).alias("area"),
                F.col("device_class").alias("magnitud"),
                F.col("unit_of_measurement").alias("unidad"),
                "state_class",
                F.coalesce(F.col("domain"), F.split("entity_id", r"\.").getItem(0)).alias("dominio"),
                F.expr("try_cast(_extracted_at AS TIMESTAMP)").alias("snapshot_ts"))
            .filter(F.col("snapshot_ts").isNotNull())
            .withColumn("hash_atributos", F.sha2(F.concat_ws(
                "||", *[F.coalesce(F.col(c), F.lit("∅")) for c in ATRIBUTOS_SCD2]), 256)))


def aplicar_scd2(spark: SparkSession, s: Settings, snapshot: DataFrame) -> None:
    """Aplica UNA instantánea (una fila por entity_id) a la dimensión SCD2.

    Técnica de "staged updates": las filas con cambios aparecen dos veces,
    una con merge_key = entity_id (cierra la versión vigente) y otra con
    merge_key NULL (inserta la nueva versión). Sensores sin cambios no se tocan.
    """
    dim = DeltaTable.forName(spark, s.fqn("silver", "dim_sensor"))
    actual = spark.table(s.fqn("silver", "dim_sensor")).filter("es_actual")

    cambios = (snapshot.alias("n")
               .join(actual.alias("a"), "entity_id")
               .filter("n.hash_atributos <> a.hash_atributos")
               .select("n.*"))
    staged = (snapshot.withColumn("merge_key", F.col("entity_id"))
              .unionByName(cambios.withColumn("merge_key", F.lit(None).cast("string"))))

    (dim.alias("d")
     .merge(staged.alias("u"), "d.entity_id = u.merge_key AND d.es_actual")
     .whenMatchedUpdate(
         condition="d.hash_atributos <> u.hash_atributos",
         set={"valido_hasta": "u.snapshot_ts", "es_actual": "false"})
     .whenNotMatchedInsert(values={
         "sensor_sk": "xxhash64(u.entity_id, u.snapshot_ts)",
         "entity_id": "u.entity_id", "nombre": "u.nombre", "area": "u.area",
         "magnitud": "u.magnitud", "unidad": "u.unidad", "state_class": "u.state_class",
         "dominio": "u.dominio", "hash_atributos": "u.hash_atributos",
         "valido_desde": "u.snapshot_ts", "valido_hasta": "CAST(NULL AS TIMESTAMP)",
         "es_actual": "true"})
     .execute())


def procesar_dim_sensor(spark: SparkSession, s: Settings) -> int:
    """Aplica en orden cronológico todas las instantáneas nuevas.
    Devuelve el nº de versiones insertadas."""
    wm = get_watermark(spark, s, PROCESO_DIM)
    nuevos = normalizar_entidades(spark.table(s.fqn("bronze", "entidades_raw")))
    if wm is not None:
        nuevos = nuevos.filter(F.col("snapshot_ts") > F.lit(wm))
    instantes = [r[0] for r in nuevos.select("snapshot_ts").distinct().orderBy("snapshot_ts").collect()]
    before = spark.table(s.fqn("silver", "dim_sensor")).count()
    for ts in instantes:
        snap = nuevos.filter(F.col("snapshot_ts") == F.lit(ts)).dropDuplicates(["entity_id"])
        aplicar_scd2(spark, s, snap)
    if instantes:
        set_watermark(spark, s, PROCESO_DIM, instantes[-1])
    insertadas = spark.table(s.fqn("silver", "dim_sensor")).count() - before
    print(f"  silver.dim_sensor: instantáneas={len(instantes)} versiones_nuevas={insertadas}")
    return insertadas
