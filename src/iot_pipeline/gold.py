"""Capa GOLD: tres data marts.

Estrategia incremental: se leen de `silver.lecturas` sólo las fechas afectadas
desde la última ejecución (marca de agua sobre `_procesado_en`) y se reescribe
ese rango con `replaceWhere`. Es idempotente: recalcular un día produce el
mismo resultado y no duplica filas.
"""
from __future__ import annotations

from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from .config import Settings
from .ops import get_watermark, set_watermark

PROCESO = "gold.marts"
TEMP_CONFORT = (20.0, 24.0)
HUM_CONFORT = (40.0, 60.0)


def rango_afectado(spark: SparkSession, s: Settings) -> tuple[date, date, object] | None:
    wm = get_watermark(spark, s, PROCESO)
    df = spark.table(s.fqn("silver", "lecturas"))
    if wm is not None:
        df = df.filter(F.col("_procesado_en") > F.lit(wm))
    row = df.agg(F.min("fecha").alias("d0"), F.max("fecha").alias("d1"),
                 F.max("_procesado_en").alias("wm")).first()
    if row["d0"] is None:
        return None
    return row["d0"], row["d1"], row["wm"]


def dim_temporal(spark: SparkSession, s: Settings) -> DataFrame:
    """Dimensión con validez efectiva: la primera versión de cada sensor se
    extiende hacia el pasado para cubrir lecturas anteriores a la 1ª instantánea."""
    w = Window.partitionBy("entity_id").orderBy("valido_desde")
    return (spark.table(s.fqn("silver", "dim_sensor"))
            .withColumn("_n", F.row_number().over(w))
            .withColumn("desde_ef", F.when(F.col("_n") == 1, F.lit("1900-01-01").cast("timestamp"))
                        .otherwise(F.col("valido_desde")))
            .withColumn("hasta_ef", F.coalesce("valido_hasta", F.lit("9999-12-31").cast("timestamp")))
            .select("entity_id", "nombre", "area", "desde_ef", "hasta_ef"))


def con_dimension(lecturas: DataFrame, dim: DataFrame) -> DataFrame:
    """Join temporal SCD2: cada lectura toma los atributos vigentes en su instante."""
    l, d = lecturas.alias("l"), dim.alias("d")
    return (l.join(d, (F.col("l.entity_id") == F.col("d.entity_id"))
                   & (F.col("l.ts") >= F.col("d.desde_ef")) & (F.col("l.ts") < F.col("d.hasta_ef")),
                   "left")
            .select("l.*", F.col("d.nombre"), F.coalesce(F.col("d.area"), F.lit("sin_area")).alias("area")))


# --------------------------------------------------------------------------- marts
def mart_sensor_horario(lect: DataFrame) -> DataFrame:
    return (lect.withColumn("hora", F.date_trunc("hour", "ts"))
            .groupBy("entity_id", "hora", "fecha", "magnitud", "unidad")
            .agg(F.round(F.avg("valor"), 3).alias("valor_medio"),
                 F.min("valor").alias("valor_min"), F.max("valor").alias("valor_max"),
                 F.count("*").alias("n_lecturas"))
            .withColumn("_actualizado_en", F.current_timestamp()))


def mart_energia_diaria(lect_con_dim: DataFrame) -> DataFrame:
    """Consumo diario a partir de contadores acumulados (kWh, total_increasing).
    Si el contador baja se interpreta como reinicio: se suma el valor nuevo."""
    w = Window.partitionBy("entity_id").orderBy("ts")
    e = (lect_con_dim.filter((F.col("magnitud") == "energy") & (F.col("unidad") == "kWh"))
         .withColumn("prev", F.lag("valor").over(w))
         .withColumn("diff", F.col("valor") - F.col("prev"))
         .withColumn("reinicio", (F.col("diff") < 0).cast("int"))
         .withColumn("incremento", F.when(F.col("prev").isNull(), F.lit(0.0))
                     .when(F.col("diff") < 0, F.col("valor")).otherwise(F.col("diff"))))
    return (e.groupBy("fecha", "entity_id")
            .agg(F.max("nombre").alias("nombre"), F.max("area").alias("area"),
                 F.round(F.sum("incremento"), 3).alias("consumo_kwh"),
                 F.sum("reinicio").cast("int").alias("reinicios_contador"),
                 F.count("*").alias("n_lecturas"))
            .withColumn("_actualizado_en", F.current_timestamp()))


def mart_confort_diario(lect_con_dim: DataFrame) -> DataFrame:
    amb = lect_con_dim.filter(F.col("magnitud").isin("temperature", "humidity", "carbon_dioxide")
                              & (F.col("area") != "exterior"))
    t, h, c = (F.col("magnitud") == m for m in ("temperature", "humidity", "carbon_dioxide"))
    v = F.col("valor")

    def pct(cond_mag, lo, hi):
        return F.round(100 * F.avg(F.when(cond_mag, v.between(lo, hi).cast("double"))), 1)

    return (amb.groupBy("fecha", "area")
            .agg(F.round(F.avg(F.when(t, v)), 2).alias("temp_media"),
                 F.min(F.when(t, v)).alias("temp_min"), F.max(F.when(t, v)).alias("temp_max"),
                 F.round(F.avg(F.when(h, v)), 2).alias("humedad_media"),
                 F.round(F.avg(F.when(c, v)), 1).alias("co2_medio"),
                 pct(t, *TEMP_CONFORT).alias("pct_temp_confort"),
                 pct(h, *HUM_CONFORT).alias("pct_humedad_confort"),
                 F.count("*").alias("n_lecturas"))
            .withColumn("_actualizado_en", F.current_timestamp()))


def _replace_range(df: DataFrame, table: str, d0: date, d1: date) -> None:
    (df.write.format("delta").mode("overwrite")
     .option("replaceWhere", f"fecha >= '{d0}' AND fecha <= '{d1}'")
     .saveAsTable(table))


def procesar_gold(spark: SparkSession, s: Settings) -> dict[str, int]:
    rango = rango_afectado(spark, s)
    if rango is None:
        return {"sensor_horario": 0, "energia_diaria": 0, "confort_diario": 0}
    d0, d1, nuevo_wm = rango

    # Se lee un día extra hacia atrás para que el lag del contador de energía
    # tenga la lectura anterior al primer día recalculado.
    lect = (spark.table(s.fqn("silver", "lecturas"))
            .filter(F.col("fecha").between(d0 - timedelta(days=1), d1)))
    lect_dim = con_dimension(lect, dim_temporal(spark, s))
    en_rango = F.col("fecha").between(d0, d1)

    resultados = {
        "sensor_horario": mart_sensor_horario(lect.filter(en_rango)),
        "energia_diaria": mart_energia_diaria(lect_dim).filter(en_rango),
        "confort_diario": mart_confort_diario(lect_dim.filter(en_rango)),
    }
    filas = {}
    for nombre, df in resultados.items():
        target = s.fqn("gold", nombre)
        cols = spark.table(target).columns
        _replace_range(df.select(*cols), target, d0, d1)
        filas[nombre] = spark.table(target).filter(en_rango).count()

    set_watermark(spark, s, PROCESO, nuevo_wm)
    return filas
