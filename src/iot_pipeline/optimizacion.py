"""Bloque G: estudio de optimización de una consulta representativa.

Consulta: "media horaria de un sensor concreto durante una semana", la que
lanzaría un dashboard al abrir la ficha de un sensor.

Escenario ANTES: tabla de lecturas escrita por muchas cargas incrementales
pequeñas -> cientos de ficheros pequeños con los sensores mezclados.
Escenario DESPUÉS: misma tabla tras `OPTIMIZE ... ZORDER BY (entity_id, ts)`
(compactación + co-localización), que permite *data skipping* por estadísticas
min/max de cada fichero.

Métricas: tiempo (mediana de N ejecuciones tras calentamiento), nº de ficheros
de la tabla y nº de ficheros realmente leídos por la consulta (`_metadata.file_path`).
"""
from __future__ import annotations

import statistics
import time
from dataclasses import asdict, dataclass

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from .config import Settings

TABLA_BENCH = "bench_lecturas"


@dataclass
class Medicion:
    escenario: str
    ficheros_tabla: int
    tamano_mb: float
    ficheros_leidos: int
    filas_resultado: int
    tiempo_mediana_s: float
    tiempos_s: list[float]


def crear_tabla_bench(spark: SparkSession, s: Settings, replicas: int = 40, ficheros: int = 200) -> str:
    """Escala silver.lecturas replicando sensores (entity_id + sufijo) y la
    escribe fragmentada en `ficheros` ficheros con filas mezcladas al azar."""
    destino = s.fqn("ops", TABLA_BENCH)
    base = spark.table(s.fqn("silver", "lecturas")).select("entity_id", "ts", "fecha", "valor", "unidad", "magnitud")
    escalada = (base.crossJoin(spark.range(replicas).withColumnRenamed("id", "r"))
                .withColumn("entity_id", F.concat("entity_id", F.lit("_r"), F.col("r").cast("string")))
                .drop("r"))
    spark.sql(f"DROP TABLE IF EXISTS {destino}")
    (escalada.repartition(ficheros)                     # reparto aleatorio: simula muchas cargas pequeñas
     .write.format("delta").mode("overwrite")
     .saveAsTable(destino))
    if s.unity_catalog:
        # Propiedad exclusiva de Databricks: ficheros de ~4 MB tras OPTIMIZE para que,
        # con este volumen pequeño, queden varios ficheros y se aprecie el data skipping.
        spark.sql(f"ALTER TABLE {destino} SET TBLPROPERTIES ('delta.targetFileSize' = '4mb')")
    return destino


def _consulta(spark: SparkSession, tabla: str, sensor: str, d0: str, d1: str):
    return (spark.table(tabla)
            .filter((F.col("entity_id") == sensor) & F.col("fecha").between(d0, d1))
            .groupBy(F.date_trunc("hour", "ts").alias("hora"))
            .agg(F.avg("valor").alias("media"))
            .orderBy("hora"))


def medir(spark: SparkSession, tabla: str, escenario: str, sensor: str, d0: str, d1: str,
          repeticiones: int = 5) -> Medicion:
    detalle = spark.sql(f"DESCRIBE DETAIL {tabla}").select("numFiles", "sizeInBytes").first()
    leidos = (spark.table(tabla)
              .filter((F.col("entity_id") == sensor) & F.col("fecha").between(d0, d1))
              .select(F.col("_metadata.file_path")).distinct().count())
    _consulta(spark, tabla, sensor, d0, d1).collect()      # calentamiento
    tiempos = []
    for _ in range(repeticiones):
        t0 = time.perf_counter()
        filas = len(_consulta(spark, tabla, sensor, d0, d1).collect())
        tiempos.append(round(time.perf_counter() - t0, 3))
    return Medicion(escenario, int(detalle["numFiles"]), round(detalle["sizeInBytes"] / 1e6, 2),
                    int(leidos), filas, statistics.median(tiempos), tiempos)


def optimizar(spark: SparkSession, tabla: str) -> dict:
    """Compacta y ordena por Z-order. Devuelve las métricas de la operación.
    (Alternativa recomendada en Databricks para tablas nuevas: Liquid Clustering
    con `ALTER TABLE ... CLUSTER BY (entity_id, fecha)` + `OPTIMIZE`.)"""
    try:  # Delta OSS no lee delta.targetFileSize; se fija el tamaño máximo por sesión
        spark.conf.set("spark.databricks.delta.optimize.maxFileSize", str(4 * 1024 * 1024))
    except Exception:  # noqa: BLE001 - en serverless no se permite: se usa la propiedad de tabla
        pass
    row = spark.sql(f"OPTIMIZE {tabla} ZORDER BY (entity_id, ts)").first()
    metrics = row["metrics"].asDict() if row and "metrics" in row else {}
    return {k: metrics.get(k) for k in ("numFilesAdded", "numFilesRemoved")}


def consulta_sql(tabla: str, sensor: str, d0: str, d1: str) -> str:
    """Versión SQL de la consulta (para el Query Profile en Databricks)."""
    return (f"SELECT date_trunc('hour', ts) AS hora, avg(valor) AS media FROM {tabla} "
            f"WHERE entity_id = '{sensor}' AND fecha BETWEEN '{d0}' AND '{d1}' GROUP BY 1 ORDER BY 1")


def estudio(spark: SparkSession, s: Settings, replicas: int = 40, ficheros: int = 200,
            sensor: str = "sensor.salon_temperatura_r7", d0: str = "2026-11-03",
            d1: str = "2026-11-09") -> dict:
    tabla = crear_tabla_bench(spark, s, replicas, ficheros)
    filas = spark.table(tabla).count()
    antes = medir(spark, tabla, "ANTES (ficheros pequeños, sin ordenar)", sensor, d0, d1)
    op = optimizar(spark, tabla)
    despues = medir(spark, tabla, "DESPUÉS (OPTIMIZE + ZORDER)", sensor, d0, d1)
    return {"tabla": tabla, "filas": filas, "consulta": {"sensor": sensor, "desde": d0, "hasta": d1},
            "optimize": op, "antes": asdict(antes), "despues": asdict(despues),
            "mejora_tiempo_pct": round(100 * (1 - despues.tiempo_mediana_s / antes.tiempo_mediana_s), 1),
            "reduccion_ficheros_leidos_pct": round(100 * (1 - despues.ficheros_leidos / antes.ficheros_leidos), 1)}
