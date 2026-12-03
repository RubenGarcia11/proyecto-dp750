"""Validaciones de extremo a extremo que se ejecutan al final del pipeline.

Si alguna comprobación falla, la tarea termina con error y el orquestador
marca la ejecución como FAILED (no se publican resultados inconsistentes).
"""
from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from .config import Settings
from .quality import RANGOS_FISICOS


@dataclass
class Check:
    nombre: str
    ok: bool
    detalle: str


class ValidationError(AssertionError):
    pass


def ejecutar_checks(spark: SparkSession, s: Settings) -> list[Check]:
    t = s.fqn
    lect = spark.table(t("silver", "lecturas"))
    checks: list[Check] = []

    # 1. Unicidad de la clave de negocio en silver
    total = lect.count()
    distintas = lect.select("entity_id", "ts").distinct().count()
    checks.append(Check("silver_clave_unica", total == distintas,
                        f"filas={total} claves_distintas={distintas}"))

    # 2. Conciliación bronze -> silver: todas las filas de bronze han pasado
    #    exactamente una vez por la validación (válidas + rechazadas = bronze)
    bronze = spark.table(t("bronze", "estados_raw")).count()
    m = spark.table(t("ops", "metricas_calidad")).agg(
        F.coalesce(F.sum("filas_entrada"), F.lit(0)).alias("entrada"),
        F.coalesce(F.sum("filas_rechazadas"), F.lit(0)).alias("rech")).first()
    rech = spark.table(t("silver", "lecturas_rechazadas")).count()
    checks.append(Check("conciliacion_bronze_metricas", bronze == m["entrada"],
                        f"bronze={bronze} procesadas={m['entrada']}"))
    checks.append(Check("conciliacion_rechazos", rech == m["rech"],
                        f"tabla_rechazos={rech} metricas={m['rech']}"))

    # 3. Sin nulos en columnas obligatorias
    nulos = lect.filter(F.col("valor").isNull() | F.col("fecha").isNull()).count()
    checks.append(Check("silver_sin_nulos", nulos == 0, f"filas_con_nulos={nulos}"))

    # 4. Rangos físicos respetados en silver
    fuera = 0
    for mag, (lo, hi) in RANGOS_FISICOS.items():
        cond = F.lit(False)
        if lo is not None:
            cond = cond | (F.col("valor") < lo)
        if hi is not None:
            cond = cond | (F.col("valor") > hi)
        fuera += lect.filter((F.col("magnitud") == mag) & cond).count()
    checks.append(Check("silver_rangos_fisicos", fuera == 0, f"fuera_de_rango={fuera}"))

    # 5. SCD2: exactamente una versión vigente por sensor
    dim = spark.table(t("silver", "dim_sensor"))
    multi = dim.filter("es_actual").groupBy("entity_id").count().filter("count > 1").count()
    checks.append(Check("dim_una_version_vigente", multi == 0, f"sensores_con_varias={multi}"))

    # 6. Gold coherente con silver: nº de lecturas agregadas = lecturas silver
    n_gold = spark.table(t("gold", "sensor_horario")).agg(
        F.coalesce(F.sum("n_lecturas"), F.lit(0))).first()[0]
    checks.append(Check("gold_horario_cuadra_con_silver", n_gold == total,
                        f"gold={n_gold} silver={total}"))

    # 7. Energía no negativa
    neg = spark.table(t("gold", "energia_diaria")).filter("consumo_kwh < 0").count()
    checks.append(Check("gold_energia_no_negativa", neg == 0, f"dias_negativos={neg}"))
    return checks


def validar(spark: SparkSession, s: Settings) -> list[Check]:
    checks = ejecutar_checks(spark, s)
    for c in checks:
        print(f"  [{'OK ' if c.ok else 'ERR'}] {c.nombre:<35} {c.detalle}")
    fallidos = [c.nombre for c in checks if not c.ok]
    if fallidos:
        raise ValidationError(f"Validaciones fallidas: {fallidos}")
    return checks
