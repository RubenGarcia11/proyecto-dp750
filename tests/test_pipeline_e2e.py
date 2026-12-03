"""Prueba de extremo a extremo (local): carga inicial, re-ejecución idempotente,
carga incremental y lote con errores. Reproduce la demo del proyecto.

Se omite en Databricks (allí la demo se hace con el job real sobre Unity Catalog).
"""
from __future__ import annotations

import pytest
from pyspark.sql import functions as F

from iot_pipeline import sample_data, tasks
from iot_pipeline.config import Settings

from .conftest import EN_DATABRICKS

pytestmark = pytest.mark.skipif(EN_DATABRICKS, reason="E2E local; en Databricks se usa el job")


@pytest.fixture(scope="module")
def entorno(spark, tmp_path_factory):
    base = tmp_path_factory.mktemp("lakehouse")
    s = Settings(env="test-e2e", catalog="spark_catalog",
                 landing_path=str(base / "landing"), checkpoint_path=str(base / "checkpoints"),
                 schemas={"bronze": "e2e_bronze", "silver": "e2e_silver", "gold": "e2e_gold", "ops": "e2e_ops"},
                 unity_catalog=False, autoloader=False)
    return spark, s


def ejecutar(spark, s, run_id):
    for t in tasks.orden_topologico():
        tasks.ejecutar_tarea(spark, s, t, run_id)


def ultima_metrica(spark, s, run_id):
    return (spark.table(s.fqn("ops", "metricas_calidad"))
            .filter(F.col("run_id") == run_id).first())


def test_01_carga_inicial(entorno):
    spark, s = entorno
    info = sample_data.generar_lote(1, s.landing_path)
    ejecutar(spark, s, "lote1")
    assert spark.table(s.fqn("bronze", "estados_raw")).count() == info["estados"]
    m = ultima_metrica(spark, s, "lote1")
    assert m["filas_rechazadas"] == 0
    assert m["filas_insertadas"] == spark.table(s.fqn("silver", "lecturas")).count()
    assert spark.table(s.fqn("silver", "dim_sensor")).count() == 16
    # 7 días en UTC abarcan 8 fechas locales (Europe/Madrid = UTC+1): la última
    # hora UTC del día 7 ya es el día 8 en hora local.
    assert spark.table(s.fqn("gold", "energia_diaria")).count() == 8


def test_02_reejecucion_sin_datos_nuevos_es_idempotente(entorno):
    spark, s = entorno
    antes = {t: spark.table(s.fqn(*t)).count() for t in
             [("bronze", "estados_raw"), ("silver", "lecturas"), ("gold", "sensor_horario")]}
    ejecutar(spark, s, "rerun")
    despues = {t: spark.table(s.fqn(*t)).count() for t in antes}
    assert antes == despues


def test_03_carga_incremental_merge_y_scd2(entorno):
    spark, s = entorno
    silver_antes = spark.table(s.fqn("silver", "lecturas")).count()
    sample_data.generar_lote(2, s.landing_path)
    ejecutar(spark, s, "lote2")
    m = ultima_metrica(spark, s, "lote2")
    assert m["duplicados_lote"] == 25          # correcciones que conviven con el original en el lote
    assert m["filas_actualizadas"] == 25       # valores corregidos -> UPDATE
    assert m["ya_existentes"] > 0              # 6 h solapadas -> sin cambios
    assert spark.table(s.fqn("silver", "lecturas")).count() == silver_antes + m["filas_insertadas"]

    dim = spark.table(s.fqn("silver", "dim_sensor"))
    assert dim.count() == 16 + 2 + 1           # 2 cambios (área, nombre) + 1 sensor nuevo
    assert dim.filter("es_actual").count() == 17
    hist = dim.filter("entity_id = 'sensor.dormitorio_temperatura'").orderBy("valido_desde").collect()
    assert [r["area"] for r in hist] == ["dormitorio", "dormitorio_principal"]
    assert hist[0]["valido_hasta"] == hist[1]["valido_desde"]


def test_04_lote_erroneo_va_a_cuarentena(entorno):
    spark, s = entorno
    info = sample_data.generar_lote(3, s.landing_path)
    ejecutar(spark, s, "lote3")                 # incluye la tarea de validación: no debe fallar
    m = ultima_metrica(spark, s, "lote3")
    assert m["filas_rechazadas"] == info["esperado_rechazados"]
    rech = spark.table(s.fqn("silver", "lecturas_rechazadas")).filter("_run_id = 'lote3'")
    motivos = {r["m"] for r in rech.select(F.explode("motivos").alias("m")).collect()}
    assert {"R01_json_valido", "R02_entity_id_valido", "R03_timestamp_valido",
            "R04_estado_disponible", "R05_valor_numerico", "R06_rango_fisico"} <= motivos
    # °F convertido a °C y aceptado
    f = spark.table(s.fqn("silver", "lecturas")).filter("entity_id = 'sensor.exterior_temperatura_f'")
    assert f.count() == 2 and f.filter("unidad = '°C' AND valor BETWEEN 8.9 AND 11.1").count() == 2
    # reinicio de contador detectado
    reinicios = spark.table(s.fqn("gold", "energia_diaria")).agg(F.sum("reinicios_contador")).first()[0]
    assert reinicios == 1


def test_05_fallo_inyectado_se_registra(entorno):
    spark, s = entorno
    with pytest.raises(tasks.FalloInyectado):
        tasks.ejecutar_tarea(spark, s, "gold_marts", "fallo", fail_task="gold_marts")
    r = spark.table(s.fqn("ops", "ejecuciones")).filter("run_id = 'fallo'").first()
    assert r["estado"] == "FAILED" and "FalloInyectado" in r["error"]
