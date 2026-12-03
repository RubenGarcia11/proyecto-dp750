"""Pruebas unitarias de deduplicación, marts gold y grafo de tareas."""
from __future__ import annotations

from datetime import datetime

import pytest

from iot_pipeline import gold, silver, tasks


def dt(s):
    return datetime.fromisoformat(s)


def test_deduplicar_se_queda_con_la_version_mas_reciente(spark):
    df = spark.createDataFrame([
        ("sensor.a", dt("2026-11-01 10:00:00"), dt("2026-11-01 10:00:00"), dt("2026-11-02 00:00:00"), "f1", 20.0),
        ("sensor.a", dt("2026-11-01 10:00:00"), dt("2026-11-01 10:02:00"), dt("2026-11-02 00:00:00"), "f2", 20.4),
        ("sensor.a", dt("2026-11-01 10:00:00"), dt("2026-11-01 10:00:00"), dt("2026-11-03 00:00:00"), "f3", 20.0),
        ("sensor.a", dt("2026-11-01 10:10:00"), dt("2026-11-01 10:10:00"), dt("2026-11-02 00:00:00"), "f1", 21.0),
    ], "entity_id string, ts timestamp, last_updated_ts timestamp, _ingested_at timestamp, "
       "_source_file string, valor double")
    out = {r["ts"]: r["valor"] for r in silver.deduplicar(df).collect()}
    assert len(out) == 2
    assert out[dt("2026-11-01 10:00:00")] == 20.4   # gana last_updated más reciente


def lecturas_energia(spark, valores):
    filas = [("sensor.consumo_energia", dt(f"2026-11-01 {h:02d}:00:00"), dt("2026-11-01").date(),
              v, "kWh", "energy", "Energía", "cuadro") for h, v in valores]
    return spark.createDataFrame(filas, "entity_id string, ts timestamp, fecha date, valor double, "
                                        "unidad string, magnitud string, nombre string, area string")


def test_energia_diaria_suma_incrementos(spark):
    r = gold.mart_energia_diaria(lecturas_energia(spark, [(0, 100.0), (6, 101.5), (12, 104.0)])).first()
    assert r["consumo_kwh"] == pytest.approx(4.0)
    assert r["reinicios_contador"] == 0


def test_energia_diaria_detecta_reinicio_de_contador(spark):
    r = gold.mart_energia_diaria(lecturas_energia(spark, [(0, 100.0), (6, 102.0), (7, 0.5), (12, 1.5)])).first()
    # 2.0 antes del reinicio + 0.5 tras el reinicio + 1.0
    assert r["consumo_kwh"] == pytest.approx(3.5)
    assert r["reinicios_contador"] == 1


def test_confort_diario(spark):
    filas = [("sensor.t", dt("2026-11-01 10:00:00"), dt("2026-11-01").date(), v, "°C", "temperature", "T", "salon")
             for v in (19.0, 21.0, 22.0, 25.0)]
    filas += [("sensor.h", dt("2026-11-01 10:00:00"), dt("2026-11-01").date(), v, "%", "humidity", "H", "salon")
              for v in (45.0, 70.0)]
    df = spark.createDataFrame(filas, "entity_id string, ts timestamp, fecha date, valor double, "
                                      "unidad string, magnitud string, nombre string, area string")
    r = gold.mart_confort_diario(df).first()
    assert r["temp_media"] == pytest.approx(21.75)
    assert r["pct_temp_confort"] == 50.0
    assert r["pct_humedad_confort"] == 50.0
    assert r["n_lecturas"] == 6


def test_join_temporal_scd2_asigna_area_vigente(spark):
    dim = spark.createDataFrame([
        ("sensor.t", "T", "dormitorio", dt("1900-01-01"), dt("2026-11-09")),
        ("sensor.t", "T", "dormitorio_principal", dt("2026-11-09"), dt("9999-12-31")),
    ], "entity_id string, nombre string, area string, desde_ef timestamp, hasta_ef timestamp")
    lect = spark.createDataFrame([("sensor.t", dt("2026-11-08 12:00:00")), ("sensor.t", dt("2026-11-10 12:00:00"))],
                                 "entity_id string, ts timestamp")
    out = {r["ts"]: r["area"] for r in gold.con_dimension(lect, dim).collect()}
    assert out[dt("2026-11-08 12:00:00")] == "dormitorio"
    assert out[dt("2026-11-10 12:00:00")] == "dormitorio_principal"


def test_orden_topologico_respeta_dependencias():
    orden = tasks.orden_topologico()
    assert orden[0] == "setup" and orden[-1] == "validacion"
    for t, (_, deps) in tasks.TASKS.items():
        for d in deps:
            assert orden.index(d) < orden.index(t)
