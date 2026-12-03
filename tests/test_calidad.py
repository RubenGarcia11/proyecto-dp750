"""Pruebas unitarias de las reglas de calidad y la normalización (Bloque E)."""
from __future__ import annotations

import json

import pytest

from iot_pipeline import quality
from iot_pipeline.bronze import ESTADOS_SCHEMA

TS = "2026-11-05T10:00:00.000000+00:00"


def fila(entity_id="sensor.salon_temperatura", state="21.5", unit="°C", dc="temperature",
         last_changed=TS, corrupt=None):
    attrs = {"unit_of_measurement": unit, "device_class": dc} if unit or dc else {}
    return (entity_id, state, json.dumps(attrs), last_changed, last_changed, TS, corrupt)


def evaluar(spark, filas):
    df = spark.createDataFrame(filas, ESTADOS_SCHEMA)
    return {r["entity_id"] or "<null>": r for r in quality.preparar(df).collect()}


def test_lectura_valida_pasa_todas_las_reglas(spark):
    r = evaluar(spark, [fila()])["sensor.salon_temperatura"]
    assert r["es_valido"] and r["motivos"] == []
    assert r["valor"] == 21.5 and r["unidad"] == "°C"


@pytest.mark.parametrize("kwargs, regla", [
    ({"state": "unavailable"}, "R04_estado_disponible"),
    ({"state": "unknown"}, "R04_estado_disponible"),
    ({"state": "humedo"}, "R05_valor_numerico"),
    ({"state": "150"}, "R06_rango_fisico"),
    ({"entity_id": "Sensor Malo"}, "R02_entity_id_valido"),
    ({"last_changed": None}, "R03_timestamp_valido"),
    ({"last_changed": "2099-01-01T00:00:00+00:00"}, "R03_timestamp_valido"),
    ({"last_changed": "no-es-fecha"}, "R03_timestamp_valido"),
])
def test_registro_invalido_se_rechaza_con_motivo(spark, kwargs, regla):
    r = list(evaluar(spark, [fila(**kwargs)]).values())[0]
    assert not r["es_valido"]
    assert regla in r["motivos"]


def test_humedad_fuera_de_rango(spark):
    r = evaluar(spark, [fila("sensor.salon_humedad", "120", "%", "humidity")])["sensor.salon_humedad"]
    assert r["motivos"] == ["R06_rango_fisico"]


def test_json_corrupto(spark):
    r = evaluar(spark, [(None, None, None, None, None, None, "esto no es json")])["<null>"]
    assert "R01_json_valido" in r["motivos"] and not r["es_valido"]


def test_conversion_fahrenheit_y_kilovatios(spark):
    res = evaluar(spark, [
        fila("sensor.exterior_temperatura_f", "50", "°F", "temperature"),
        fila("sensor.horno_potencia", "2.5", "kW", "power"),
        fila("sensor.contador", "1500", "Wh", "energy"),
    ])
    assert res["sensor.exterior_temperatura_f"]["valor"] == pytest.approx(10.0)
    assert res["sensor.exterior_temperatura_f"]["unidad"] == "°C"
    assert res["sensor.horno_potencia"]["valor"] == 2500 and res["sensor.horno_potencia"]["unidad"] == "W"
    assert res["sensor.contador"]["valor"] == 1.5 and res["sensor.contador"]["unidad"] == "kWh"


def test_binary_sensor_se_mapea_a_0_1(spark):
    res = evaluar(spark, [fila("binary_sensor.puerta", "on", None, "door"),
                          fila("binary_sensor.pir", "off", None, "motion")])
    assert res["binary_sensor.puerta"]["valor"] == 1.0
    assert res["binary_sensor.pir"]["valor"] == 0.0
    assert res["binary_sensor.puerta"]["es_valido"]


def test_conteo_por_regla(spark):
    df = spark.createDataFrame([fila(state="unavailable"), fila(state="200"), fila()], ESTADOS_SCHEMA)
    conteo = quality.conteo_por_regla(quality.preparar(df))
    assert conteo["R06_rango_fisico"] == 1
    assert conteo["R04_estado_disponible"] == 1
