"""Registro de tareas del pipeline y su grafo de dependencias.

Cada notebook de `notebooks/` ejecuta una tarea con `ejecutar_tarea(...)`.
El grafo de dependencias real lo define el Lakeflow Job (`resources/iot_pipeline.job.yml`);
aquí se replica para documentarlo y para validarlo en los tests.
"""
from __future__ import annotations

import traceback
from collections.abc import Callable
from datetime import datetime, timezone

from pyspark.sql import SparkSession

from . import bronze, gold, silver, tables, validation
from .config import Settings
from .ops import log_ejecucion

TaskFn = Callable[[SparkSession, Settings, str], int | None]


class FalloInyectado(RuntimeError):
    """Error provocado a propósito (parámetro `fail_task`) para demostrar
    reintentos, notificaciones y tareas dependientes bloqueadas."""


def t_setup(spark, s, run_id):
    return len(tables.create_all(spark, s))


def t_bronze_estados(spark, s, run_id):
    return bronze.ingest(spark, s, "estados")


def t_bronze_entidades(spark, s, run_id):
    return bronze.ingest(spark, s, "entidades")


def t_silver_lecturas(spark, s, run_id):
    return silver.procesar_lecturas(spark, s, run_id)


def t_silver_dim_sensor(spark, s, run_id):
    return silver.procesar_dim_sensor(spark, s)


def t_gold(spark, s, run_id):
    filas = gold.procesar_gold(spark, s)
    print(f"  gold: {filas}")
    return sum(filas.values())


def t_validacion(spark, s, run_id):
    return len(validation.validar(spark, s))


# nombre -> (función, dependencias)
TASKS: dict[str, tuple[TaskFn, list[str]]] = {
    "setup":             (t_setup, []),
    "bronze_estados":    (t_bronze_estados, ["setup"]),
    "bronze_entidades":  (t_bronze_entidades, ["setup"]),
    "silver_lecturas":   (t_silver_lecturas, ["bronze_estados"]),
    "silver_dim_sensor": (t_silver_dim_sensor, ["bronze_entidades"]),
    "gold_marts":        (t_gold, ["silver_lecturas", "silver_dim_sensor"]),
    "validacion":        (t_validacion, ["gold_marts"]),
}


def orden_topologico() -> list[str]:
    orden, visit = [], set()

    def visitar(n):
        if n in visit:
            return
        for dep in TASKS[n][1]:
            visitar(dep)
        visit.add(n)
        orden.append(n)

    for n in TASKS:
        visitar(n)
    return orden


def ejecutar_tarea(spark: SparkSession, s: Settings, name: str, run_id: str,
                   fail_task: str | None = None) -> int | None:
    """Ejecuta una tarea registrando inicio, fin, filas y error en `ops.ejecuciones`.
    Re-lanza la excepción para que Lakeflow Jobs marque la tarea como fallida
    (y aplique reintentos/notificaciones)."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    inicio = datetime.now(timezone.utc)
    try:
        if fail_task and name in [t.strip() for t in fail_task.split(",")]:
            raise FalloInyectado(f"Fallo inyectado en la tarea '{name}' (parámetro fail_task)")
        filas = TASKS[name][0](spark, s, run_id)
    except Exception as exc:
        _log(spark, s, run_id, name, "FAILED", inicio, None,
             f"{type(exc).__name__}: {exc}\n{traceback.format_exc(limit=3)}")
        raise
    _log(spark, s, run_id, name, "SUCCESS", inicio, filas, None)
    print(f"[OK] {name} filas={filas}")
    return filas


def _log(spark, s, run_id, name, estado, inicio, filas, error):
    try:
        log_ejecucion(spark, s, run_id=run_id, tarea=name, intento=1, estado=estado,
                      inicio=inicio, fin=datetime.now(timezone.utc), filas=filas, error=error)
    except Exception as exc:  # noqa: BLE001 - p.ej. 'setup' aún no ha creado ops.ejecuciones
        print(f"(no se pudo registrar en ops.ejecuciones: {type(exc).__name__})")
