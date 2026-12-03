# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Validación de extremo a extremo
# MAGIC
# MAGIC Comprobaciones que bloquean la ejecución si fallan: unicidad de la clave en silver, conciliación
# MAGIC bronze ↔ métricas ↔ rechazos, ausencia de nulos, rangos físicos, una única versión vigente por sensor,
# MAGIC gold cuadra con silver y energía no negativa.

# COMMAND ----------

# Parámetros (los rellena el Lakeflow Job; en ejecución manual se usan los valores por defecto)
dbutils.widgets.text("catalog", "iot_hogar", "Catálogo")
dbutils.widgets.text("run_id", "manual", "Id de ejecución")
dbutils.widgets.text("fail_task", "", "Tarea en la que inyectar un fallo (demo)")

# COMMAND ----------

import os, sys
REPO = os.path.abspath("..")                       # raíz del Git folder / bundle
sys.path.insert(0, os.path.join(REPO, "src"))
sys.dont_write_bytecode = True

from iot_pipeline.config import load_settings
from iot_pipeline.tasks import ejecutar_tarea

s = load_settings(os.path.join(REPO, "config", "databricks.json"), catalog=dbutils.widgets.get("catalog"))
RUN_ID = dbutils.widgets.get("run_id")
FAIL = dbutils.widgets.get("fail_task")
print(s)

# COMMAND ----------

ejecutar_tarea(spark, s, "validacion", RUN_ID, FAIL)

# COMMAND ----------

display(spark.sql(f"""
  SELECT run_id, tarea, estado, inicio, round(duracion_s, 1) AS duracion_s, filas, left(error, 120) AS error
  FROM {s.fqn('ops', 'ejecuciones')} ORDER BY inicio DESC LIMIT 30"""))
