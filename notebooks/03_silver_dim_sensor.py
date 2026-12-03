# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver: dimensión de sensores (SCD Tipo 2)
# MAGIC
# MAGIC Aplica en orden cronológico las instantáneas nuevas del registro de entidades IoT.
# MAGIC Si cambia el nombre, área, unidad, magnitud o `state_class` de un sensor, se **cierra** la versión vigente
# MAGIC (`valido_hasta`, `es_actual = false`) y se **inserta** una nueva. Implementado con un único `MERGE` (técnica *staged updates*).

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

ejecutar_tarea(spark, s, "silver_dim_sensor", RUN_ID, FAIL)

# COMMAND ----------

display(spark.sql(f"""
  SELECT entity_id, nombre, area, unidad, valido_desde, valido_hasta, es_actual
  FROM {s.fqn('silver', 'dim_sensor')}
  WHERE entity_id IN (SELECT entity_id FROM {s.fqn('silver', 'dim_sensor')} GROUP BY 1 HAVING count(*) > 1)
  ORDER BY entity_id, valido_desde"""))
