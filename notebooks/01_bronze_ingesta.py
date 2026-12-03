# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Ingesta Bronze (Auto Loader)
# MAGIC
# MAGIC Ingesta incremental de los ficheros JSONL que el generador de datos deja en
# MAGIC `/Volumes/<catalogo>/bronze/landing/<dataset>/AAAA/MM/DD/`.
# MAGIC
# MAGIC * **Auto Loader** (`cloudFiles`) con `trigger(availableNow=True)`: procesa sólo ficheros nuevos y termina.
# MAGIC * Esquema explícito; `attributes` se guarda como JSON en texto.
# MAGIC * `_corrupt_record` captura líneas no parseables; `_rescued_data` captura campos inesperados (*schema drift*).
# MAGIC * Linaje: `_source_file` (ruta del fichero) e `_ingested_at`.
# MAGIC
# MAGIC El parámetro `dataset` permite reutilizar el notebook en dos tareas del job: `estados` y `entidades`.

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

dbutils.widgets.dropdown("dataset", "estados", ["estados", "entidades"], "Dataset")
dataset = dbutils.widgets.get("dataset")
tarea = {"estados": "bronze_estados", "entidades": "bronze_entidades"}[dataset]
ejecutar_tarea(spark, s, tarea, RUN_ID, FAIL)

# COMMAND ----------

tabla = s.fqn("bronze", {"estados": "estados_raw", "entidades": "entidades_raw"}[dataset])
display(spark.sql(f"""
  SELECT _source_file, count(*) AS filas,
         count_if(_corrupt_record IS NOT NULL) AS corruptas,
         count_if(_rescued_data IS NOT NULL)   AS con_schema_drift,
         max(_ingested_at) AS ingestado
  FROM {tabla} GROUP BY _source_file ORDER BY ingestado DESC, _source_file"""))
