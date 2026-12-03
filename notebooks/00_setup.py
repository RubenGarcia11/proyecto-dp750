# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup de Unity Catalog
# MAGIC
# MAGIC Crea (de forma idempotente) el catálogo, los esquemas `bronze`, `silver`, `gold` y `ops`,
# MAGIC los volúmenes `bronze.landing` (ficheros del generador) y `ops.checkpoints`, y todas las tablas Delta *managed*
# MAGIC con comentarios y propiedades de gobierno.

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

ejecutar_tarea(spark, s, "setup", RUN_ID, FAIL)

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {s.catalog}"))

# COMMAND ----------

for capa in ("bronze", "silver", "gold", "ops"):
    display(spark.sql(f"SHOW TABLES IN {s.schema_fqn(capa)}"))
display(spark.sql(f"SHOW VOLUMES IN {s.schema_fqn('bronze')}"))
