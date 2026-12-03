# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold: data marts
# MAGIC
# MAGIC Recalcula sólo el rango de fechas afectado por la última carga (`replaceWhere`), de forma idempotente:
# MAGIC
# MAGIC | Data mart | Grano | Uso |
# MAGIC |---|---|---|
# MAGIC | `gold.sensor_horario` | sensor × hora | dashboards de series temporales |
# MAGIC | `gold.energia_diaria` | contador × día | consumo eléctrico (gestiona reinicios del contador) |
# MAGIC | `gold.confort_diario` | estancia × día | confort térmico/humedad/CO₂ (join temporal con la dimensión SCD2) |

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

ejecutar_tarea(spark, s, "gold_marts", RUN_ID, FAIL)

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {s.fqn('gold', 'energia_diaria')} ORDER BY fecha"))

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {s.fqn('gold', 'confort_diario')} ORDER BY fecha, area"))
