# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver: limpieza, calidad y MERGE incremental
# MAGIC
# MAGIC 1. Lee de `bronze.estados_raw` sólo las filas con `_ingested_at` > marca de agua (`ops.watermarks`).
# MAGIC 2. Tipado (`try_cast`), extracción de atributos, normalización de unidades (°F→°C, kW→W, Wh→kWh) y binarios on/off → 1/0.
# MAGIC 3. **Reglas de calidad** R01–R06: los registros que incumplen alguna van a `silver.lecturas_rechazadas` con sus motivos.
# MAGIC 4. Deduplicación por clave de negocio `(entity_id, ts)` quedándose con la versión más reciente (`last_updated`).
# MAGIC 5. `MERGE INTO silver.lecturas`: inserta claves nuevas, actualiza correcciones y **ignora re-envíos idénticos**.
# MAGIC 6. Métricas del lote en `ops.metricas_calidad` (incluye `numTargetRowsInserted/Updated` del MERGE).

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

ejecutar_tarea(spark, s, "silver_lecturas", RUN_ID, FAIL)

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {s.fqn('ops', 'metricas_calidad')} ORDER BY registrado_en DESC LIMIT 10"))

# COMMAND ----------

display(spark.sql(f"""
  SELECT motivo, count(*) AS n, first(entity_id) AS ejemplo_entity, first(state) AS ejemplo_estado
  FROM {s.fqn('silver', 'lecturas_rechazadas')} LATERAL VIEW explode(motivos) t AS motivo
  GROUP BY motivo ORDER BY n DESC"""))
