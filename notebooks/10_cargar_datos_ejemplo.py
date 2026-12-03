# Databricks notebook source
# MAGIC %md
# MAGIC # 10 · Cargar datos de ejemplo en el Volume `landing`
# MAGIC
# MAGIC Genera directamente en `/Volumes/<catalogo>/bronze/landing/` lotes sintéticos con **el mismo formato**
# MAGIC del simulador IoT (misma lógica que `scripts/generar_datos.py`).
# MAGIC
# MAGIC
# MAGIC | Lote | Contenido | Qué demuestra |
# MAGIC |---|---|---|
# MAGIC | 1 | 7 días · 16 sensores · ~14.400 estados | carga inicial |
# MAGIC | 2 | 3 días nuevos + 6 h solapadas + 25 correcciones + cambios de área/nombre + sensor nuevo | `MERGE` incremental, deduplicación, SCD2 |
# MAGIC | 3 | JSON corrupto, `unavailable`, fuera de rango, °F, `entity_id` inválido, fechas nulas/futuras, campo nuevo, reinicio de contador | reglas de calidad, cuarentena, *schema drift* |
# MAGIC
# MAGIC Alternativa: generar los ficheros en local con `python scripts/generar_datos.py` y subirlos al Volume.
# MAGIC Requiere haber ejecutado antes `00_setup` (crea el Volume).

# COMMAND ----------

dbutils.widgets.text("catalog", "iot_hogar", "Catálogo")
dbutils.widgets.dropdown("lote", "1", ["1", "2", "3"], "Lote")

# COMMAND ----------

import os, sys
REPO = os.path.abspath("..")
sys.path.insert(0, os.path.join(REPO, "src"))
sys.dont_write_bytecode = True

from iot_pipeline.config import load_settings
from iot_pipeline.sample_data import generar_lote

s = load_settings(os.path.join(REPO, "config", "databricks.json"), catalog=dbutils.widgets.get("catalog"))
lote = int(dbutils.widgets.get("lote"))
print(f"Generando lote {lote} en {s.landing_path}")
print(generar_lote(lote, s.landing_path))

# COMMAND ----------

display(spark.sql(f"""
  SELECT _metadata.file_path AS fichero, count(*) AS lineas
  FROM read_files('{s.landing_path}/estados/', format => 'text', recursiveFileLookup => true)
  GROUP BY 1 ORDER BY 1"""))
