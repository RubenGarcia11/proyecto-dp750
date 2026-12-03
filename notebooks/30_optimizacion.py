# Databricks notebook source
# MAGIC %md
# MAGIC # 30 · Optimización (Bloque G): ficheros pequeños vs OPTIMIZE + ZORDER
# MAGIC
# MAGIC **Consulta estudiada**: media horaria de *un* sensor durante una semana (la que lanza un dashboard al abrir la ficha de un sensor).
# MAGIC
# MAGIC **Problema**: las cargas incrementales frecuentes generan muchos ficheros pequeños con todos los sensores mezclados;
# MAGIC para filtrar un sensor, Spark tiene que abrir casi todos los ficheros.
# MAGIC
# MAGIC **Mejora**: `OPTIMIZE ... ZORDER BY (entity_id, ts)` compacta los ficheros y co-localiza las filas del mismo sensor, de modo que
# MAGIC las estadísticas min/max de cada fichero permiten **saltarse** los que no contienen el sensor (*data skipping*).
# MAGIC En Databricks, para tablas nuevas, la alternativa recomendada es **Liquid Clustering** (`CLUSTER BY`), mostrada al final.
# MAGIC
# MAGIC Para aumentar el volumen se replica `silver.lecturas` 40 veces (sensores `_r0` … `_r39`) → ~840.000 filas en 200 ficheros.
# MAGIC
# MAGIC > ⚠️ No se ejecuta `VACUUM`: los ficheros antiguos se conservan durante la retención por defecto (7 días) y siguen
# MAGIC > permitiendo *time travel* a la versión previa al OPTIMIZE.

# COMMAND ----------

dbutils.widgets.text("catalog", "iot_hogar", "Catálogo")

import json, os, sys
REPO = os.path.abspath("..")
sys.path.insert(0, os.path.join(REPO, "src"))
sys.dont_write_bytecode = True
from iot_pipeline.config import load_settings
from iot_pipeline import optimizacion

s = load_settings(os.path.join(REPO, "config", "databricks.json"), catalog=dbutils.widgets.get("catalog"))

# COMMAND ----------

resultado = optimizacion.estudio(spark, s)
print(json.dumps(resultado, indent=2, ensure_ascii=False))

# COMMAND ----------

import pandas as pd
cols = ["escenario", "ficheros_tabla", "tamano_mb", "ficheros_leidos", "filas_resultado", "tiempo_mediana_s"]
display(pd.DataFrame([{k: resultado[e][k] for k in cols} for e in ("antes", "despues")]))
print(f"Mejora de tiempo: {resultado['mejora_tiempo_pct']} % | "
      f"Reducción de ficheros leídos: {resultado['reduccion_ficheros_leidos_pct']} %")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query Profile
# MAGIC Ejecutar la celda siguiente, abrir **"See performance" → Query profile** y capturar el nodo *Scan*:
# MAGIC `files read` / `files pruned`, `bytes read` y tiempo. Repetir con la versión anterior al OPTIMIZE (time travel) para comparar.

# COMMAND ----------

tabla = resultado["tabla"]
q = resultado["consulta"]
v_antes = spark.sql(f"DESCRIBE HISTORY {tabla}").filter("operation <> 'OPTIMIZE'").agg({"version": "max"}).first()[0]
print("Versión previa al OPTIMIZE:", v_antes)

# COMMAND ----------

display(spark.sql(optimizacion.consulta_sql(tabla, q["sensor"], q["desde"], q["hasta"])))

# COMMAND ----------

display(spark.sql(optimizacion.consulta_sql(f"{tabla} VERSION AS OF {v_antes}", q["sensor"], q["desde"], q["hasta"])))

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {tabla}").select("version", "operation", "operationMetrics"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Alternativa: Liquid Clustering
# MAGIC Misma tabla creada con `CLUSTER BY (entity_id, fecha)`. El clustering es incremental (no reescribe todo en cada OPTIMIZE)
# MAGIC y las claves se pueden cambiar sin reescribir la tabla.

# COMMAND ----------

lc = s.fqn("ops", "bench_lecturas_lc")
spark.sql(f"CREATE OR REPLACE TABLE {lc} CLUSTER BY (entity_id, fecha) "
          f"TBLPROPERTIES ('delta.targetFileSize' = '4mb') AS SELECT * FROM {tabla} VERSION AS OF {v_antes}")
spark.sql(f"OPTIMIZE {lc}")
m_lc = optimizacion.medir(spark, lc, "LIQUID CLUSTERING", q["sensor"], q["desde"], q["hasta"])
print(m_lc)

# COMMAND ----------

# Guardar el resultado como evidencia (se descarga desde Catalog Explorer > Volumes)
resultado["liquid_clustering"] = m_lc.__dict__
destino = f"{s.checkpoint_path}/evidencias"          # /Volumes/<catalogo>/ops/checkpoints/evidencias
os.makedirs(destino, exist_ok=True)
ruta = f"{destino}/optimizacion_databricks.json"
with open(ruta, "w") as fh:
    json.dump(resultado, fh, indent=2, ensure_ascii=False, default=str)
print("Guardado en", ruta)
