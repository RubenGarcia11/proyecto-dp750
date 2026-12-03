# Databricks notebook source
# MAGIC %md
# MAGIC # 40 · Verificación de seguridad y gobierno (Bloque B)
# MAGIC
# MAGIC Comprueba la configuración aplicada con [`sql/03_seguridad.sql`](../sql/03_seguridad.sql) y **su efecto**:
# MAGIC
# MAGIC 1. Privilegios: `account users` sólo puede usar el catálogo y leer el esquema `consumo`; no tiene acceso a `bronze`, `silver`, `gold` ni `ops`.
# MAGIC 2. Etiquetas, comentarios y propietarios registrados en Unity Catalog.
# MAGIC 3. Efecto de las vistas dinámicas: el mismo usuario con rol **analista** y después con rol **ingeniero** (tabla `ops.roles_acceso`).
# MAGIC 4. Linaje registrado por Unity Catalog.

# COMMAND ----------

dbutils.widgets.text("catalog", "iot_hogar", "Catálogo")
C = dbutils.widgets.get("catalog")

# COMMAND ----------

# MAGIC %md ## 1. Privilegios

# COMMAND ----------

display(spark.sql(f"SHOW GRANTS ON CATALOG {C}"))

# COMMAND ----------

display(spark.sql(f"SHOW GRANTS ON SCHEMA {C}.consumo"))

# COMMAND ----------

from pyspark.sql import functions as F
filas = []
for esquema in ("bronze", "silver", "gold", "ops", "consumo"):
    n = spark.sql(f"SHOW GRANTS `account users` ON SCHEMA {C}.{esquema}").count()
    filas.append((esquema, n, "con acceso" if n else "SIN privilegios"))
display(spark.createDataFrame(filas, "esquema string, privilegios_account_users int, resultado string"))

# COMMAND ----------

# MAGIC %md ## 2. Metadatos: etiquetas, comentarios y propietarios

# COMMAND ----------

display(spark.sql(f"""
SELECT 'schema' AS nivel, schema_name AS objeto, tag_name, tag_value FROM {C}.information_schema.schema_tags
UNION ALL
SELECT 'table', schema_name || '.' || table_name, tag_name, tag_value FROM {C}.information_schema.table_tags
UNION ALL
SELECT 'column', schema_name || '.' || table_name || '.' || column_name, tag_name, tag_value FROM {C}.information_schema.column_tags
ORDER BY 1, 2, 3"""))

# COMMAND ----------

display(spark.sql(f"""
SELECT table_schema, table_name, table_type, table_owner, comment
FROM {C}.information_schema.tables
WHERE table_schema IN ('bronze', 'silver', 'gold', 'ops', 'consumo') AND table_name NOT LIKE 'bench%'
ORDER BY 1, 2"""))

# COMMAND ----------

# MAGIC %md ## 3. Efecto de las políticas con una sola identidad
# MAGIC ### Rol analista

# COMMAND ----------

spark.sql(f"DELETE FROM {C}.ops.roles_acceso WHERE usuario = current_user()")
spark.sql(f"INSERT INTO {C}.ops.roles_acceso VALUES (current_user(), 'analista')")
display(spark.sql(f"SELECT current_user() AS usuario, {C}.ops.fn_es_ingeniero() AS es_ingeniero"))

# COMMAND ----------

analista_confort = spark.sql(f"SELECT area, count(*) AS dias FROM {C}.consumo.v_confort_diario GROUP BY area").toPandas()
analista_energia = spark.sql(f"SELECT fecha, consumo_kwh AS kwh_analista FROM {C}.consumo.v_energia_diaria").toPandas()
display(spark.sql(f"SELECT area, count(*) AS dias FROM {C}.consumo.v_confort_diario GROUP BY area ORDER BY area"))

# COMMAND ----------

# MAGIC %md ### Rol ingeniero

# COMMAND ----------

spark.sql(f"UPDATE {C}.ops.roles_acceso SET rol = 'ingeniero' WHERE usuario = current_user()")
display(spark.sql(f"SELECT current_user() AS usuario, {C}.ops.fn_es_ingeniero() AS es_ingeniero"))

# COMMAND ----------

ingeniero_confort = spark.sql(f"SELECT area, count(*) AS dias FROM {C}.consumo.v_confort_diario GROUP BY area").toPandas()
ingeniero_energia = spark.sql(f"SELECT fecha, consumo_kwh AS kwh_ingeniero FROM {C}.consumo.v_energia_diaria").toPandas()

# COMMAND ----------

# MAGIC %md ### Comparación analista vs ingeniero

# COMMAND ----------

import pandas as pd
comp = ingeniero_confort.merge(analista_confort, on="area", how="left", suffixes=("_ingeniero", "_analista")).fillna(0)
comp["visible_para_analista"] = comp["dias_analista"] > 0
display(comp.sort_values("area"))

# COMMAND ----------

display(ingeniero_energia.merge(analista_energia, on="fecha").sort_values("fecha"))

# COMMAND ----------

# MAGIC %md ## 4. Linaje (Unity Catalog)

# COMMAND ----------

from databricks.sdk import WorkspaceClient
w = WorkspaceClient()
filas = []
for tabla in ("silver.lecturas", "silver.dim_sensor", "gold.sensor_horario", "gold.energia_diaria", "gold.confort_diario"):
    r = w.api_client.do("GET", "/api/2.0/lineage-tracking/table-lineage",
                        body={"table_name": f"{C}.{tabla}", "include_entity_lineage": False})
    for u in r.get("upstreams", []):
        ti = u.get("tableInfo")
        if ti:
            filas.append((f"{ti['catalog_name']}.{ti['schema_name']}.{ti['name']}", f"{C}.{tabla}"))
display(spark.createDataFrame(sorted(set(filas)), "origen string, destino string"))
