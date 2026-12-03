# Databricks notebook source
# MAGIC %md
# MAGIC # 99 · Reiniciar la demo
# MAGIC
# MAGIC Borra **todas** las tablas, volúmenes y checkpoints del catálogo indicado para repetir la demo desde cero
# MAGIC (lote 1 → lote 2 → lote 3). Pide confirmación escribiendo el nombre del catálogo.
# MAGIC No borra el catálogo en sí (puede no tenerse permiso para recrearlo).

# COMMAND ----------

dbutils.widgets.text("catalog", "iot_hogar", "Catálogo")
dbutils.widgets.text("confirmar", "", "Escribe el nombre del catálogo para confirmar")
C = dbutils.widgets.get("catalog")

# COMMAND ----------

if dbutils.widgets.get("confirmar") != C:
    dbutils.notebook.exit(f"Sin confirmar: escribe '{C}' en el parámetro 'confirmar'.")

for esquema in ("gold", "silver", "bronze", "ops"):
    spark.sql(f"DROP SCHEMA IF EXISTS {C}.{esquema} CASCADE")
    print("Eliminado", f"{C}.{esquema}")
