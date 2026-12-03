# Databricks notebook source
# MAGIC %md
# MAGIC # 20 · Demostración de resultados y evidencias
# MAGIC
# MAGIC Consultas para capturar las evidencias del proyecto tras cada ejecución del job:
# MAGIC conteos por capa, comparación de cargas (time travel), calidad, SCD2, data marts y monitorización.

# COMMAND ----------

dbutils.widgets.text("catalog", "iot_hogar", "Catálogo")
C = dbutils.widgets.get("catalog")

# COMMAND ----------

# MAGIC %md ## 1. Recuento por capa (origen vs resultado)

# COMMAND ----------

display(spark.sql(f"""
SELECT 'bronze.estados_raw' AS tabla, count(*) AS filas FROM {C}.bronze.estados_raw
UNION ALL SELECT 'silver.lecturas', count(*) FROM {C}.silver.lecturas
UNION ALL SELECT 'silver.lecturas_rechazadas', count(*) FROM {C}.silver.lecturas_rechazadas
UNION ALL SELECT 'silver.dim_sensor', count(*) FROM {C}.silver.dim_sensor
UNION ALL SELECT 'gold.sensor_horario', count(*) FROM {C}.gold.sensor_horario
UNION ALL SELECT 'gold.energia_diaria', count(*) FROM {C}.gold.energia_diaria
UNION ALL SELECT 'gold.confort_diario', count(*) FROM {C}.gold.confort_diario"""))

# COMMAND ----------

# MAGIC %md ## 2. Carga incremental: qué hizo cada ejecución
# MAGIC `duplicados_lote` = misma clave repetida dentro del lote · `filas_actualizadas` = correcciones (versión más reciente) ·
# MAGIC `ya_existentes` = re-envíos/solapes que el MERGE ignora.

# COMMAND ----------

display(spark.sql(f"""
SELECT run_id, filas_entrada, filas_validas, filas_rechazadas, duplicados_lote,
       filas_insertadas, filas_actualizadas, ya_existentes, fallos_por_regla, registrado_en
FROM {C}.ops.metricas_calidad ORDER BY registrado_en"""))

# COMMAND ----------

# MAGIC %md ## 3. Historial Delta de `silver.lecturas` (versiones y métricas del MERGE)

# COMMAND ----------

display(spark.sql(f"""
SELECT version, timestamp, operation,
       operationMetrics.numTargetRowsInserted AS insertadas,
       operationMetrics.numTargetRowsUpdated  AS actualizadas,
       operationMetrics.numSourceRows         AS filas_origen
FROM (DESCRIBE HISTORY {C}.silver.lecturas) ORDER BY version"""))

# COMMAND ----------

# MAGIC %md ## 4. Time travel: comparar la tabla antes y después de la segunda carga

# COMMAND ----------

versiones = [r.version for r in spark.sql(f"DESCRIBE HISTORY {C}.silver.lecturas")
             .filter("operation = 'MERGE'").orderBy("version").collect()]
if len(versiones) >= 2:
    v1, v2 = versiones[0], versiones[1]
    display(spark.sql(f"""
    SELECT a.entity_id, a.ts, a.valor AS valor_v{v1}, b.valor AS valor_v{v2}, b.last_updated
    FROM {C}.silver.lecturas VERSION AS OF {v1} a
    JOIN {C}.silver.lecturas VERSION AS OF {v2} b USING (entity_id, ts)
    WHERE a.valor <> b.valor ORDER BY a.ts"""))
    print(f"Filas v{v1}:", spark.sql(f"SELECT count(*) FROM {C}.silver.lecturas VERSION AS OF {v1}").first()[0],
          f"| Filas v{v2}:", spark.sql(f"SELECT count(*) FROM {C}.silver.lecturas VERSION AS OF {v2}").first()[0])
else:
    print("Ejecuta el job con el lote 2 para ver la comparación")

# COMMAND ----------

# MAGIC %md ## 5. Calidad: registros rechazados por regla

# COMMAND ----------

display(spark.sql(f"""
SELECT motivo, count(*) AS n, collect_set(coalesce(state, left(_corrupt_record, 40)))[0] AS ejemplo
FROM {C}.silver.lecturas_rechazadas LATERAL VIEW explode(motivos) t AS motivo
GROUP BY motivo ORDER BY motivo"""))

# COMMAND ----------

display(spark.sql(f"""
SELECT entity_id, state, last_changed, motivos, left(_corrupt_record, 60) AS corrupto, _source_file
FROM {C}.silver.lecturas_rechazadas ORDER BY _rechazado_en DESC"""))

# COMMAND ----------

# MAGIC %md ### Schema drift capturado en bronze (`_rescued_data`)

# COMMAND ----------

display(spark.sql(f"""
SELECT entity_id, state, _rescued_data, _source_file
FROM {C}.bronze.estados_raw WHERE _rescued_data IS NOT NULL"""))

# COMMAND ----------

# MAGIC %md ## 6. SCD Tipo 2: historial de la dimensión de sensores

# COMMAND ----------

display(spark.sql(f"""
SELECT entity_id, nombre, area, valido_desde, valido_hasta, es_actual
FROM {C}.silver.dim_sensor
WHERE entity_id IN (SELECT entity_id FROM {C}.silver.dim_sensor GROUP BY 1 HAVING count(*) > 1)
   OR valido_desde > (SELECT min(valido_desde) FROM {C}.silver.dim_sensor)
ORDER BY entity_id, valido_desde"""))

# COMMAND ----------

# MAGIC %md ## 7. Data marts gold

# COMMAND ----------

display(spark.sql(f"""
SELECT fecha, nombre, area, consumo_kwh, reinicios_contador, n_lecturas
FROM {C}.gold.energia_diaria ORDER BY fecha"""))

# COMMAND ----------

display(spark.sql(f"""
SELECT fecha, area, temp_media, humedad_media, co2_medio, pct_temp_confort, pct_humedad_confort
FROM {C}.gold.confort_diario ORDER BY fecha, area"""))

# COMMAND ----------

display(spark.sql(f"""
SELECT hora, valor_medio, valor_min, valor_max
FROM {C}.gold.sensor_horario WHERE entity_id = 'sensor.salon_temperatura' ORDER BY hora"""))

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {C}.gold.v_estado_actual ORDER BY area, entity_id"))

# COMMAND ----------

# MAGIC %md ## 8. Monitorización: historial de ejecuciones

# COMMAND ----------

display(spark.sql(f"""
SELECT run_id, tarea, estado, inicio, round(duracion_s, 1) AS duracion_s, filas,
       split(error, '\\n')[0] AS error
FROM {C}.ops.ejecuciones ORDER BY inicio DESC"""))
