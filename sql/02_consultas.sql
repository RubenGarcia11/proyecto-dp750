-- =============================================================================
-- Consultas de análisis y comprobación (catálogo iot_hogar)
-- =============================================================================

-- 1. Origen vs resultado: filas por capa
SELECT 'bronze' AS capa, count(*) AS filas FROM iot_hogar.bronze.estados_raw
UNION ALL SELECT 'silver (válidas)', count(*) FROM iot_hogar.silver.lecturas
UNION ALL SELECT 'silver (rechazadas)', count(*) FROM iot_hogar.silver.lecturas_rechazadas;

-- 2. Conciliación: cada fila de bronze se valida una vez
SELECT (SELECT count(*) FROM iot_hogar.bronze.estados_raw) AS filas_bronze,
       sum(filas_entrada) AS filas_procesadas,
       sum(filas_validas) AS validas, sum(filas_rechazadas) AS rechazadas,
       sum(duplicados_lote + ya_existentes) AS duplicados_descartados,
       sum(filas_insertadas) AS insertadas, sum(filas_actualizadas) AS actualizadas
FROM iot_hogar.ops.metricas_calidad;

-- 3. Sin duplicados en la clave de negocio (debe devolver 0 filas)
SELECT entity_id, ts, count(*) FROM iot_hogar.silver.lecturas GROUP BY 1, 2 HAVING count(*) > 1;

-- 4. Cobertura por sensor: nº de lecturas, primera y última
SELECT d.area, l.entity_id, d.nombre, count(*) AS lecturas, min(l.ts) AS desde, max(l.ts) AS hasta
FROM iot_hogar.silver.lecturas l
LEFT JOIN iot_hogar.silver.dim_sensor d ON d.entity_id = l.entity_id AND d.es_actual
GROUP BY ALL ORDER BY d.area, l.entity_id;

-- 5. Consumo eléctrico diario y media móvil de 7 días
SELECT fecha, consumo_kwh,
       round(avg(consumo_kwh) OVER (ORDER BY fecha ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2) AS media_7d
FROM iot_hogar.gold.energia_diaria ORDER BY fecha;

-- 6. Estancias con peor confort térmico
SELECT area, round(avg(pct_temp_confort), 1) AS pct_confort_medio, round(avg(temp_media), 1) AS temp_media
FROM iot_hogar.gold.confort_diario GROUP BY area ORDER BY pct_confort_medio;

-- 7. Perfil horario de consumo (hora local)
SELECT hour(from_utc_timestamp(hora, 'Europe/Madrid')) AS hora_local, round(avg(valor_medio)) AS potencia_media_w
FROM iot_hogar.gold.sensor_horario WHERE entity_id = 'sensor.consumo_potencia'
GROUP BY 1 ORDER BY 1;

-- 8. Horas con CO2 elevado (> 1000 ppm) en el salón
SELECT hora, valor_max FROM iot_hogar.gold.sensor_horario
WHERE entity_id = 'sensor.salon_co2' AND valor_max > 1000 ORDER BY hora;

-- 9. Historial de la tabla y time travel
DESCRIBE HISTORY iot_hogar.silver.lecturas;
SELECT count(*) FROM iot_hogar.silver.lecturas VERSION AS OF 1;

-- 10. Monitorización: duración media por tarea y fallos
SELECT tarea, count(*) AS ejecuciones, count_if(estado = 'FAILED') AS fallos,
       round(avg(duracion_s), 1) AS duracion_media_s
FROM iot_hogar.ops.ejecuciones GROUP BY tarea ORDER BY tarea;
