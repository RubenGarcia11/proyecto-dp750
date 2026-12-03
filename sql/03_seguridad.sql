-- =============================================================================
-- Bloque B · Seguridad y gobierno con Unity Catalog            catálogo: iot_hogar
--
-- Modelo de acceso
--   ingeniero -> propietario del lakehouse: lectura/escritura en todas las capas,
--                ve todas las estancias y el consumo exacto.
--   analista  -> sólo puede leer el esquema `consumo` (vistas seguras sobre gold):
--                no ve bronze/silver/ops, las estancias privadas (dormitorios y baño,
--                que revelan horarios) quedan ocultas y el consumo llega redondeado.
--
-- Identidades: en Databricks Free Edition no hay consola de cuenta, así que no se
-- pueden crear grupos de cuenta (los grupos de workspace no son principales de UC).
-- Por eso:
--   * los GRANT se conceden al grupo de cuenta integrado `account users`;
--   * el rol de cada usuario se resuelve con una tabla de control (ops.roles_acceso)
--     y, si existe, con la pertenencia al grupo de cuenta `ingenieros_datos`.
-- En Azure Databricks con grupos de cuenta basta con crear `ingenieros_datos` y
-- `analistas_iot` y sustituir `account users` por `analistas_iot`.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 1. Tabla de control de roles
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS iot_hogar.ops.roles_acceso (
  usuario STRING NOT NULL COMMENT 'Email del usuario (current_user())',
  rol     STRING NOT NULL COMMENT 'ingeniero | analista'
) COMMENT 'Asignación de roles para las vistas seguras de la capa consumo';

-- -----------------------------------------------------------------------------
-- 2. Funciones de política (reutilizables en vistas, row filters y column masks)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION iot_hogar.ops.fn_es_ingeniero()
  RETURNS BOOLEAN
  COMMENT 'TRUE si el usuario actual tiene rol ingeniero (grupo de cuenta o tabla de roles)'
  RETURN is_account_group_member('ingenieros_datos')
      OR EXISTS (SELECT 1 FROM iot_hogar.ops.roles_acceso
                 WHERE usuario = current_user() AND rol = 'ingeniero');

CREATE OR REPLACE FUNCTION iot_hogar.ops.fn_area_visible(area STRING)
  RETURNS BOOLEAN
  COMMENT 'Filtro de filas: quien no es ingeniero no ve estancias privadas'
  RETURN iot_hogar.ops.fn_es_ingeniero()
      OR area NOT IN ('dormitorio', 'dormitorio_principal', 'bano');

CREATE OR REPLACE FUNCTION iot_hogar.ops.fn_mascara_consumo(consumo DOUBLE)
  RETURNS DOUBLE
  COMMENT 'Máscara de columna: consumo exacto para ingenieros y redondeado a 5 kWh para el resto'
  RETURN CASE WHEN iot_hogar.ops.fn_es_ingeniero() THEN consumo
              ELSE round(consumo / 5) * 5 END;

-- -----------------------------------------------------------------------------
-- 3. Capa de consumo: vistas dinámicas (filtro de filas + enmascarado)
-- -----------------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS iot_hogar.consumo
  COMMENT 'Vistas seguras para analistas (filtrado de filas y enmascarado de columnas)';

CREATE OR REPLACE VIEW iot_hogar.consumo.v_confort_diario
  COMMENT 'Confort diario por estancia (sin estancias privadas para analistas)'
AS SELECT fecha, area, temp_media, humedad_media, co2_medio, pct_temp_confort, pct_humedad_confort
   FROM iot_hogar.gold.confort_diario
   WHERE iot_hogar.ops.fn_area_visible(area);

CREATE OR REPLACE VIEW iot_hogar.consumo.v_energia_diaria
  COMMENT 'Consumo eléctrico diario (enmascarado para analistas)'
AS SELECT fecha, nombre, iot_hogar.ops.fn_mascara_consumo(consumo_kwh) AS consumo_kwh
   FROM iot_hogar.gold.energia_diaria;

CREATE OR REPLACE VIEW iot_hogar.consumo.v_sensor_horario
  COMMENT 'Estadísticas horarias de sensores de estancias no privadas'
AS SELECT h.entity_id, h.hora, h.fecha, h.magnitud, h.unidad, h.valor_medio, h.valor_min, h.valor_max
   FROM iot_hogar.gold.sensor_horario h
   JOIN iot_hogar.silver.dim_sensor d ON d.entity_id = h.entity_id AND d.es_actual
   WHERE iot_hogar.ops.fn_area_visible(d.area);

-- -----------------------------------------------------------------------------
-- 4. Privilegios (GRANT / REVOKE): mínimo privilegio para analistas
-- -----------------------------------------------------------------------------
GRANT USE CATALOG ON CATALOG iot_hogar         TO `account users`;
GRANT USE SCHEMA  ON SCHEMA  iot_hogar.consumo TO `account users`;
GRANT SELECT      ON SCHEMA  iot_hogar.consumo TO `account users`;
GRANT EXECUTE     ON FUNCTION iot_hogar.ops.fn_es_ingeniero     TO `account users`;
GRANT EXECUTE     ON FUNCTION iot_hogar.ops.fn_area_visible     TO `account users`;
GRANT EXECUTE     ON FUNCTION iot_hogar.ops.fn_mascara_consumo  TO `account users`;

-- Capas internas: ningún privilegio para el resto de usuarios
REVOKE ALL PRIVILEGES ON SCHEMA iot_hogar.bronze FROM `account users`;
REVOKE ALL PRIVILEGES ON SCHEMA iot_hogar.silver FROM `account users`;
REVOKE ALL PRIVILEGES ON SCHEMA iot_hogar.gold   FROM `account users`;
REVOKE ALL PRIVILEGES ON SCHEMA iot_hogar.ops    FROM `account users`;

-- -----------------------------------------------------------------------------
-- 5. (Opcional) Row filter y column mask nativos sobre las tablas gold.
--    Afectan a cualquier consulta sobre la tabla, no sólo a las vistas. Si se
--    aplican, el propietario del job debe tener rol ingeniero para que la
--    validación vea todos los datos.
-- -----------------------------------------------------------------------------
-- ALTER TABLE iot_hogar.gold.confort_diario SET ROW FILTER iot_hogar.ops.fn_area_visible ON (area);
-- ALTER TABLE iot_hogar.gold.energia_diaria ALTER COLUMN consumo_kwh SET MASK iot_hogar.ops.fn_mascara_consumo;
-- Deshacer:
-- ALTER TABLE iot_hogar.gold.confort_diario DROP ROW FILTER;
-- ALTER TABLE iot_hogar.gold.energia_diaria ALTER COLUMN consumo_kwh DROP MASK;

-- -----------------------------------------------------------------------------
-- 6. Metadatos: etiquetas y comentarios
-- -----------------------------------------------------------------------------
ALTER SCHEMA iot_hogar.bronze SET TAGS ('capa' = 'bronze', 'retencion' = '90d');
ALTER SCHEMA iot_hogar.silver SET TAGS ('capa' = 'silver');
ALTER SCHEMA iot_hogar.gold   SET TAGS ('capa' = 'gold');
ALTER SCHEMA iot_hogar.consumo SET TAGS ('capa' = 'consumo', 'acceso' = 'analistas');

ALTER TABLE iot_hogar.gold.confort_diario SET TAGS ('sensibilidad' = 'habitos_domesticos', 'dominio' = 'iot');
ALTER TABLE iot_hogar.gold.energia_diaria SET TAGS ('sensibilidad' = 'habitos_domesticos', 'dominio' = 'energia');
ALTER TABLE iot_hogar.gold.confort_diario ALTER COLUMN area SET TAGS ('tipo_dato' = 'ubicacion');
ALTER TABLE iot_hogar.silver.lecturas_rechazadas SET TAGS ('uso' = 'cuarentena');

COMMENT ON COLUMN iot_hogar.gold.energia_diaria.consumo_kwh IS
  'kWh consumidos en el día (suma de incrementos del contador). Enmascarado para analistas';

-- -----------------------------------------------------------------------------
-- 7. Verificación de la configuración aplicada
-- -----------------------------------------------------------------------------
SHOW GRANTS ON CATALOG iot_hogar;
SHOW GRANTS ON SCHEMA iot_hogar.consumo;
SHOW GRANTS `account users` ON SCHEMA iot_hogar.gold;

SELECT schema_name, tag_name, tag_value FROM iot_hogar.information_schema.schema_tags ORDER BY 1, 2;
SELECT schema_name, table_name, tag_name, tag_value FROM iot_hogar.information_schema.table_tags ORDER BY 1, 2, 3;
SELECT table_schema, table_name, table_owner, comment
FROM iot_hogar.information_schema.tables
WHERE table_schema IN ('bronze', 'silver', 'gold', 'ops', 'consumo') ORDER BY 1, 2;

-- -----------------------------------------------------------------------------
-- 8. Verificación del EFECTO con una sola identidad: cambiar el rol propio
-- -----------------------------------------------------------------------------
-- a) Rol analista
DELETE FROM iot_hogar.ops.roles_acceso WHERE usuario = current_user();
INSERT INTO iot_hogar.ops.roles_acceso VALUES (current_user(), 'analista');
SELECT current_user() AS usuario, iot_hogar.ops.fn_es_ingeniero() AS es_ingeniero;
SELECT area, count(*) AS dias FROM iot_hogar.consumo.v_confort_diario GROUP BY area ORDER BY area;
SELECT fecha, consumo_kwh FROM iot_hogar.consumo.v_energia_diaria ORDER BY fecha;

-- b) Rol ingeniero
UPDATE iot_hogar.ops.roles_acceso SET rol = 'ingeniero' WHERE usuario = current_user();
SELECT current_user() AS usuario, iot_hogar.ops.fn_es_ingeniero() AS es_ingeniero;
SELECT area, count(*) AS dias FROM iot_hogar.consumo.v_confort_diario GROUP BY area ORDER BY area;
SELECT fecha, consumo_kwh FROM iot_hogar.consumo.v_energia_diaria ORDER BY fecha;

-- -----------------------------------------------------------------------------
-- 9. Linaje
-- -----------------------------------------------------------------------------
-- Unity Catalog registra el linaje automáticamente al ejecutar el job:
-- Catalog Explorer > iot_hogar.gold.confort_diario > pestaña "Lineage"
--   bronze.estados_raw -> silver.lecturas -> gold.confort_diario <- silver.dim_sensor
SELECT source_table_full_name, target_table_full_name, entity_type, max(event_time) AS ultima
FROM system.access.table_lineage
WHERE target_table_catalog = 'iot_hogar' AND source_table_full_name IS NOT NULL
GROUP BY ALL ORDER BY target_table_full_name, source_table_full_name;
