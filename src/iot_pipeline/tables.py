"""Definición (DDL) de esquemas y tablas Delta del lakehouse.

Convención de nombres:  <catalogo>.<capa>.<entidad>
  * catalogo : iot_hogar (parametrizable: iot_hogar_dev para pruebas)
  * capa     : bronze | silver | gold | ops
  * entidad  : snake_case en español; sufijo `_raw` en bronze, prefijo `v_` en vistas,
               prefijo `dim_` para dimensiones.
Todas las tablas son *managed*: el ciclo de vida de los ficheros lo gestiona el catálogo.
Los ficheros que sube el generador de datos viven en un *managed volume*
(`bronze.landing`); los checkpoints de Auto Loader en `ops.checkpoints`.
"""
from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:  # pyspark sólo para anotaciones: el DDL se puede exportar sin Spark
    from pyspark.sql import SparkSession

from .config import Settings

SCHEMA_COMMENTS = {
    "bronze": "Datos crudos IoT tal y como llegan (append-only, con linaje de fichero)",
    "silver": "Lecturas limpias, normalizadas y deduplicadas + dimensión de sensores SCD2",
    "gold": "Data marts de consumo: agregados horarios, energía diaria y confort por estancia",
    "ops": "Metadatos operativos: ejecuciones, métricas de calidad y watermarks",
}


def table_ddls(s: Settings) -> dict[str, str]:
    """Devuelve {nombre_completo: DDL}. Se mantiene como SQL para que sea portable."""
    t = s.fqn
    return {
        # ------------------------------------------------------------------ BRONZE
        t("bronze", "estados_raw"): f"""
            CREATE TABLE IF NOT EXISTS {t('bronze', 'estados_raw')} (
              entity_id       STRING    COMMENT 'Identificador de la entidad del sensor (dominio.objeto)',
              state           STRING    COMMENT 'Estado tal cual llega del dispositivo (texto: número, on/off, unavailable...)',
              attributes      STRING    COMMENT 'Atributos de la entidad en JSON crudo (absorbe schema drift)',
              last_changed    STRING    COMMENT 'Instante del cambio de estado (ISO-8601, UTC)',
              last_updated    STRING    COMMENT 'Instante de la última actualización (ISO-8601, UTC)',
              _extracted_at   STRING    COMMENT 'Momento de extracción por el generador',
              _corrupt_record STRING    COMMENT 'Línea original si el JSON no se pudo parsear',
              _rescued_data   STRING    COMMENT 'Campos inesperados o con tipo distinto (schema drift)',
              _source_file    STRING    COMMENT 'Fichero de origen (linaje)',
              _ingested_at    TIMESTAMP COMMENT 'Momento de ingesta en bronze'
            ) USING DELTA
            COMMENT 'Historial de estados de sensores IoT, sin transformar'
            TBLPROPERTIES ('capa'='bronze', 'origen'='simulador-iot',
                           'propietario'='equipo-datos', 'contiene_pii'='false')""",
        t("bronze", "entidades_raw"): f"""
            CREATE TABLE IF NOT EXISTS {t('bronze', 'entidades_raw')} (
              entity_id           STRING,
              friendly_name       STRING,
              device_class        STRING,
              unit_of_measurement STRING,
              state_class         STRING,
              area                STRING,
              domain              STRING,
              _extracted_at       STRING,
              _corrupt_record     STRING,
              _rescued_data       STRING,
              _source_file        STRING,
              _ingested_at        TIMESTAMP
            ) USING DELTA
            COMMENT 'Instantáneas del registro de sensores (nombre, área, unidad)'
            TBLPROPERTIES ('capa'='bronze', 'origen'='simulador-iot',
                           'propietario'='equipo-datos', 'contiene_pii'='false')""",
        # ------------------------------------------------------------------ SILVER
        t("silver", "lecturas"): f"""
            CREATE TABLE IF NOT EXISTS {t('silver', 'lecturas')} (
              entity_id        STRING    NOT NULL COMMENT 'Clave de negocio (1/2)',
              ts               TIMESTAMP NOT NULL COMMENT 'Instante de la lectura en UTC (clave de negocio 2/2)',
              fecha            DATE      COMMENT 'Fecha local (Europe/Madrid) de la lectura',
              valor            DOUBLE    COMMENT 'Valor numérico normalizado (binarios: 1=on, 0=off)',
              unidad           STRING    COMMENT 'Unidad normalizada (°C, %, W, kWh, ...)',
              magnitud         STRING    COMMENT 'clase de dispositivo (temperature, humidity, power...)',
              estado_original  STRING    COMMENT 'Estado original antes de normalizar',
              unidad_original  STRING    COMMENT 'Unidad original antes de normalizar',
              last_updated     TIMESTAMP COMMENT 'Versión del registro en origen (para resolver conflictos)',
              _ingested_at     TIMESTAMP COMMENT 'Ingesta en bronze del registro ganador',
              _procesado_en    TIMESTAMP COMMENT 'Último MERGE que tocó la fila'
            ) USING DELTA
            COMMENT 'Lecturas de sensores validadas, normalizadas y sin duplicados. Clave: (entity_id, ts)'
            TBLPROPERTIES ('capa'='silver', 'propietario'='equipo-datos', 'contiene_pii'='false')""",
        t("silver", "lecturas_rechazadas"): f"""
            CREATE TABLE IF NOT EXISTS {t('silver', 'lecturas_rechazadas')} (
              entity_id       STRING,
              state           STRING,
              attributes      STRING,
              last_changed    STRING,
              motivos         ARRAY<STRING> COMMENT 'Reglas de calidad incumplidas',
              _corrupt_record STRING,
              _source_file    STRING,
              _ingested_at    TIMESTAMP,
              _run_id         STRING,
              _rechazado_en   TIMESTAMP
            ) USING DELTA
            COMMENT 'Cuarentena: registros de bronze que no superan las reglas de calidad'
            TBLPROPERTIES ('capa'='silver', 'propietario'='equipo-datos')""",
        t("silver", "dim_sensor"): f"""
            CREATE TABLE IF NOT EXISTS {t('silver', 'dim_sensor')} (
              sensor_sk      BIGINT    COMMENT 'Clave subrogada (hash de entity_id + valido_desde)',
              entity_id      STRING    COMMENT 'Clave de negocio',
              nombre         STRING,
              area           STRING    COMMENT 'Estancia donde está instalado el sensor',
              magnitud       STRING,
              unidad         STRING,
              state_class    STRING    COMMENT 'measurement | total_increasing ...',
              dominio        STRING,
              hash_atributos STRING    COMMENT 'Hash de los atributos versionados (detección de cambios)',
              valido_desde   TIMESTAMP,
              valido_hasta   TIMESTAMP COMMENT 'NULL = versión vigente',
              es_actual      BOOLEAN
            ) USING DELTA
            COMMENT 'Dimensión de sensores con historial de cambios (SCD Tipo 2)'
            TBLPROPERTIES ('capa'='silver', 'propietario'='equipo-datos', 'scd'='tipo2')""",
        # ------------------------------------------------------------------ GOLD
        t("gold", "sensor_horario"): f"""
            CREATE TABLE IF NOT EXISTS {t('gold', 'sensor_horario')} (
              entity_id      STRING,
              hora           TIMESTAMP COMMENT 'Inicio de la hora (UTC)',
              fecha          DATE      COMMENT 'Fecha local',
              magnitud       STRING,
              unidad         STRING,
              valor_medio    DOUBLE,
              valor_min      DOUBLE,
              valor_max      DOUBLE,
              n_lecturas     BIGINT,
              _actualizado_en TIMESTAMP
            ) USING DELTA
            COMMENT 'Data mart 1: estadísticas horarias por sensor'
            TBLPROPERTIES ('capa'='gold', 'propietario'='equipo-datos')""",
        t("gold", "energia_diaria"): f"""
            CREATE TABLE IF NOT EXISTS {t('gold', 'energia_diaria')} (
              fecha              DATE,
              entity_id          STRING,
              nombre             STRING,
              area               STRING,
              consumo_kwh        DOUBLE COMMENT 'Suma de incrementos positivos del contador',
              reinicios_contador INT    COMMENT 'Veces que el contador bajó (reset del medidor)',
              n_lecturas         BIGINT,
              _actualizado_en    TIMESTAMP
            ) USING DELTA
            COMMENT 'Data mart 2: consumo eléctrico diario a partir de contadores total_increasing'
            TBLPROPERTIES ('capa'='gold', 'propietario'='equipo-datos')""",
        t("gold", "confort_diario"): f"""
            CREATE TABLE IF NOT EXISTS {t('gold', 'confort_diario')} (
              fecha                 DATE,
              area                  STRING,
              temp_media            DOUBLE,
              temp_min              DOUBLE,
              temp_max              DOUBLE,
              humedad_media         DOUBLE,
              co2_medio             DOUBLE,
              pct_temp_confort      DOUBLE COMMENT '% de lecturas entre 20 y 24 °C',
              pct_humedad_confort   DOUBLE COMMENT '% de lecturas entre 40 y 60 %',
              n_lecturas            BIGINT,
              _actualizado_en       TIMESTAMP
            ) USING DELTA
            COMMENT 'Data mart 3: confort ambiental diario por estancia'
            TBLPROPERTIES ('capa'='gold', 'propietario'='equipo-datos')""",
        # ------------------------------------------------------------------ OPS
        t("ops", "ejecuciones"): f"""
            CREATE TABLE IF NOT EXISTS {t('ops', 'ejecuciones')} (
              run_id       STRING,
              tarea        STRING,
              intento      INT,
              estado       STRING COMMENT 'SUCCESS | FAILED | SKIPPED',
              inicio       TIMESTAMP,
              fin          TIMESTAMP,
              duracion_s   DOUBLE,
              filas        BIGINT,
              error        STRING,
              entorno      STRING
            ) USING DELTA
            COMMENT 'Historial de ejecuciones del pipeline (monitorización)'""",
        t("ops", "metricas_calidad"): f"""
            CREATE TABLE IF NOT EXISTS {t('ops', 'metricas_calidad')} (
              run_id          STRING,
              tabla           STRING,
              filas_entrada   BIGINT,
              filas_validas   BIGINT,
              filas_rechazadas BIGINT,
              duplicados_lote BIGINT COMMENT 'Duplicados dentro del micro-lote (misma clave)',
              filas_insertadas BIGINT COMMENT 'Claves nuevas insertadas por el MERGE',
              filas_actualizadas BIGINT COMMENT 'Claves existentes corregidas (versión más reciente)',
              ya_existentes   BIGINT COMMENT 'Claves ya presentes e idénticas (re-envíos/solapes)',
              fallos_por_regla MAP<STRING, BIGINT>,
              registrado_en   TIMESTAMP
            ) USING DELTA
            COMMENT 'Métricas de calidad por ejecución'""",
        t("ops", "watermarks"): f"""
            CREATE TABLE IF NOT EXISTS {t('ops', 'watermarks')} (
              proceso        STRING,
              valor          TIMESTAMP,
              actualizado_en TIMESTAMP
            ) USING DELTA
            COMMENT 'Marcas de agua para procesos incrementales batch (gold, SCD2)'""",
    }


def view_ddls(s: Settings) -> dict[str, str]:
    t = s.fqn
    return {
        t("gold", "v_estado_actual"): f"""
            CREATE OR REPLACE VIEW {t('gold', 'v_estado_actual')}
            COMMENT 'Último valor conocido de cada sensor con sus atributos vigentes'
            AS
            SELECT d.area, d.nombre, l.entity_id, l.magnitud, l.valor, l.unidad, l.ts AS ultima_lectura
            FROM (
              SELECT *, ROW_NUMBER() OVER (PARTITION BY entity_id ORDER BY ts DESC) AS rn
              FROM {t('silver', 'lecturas')}
            ) l
            LEFT JOIN {t('silver', 'dim_sensor')} d
              ON d.entity_id = l.entity_id AND d.es_actual
            WHERE l.rn = 1""",
    }


VOLUMES = {
    ("bronze", "landing"): "Ficheros JSONL del generador de datos IoT",
    ("ops", "checkpoints"): "Checkpoints y esquemas de Auto Loader",
}


def create_all(spark: SparkSession, s: Settings) -> list[str]:
    """Crea catálogo, esquemas, volúmenes, tablas y vistas (idempotente)."""
    created = []
    if s.unity_catalog:
        try:
            spark.sql(f"CREATE CATALOG IF NOT EXISTS {s.catalog} "
                      "COMMENT 'Proyecto DP-750: sensores IoT'")
        except Exception as exc:  # noqa: BLE001 - sin permiso CREATE CATALOG: debe existir ya
            print(f"Aviso: no se pudo crear el catálogo ({type(exc).__name__}); se asume existente")
        created.append(s.catalog)
    for layer, comment in SCHEMA_COMMENTS.items():
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {s.schema_fqn(layer)} COMMENT '{comment}'")
        created.append(s.schema_fqn(layer))
    if s.unity_catalog:
        for (layer, name), comment in VOLUMES.items():
            spark.sql(f"CREATE VOLUME IF NOT EXISTS {s.schema_fqn(layer)}.{name} COMMENT '{comment}'")
            created.append(f"{s.schema_fqn(layer)}.{name}")
    for name, ddl in {**table_ddls(s), **view_ddls(s)}.items():
        spark.sql(ddl)
        created.append(name)
    return created
