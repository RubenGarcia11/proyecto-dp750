<div class="portada" markdown="1">

<p class="pre">Práctica 17 · Proyecto final DP-750</p>

# Procesamiento de datos de sensores IoT con Azure Databricks

<p class="sub">Lakehouse incremental Bronze → Silver → Gold en Unity Catalog con calidad de datos, MERGE, SCD2, Lakeflow Jobs, seguridad, optimización y despliegue con Asset Bundles</p>

<p class="meta">Máster en Inteligencia Artificial · Módulo Big Data<br>
Nivel 3 (avanzado) · Bloques A–H<br>
Autor: Rubén García<br>
Diciembre 2026</p>

</div>

<div class="indice" markdown="1">

## Índice

1. Objetivo del proyecto
2. Caso de uso y fuentes de datos
3. Arquitectura
4. Modelo de datos
5. Bloques DP-750 implementados
6. Código, consultas y configuraciones clave
7. Calidad, seguridad, automatización y optimización
8. Capturas de ejecuciones y resultados
9. Problemas encontrados y soluciones
10. Conclusiones
11. Anexo: reproducir el proyecto y relación de evidencias

</div>

## 1. Objetivo del proyecto

Construir en Azure Databricks un pipeline **reproducible, incremental y gobernado** que convierta las lecturas en bruto
de los sensores de una vivienda domotizada en tablas analíticas fiables: consumo eléctrico diario, confort por estancia y
estadísticas horarias de cada sensor.

Objetivos concretos:

* Ingerir de forma incremental ficheros JSON con **Auto Loader** sin perder ni duplicar registros.
* Separar datos válidos y rechazados con **6 reglas de calidad** trazables, y normalizar unidades y tipos.
* Integrar cada carga con **`MERGE INTO`** por clave de negocio, aplicando correcciones y siendo idempotente.
* Mantener el historial de los sensores (renombrados, cambios de estancia) con una **dimensión SCD Tipo 2**.
* Orquestar todo con un **Lakeflow Job** con dependencias, reintentos, notificaciones y validación final.
* Aplicar **seguridad** (privilegios mínimos, vistas dinámicas con filtro de filas y enmascarado) y **gobierno** (tags, comentarios, linaje).
* **Medir** una optimización (antes/después) y desplegar el proyecto desde GitHub con **Asset Bundles** y **pytest**.

Todo se ha ejecutado en un workspace real de **Databricks Free Edition (serverless)**. Las cifras de este documento son las
obtenidas en esas ejecuciones.

## 2. Caso de uso y fuentes de datos

### 2.1 Problema de negocio

Una vivienda domotizada genera miles de lecturas al día (temperatura, humedad, CO₂, presión, potencia y energía eléctrica,
puertas y movimiento). Los datos en bruto no permiten responder de forma fiable a preguntas como *¿cuánto se consume
cada día?*, *¿qué estancias pasan más tiempo fuera de confort?* o *¿cuándo se dispara el CO₂?*, porque:

* el valor llega como **texto** (`"21.5"`, `"on"`, `"unavailable"`) y mezcla **unidades** (°C/°F, W/kW, Wh/kWh/MWh, hPa/Pa);
* hay **duplicados** (extracciones solapadas y reenvíos) y **correcciones** de valores ya enviados;
* aparecen **líneas corruptas**, `entity_id` mal formados, marcas de tiempo nulas o futuras y valores físicamente imposibles;
* los sensores **cambian de nombre o de estancia**, y llegan **campos nuevos** sin aviso (*schema drift*);
* el contador de energía **se reinicia** a cero tras un corte.

### 2.2 Fuente de datos

Los datos los genera el script **`scripts/generar_datos.py`** (sólo librería estándar), que simula **16 sensores** con patrones
realistas: ciclo diario de temperatura, calefacción, duchas en el baño, ocupación del salón (CO₂), consumo con picos y sensores
binarios que sólo emiten cuando cambian. Escribe ficheros **JSONL** en el *managed volume* `/Volumes/iot_hogar/bronze/landing/`
con el formato habitual de un hub domótico:

| Dataset | Ruta | Contenido |
|---|---|---|
| `estados` | `estados/AAAA/MM/DD/*.jsonl` | un registro por cambio de estado: `entity_id`, `state` (texto), `attributes` (JSON variable), `last_changed`, `last_updated`, `_extracted_at` |
| `entidades` | `entidades/AAAA/MM/DD/*.jsonl` | instantánea del registro de sensores: nombre, estancia, unidad, clase |

Se generan tres lotes que reproducen la vida real del sistema:

| Lote | Qué simula | Volumen |
|---|---|---|
| 1 · carga inicial | 7 días de histórico de 16 sensores | 14.438 lecturas |
| 2 · carga incremental | 3 días nuevos + 6 h solapadas con el lote 1 (reenvíos), 25 correcciones, 25 duplicados en el propio lote, un sensor movido de estancia, otro renombrado y uno nuevo | 7.139 lecturas |
| 3 · datos erróneos | JSON corrupto, `entity_id` inválido, fechas nulas/futuras, `unavailable`, texto no numérico, valores fuera de rango, °F, reinicio de contador y un campo nuevo | 88 lecturas |

Los datos son **sintéticos**: no contienen información personal ni credenciales. En `data/sample/` hay muestras pequeñas del formato.

![Ejecución local del generador de datos (lotes 1, 2 y 3)](evidencias/26_generador_datos_terminal.png)

## 3. Arquitectura

![Arquitectura de la solución](arquitectura.png)

**Recorrido de los datos:** `Generador Python → JSONL en Volume → Bronze (crudo + linaje de fichero) → Silver (limpio, único, SCD2) → Gold (agregado) → Consumo (vistas seguras)`.
El esquema `ops` guarda el historial de ejecuciones, las métricas de calidad de cada lote y las marcas de agua de los procesos incrementales.

| Capa | Qué contiene | Cómo se escribe |
|---|---|---|
| Bronze | copia fiel de los ficheros, con `_source_file`, `_ingested_at`, `_corrupt_record`, `_rescued_data` | Auto Loader `availableNow`, sólo *append* |
| Silver | lecturas tipadas, en unidad canónica y únicas por `(entity_id, ts)`; cuarentena de rechazos; dimensión SCD2 | `MERGE INTO` con marca de agua sobre `_ingested_at` |
| Gold | 3 data marts (horario, energía diaria, confort diario) + vista de estado actual | recálculo del rango de fechas afectado con `replaceWhere` |
| Consumo | vistas dinámicas para analistas | `GRANT SELECT` a `account users` |

**Cómputo.** Se usa **serverless** para el job y los notebooks, y un **SQL warehouse serverless** para el SQL de seguridad y las consultas.
Es el único cómputo disponible en Free Edition, y además es el adecuado para cargas cortas y esporádicas como esta: arranca en segundos, no hay que dimensionar
clústeres y no se paga por tiempo ocioso. Con volúmenes mayores y ejecuciones continuas, un *job compute* clásico dimensionado sería más barato.

## 4. Modelo de datos

Catálogo **`iot_hogar`** con cinco esquemas (uno por capa, más `consumo` y `ops`):

![Catálogo iot_hogar en Unity Catalog: esquemas, tablas y volúmenes](evidencias/01_catalogo_unity_catalog.png)

| Esquema | Objeto | Grano / clave | Descripción |
|---|---|---|---|
| bronze | `estados_raw` | 1 fila por línea de fichero | estados crudos y columnas técnicas |
| bronze | `entidades_raw` | 1 fila por entidad e instantánea | registro de sensores |
| bronze | volume `landing` | — | ficheros de entrada (managed volume) |
| silver | `lecturas` | **(entity_id, ts)** | lecturas válidas: `valor`, `unidad`, `unidad_origen`, `magnitud`, `fecha` local |
| silver | `lecturas_rechazadas` | — | cuarentena con el array `motivos` y el `_run_id` |
| silver | `dim_sensor` | `sensor_sk`; (entity_id, valido_desde) | SCD2: `valido_desde`, `valido_hasta`, `es_actual`, `hash_atributos` |
| gold | `sensor_horario` | (entity_id, hora) | media, mínimo, máximo y nº de lecturas |
| gold | `energia_diaria` | (fecha, entity_id) | kWh por día y reinicios de contador |
| gold | `confort_diario` | (fecha, area) | temperatura/humedad/CO₂ medios y % del tiempo en confort |
| gold | `v_estado_actual` (vista) | entity_id | último valor de cada sensor |
| consumo | `v_confort_diario`, `v_energia_diaria`, `v_sensor_horario` | — | vistas seguras para analistas |
| ops | `ejecuciones`, `metricas_calidad`, `watermarks`, `roles_acceso` | — | monitorización y control |
| ops | volume `checkpoints` | — | checkpoints y esquemas de Auto Loader, evidencias |

**Modelo dimensional.** `silver.lecturas` actúa como tabla de hechos y `silver.dim_sensor` como dimensión SCD2. En gold, cada lectura
se une con la versión de la dimensión **vigente en el momento de la lectura** (`ts >= valido_desde AND (ts < valido_hasta OR valido_hasta IS NULL)`).
Así, una lectura anterior al cambio de estancia se sigue atribuyendo a la estancia antigua.

**Convenciones de nombres.** `<catálogo>.<capa>.<entidad>` en `snake_case` y en español. Sufijo `_raw` en bronze, prefijo `dim_` en
dimensiones, `v_` en vistas y `fn_` en funciones, y columnas técnicas con prefijo `_`. Todas las tablas son **managed**: Unity Catalog gestiona
los ficheros, el borrado y la optimización predictiva, y no hace falta un almacenamiento externo propio. Los ficheros de entrada viven en un
*managed volume* por la misma razón. El catálogo es un **parámetro**, así que el mismo código despliega en `iot_hogar` o en un catálogo de pruebas.

## 5. Bloques DP-750 implementados

| Bloque | Qué se ha implementado | Dónde |
|---|---|---|
| **A** · Entorno y Unity Catalog | Cómputo serverless justificado; catálogo, 5 esquemas, 13 tablas, 4 vistas, 2 volúmenes; convenciones de nombres; todo *managed* | `notebooks/00_setup.py`, `sql/01_catalogo_y_tablas.sql` |
| **B** · Seguridad y gobierno | `GRANT`/`REVOKE` de mínimo privilegio; vistas dinámicas con filtro de filas y máscara de columna; funciones de política; tags y comentarios; propietarios; linaje; efecto verificado con dos roles | `sql/03_seguridad.sql`, `notebooks/40_seguridad_verificacion.py` |
| **C** · Ingesta y transformación | Auto Loader sobre JSON; tipado con `try_cast`; normalización de unidades; deduplicación; joins temporales; agregaciones; conciliación origen/resultado | `src/iot_pipeline/bronze.py`, `quality.py`, `silver.py`, `gold.py` |
| **D** · Delta e incremental | Medallion; `MERGE INTO` idempotente con condición de versión; marcas de agua; SCD Tipo 2; `replaceWhere`; `DESCRIBE HISTORY` y *time travel* | `silver.py`, `gold.py`, `notebooks/20_demo_resultados.py` |
| **E** · Calidad y errores | 6 reglas R01–R06; cuarentena; métricas por lote; `_rescued_data` para *schema drift*; 8 validaciones que hacen fallar el job | `quality.py`, `validation.py` |
| **F** · Orquestación | Lakeflow Job de 7 tareas con dependencias, reintentos, notificación por email, alerta de duración, disparador por llegada de ficheros, inyección de fallos y registro en `ops.ejecuciones` | `resources/iot_pipeline.job.yml`, `tasks.py` |
| **G** · Optimización | Consulta representativa sobre 844.680 filas: 200 ficheros pequeños frente a `OPTIMIZE ZORDER` y Liquid Clustering, con tiempos y ficheros leídos | `optimizacion.py`, `notebooks/30_optimizacion.py` |
| **H** · SDLC y despliegue | Git; lógica en paquete Python reutilizable; configuración separada; 25 tests pytest (unitarios + extremo a extremo); Asset Bundle con targets dev/prod; parámetro `catalog` | `databricks.yml`, `tests/`, `config/` |

## 6. Código, consultas y configuraciones clave

El código completo está en el repositorio. Aquí se recogen los fragmentos que sostienen el diseño.

### 6.1 Ingesta incremental con Auto Loader (bronze)

```python
reader = (spark.readStream.format("cloudFiles")
          .option("cloudFiles.format", "json")
          .option("cloudFiles.schemaLocation", s.checkpoint(f"schema_{dataset}"))
          .option("rescuedDataColumn", "_rescued_data"))          # schema drift
df = (reader.option("columnNameOfCorruptRecord", "_corrupt_record")  # JSON corrupto
            .option("mode", "PERMISSIVE").schema(schema).load(s.landing(dataset))
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_ingested_at", F.current_timestamp()))
(df.writeStream.format("delta")
   .option("checkpointLocation", s.checkpoint(f"bronze_{dataset}"))
   .trigger(availableNow=True).toTable(target).awaitTermination())
```

El checkpoint recuerda qué ficheros ya se han leído. Con `availableNow` el stream procesa lo pendiente y se detiene, así que se comporta como un batch incremental dentro del job.

### 6.2 MERGE idempotente con correcciones (silver)

```python
(DeltaTable.forName(spark, "iot_hogar.silver.lecturas").alias("t")
 .merge(df.alias("s"), "t.entity_id = s.entity_id AND t.ts = s.ts")
 .whenMatchedUpdateAll(condition="""
     s.last_updated > t.last_updated
     OR (s.last_updated = t.last_updated AND s.valor <> t.valor)""")
 .whenNotMatchedInsertAll()
 .execute())
```

Un reenvío idéntico casa con la clave pero no cumple la condición, así que no modifica nada. Una corrección trae un
`last_updated` más reciente y actualiza la fila. Las métricas `numTargetRowsInserted/Updated` se leen del commit Delta y se guardan en `ops.metricas_calidad`.

### 6.3 Dimensión SCD Tipo 2 (técnica *staged updates*)

```python
cambios = snapshot.join(actual, "entity_id").filter("n.hash_atributos <> a.hash_atributos")
staged  = (snapshot.withColumn("merge_key", F.col("entity_id"))
           .unionByName(cambios.withColumn("merge_key", F.lit(None))))
(dim.alias("d").merge(staged.alias("u"), "d.entity_id = u.merge_key AND d.es_actual")
   .whenMatchedUpdate("d.hash_atributos <> u.hash_atributos",
                      {"valido_hasta": "u.snapshot_ts", "es_actual": "false"})   # cierra
   .whenNotMatchedInsert(values={..., "valido_desde": "u.snapshot_ts",
                                 "es_actual": "true"})                           # abre
   .execute())
```

### 6.4 Reglas de calidad

```python
"R01_json_valido":       F.col("_corrupt_record").isNull(),
"R02_entity_id_valido":  F.col("entity_id").rlike(r"^[a-z_]+\.[a-z0-9_]+$"),
"R03_timestamp_valido":  ts no nulo, >= 2015-01-01 y <= ahora + 1 h,
"R04_estado_disponible": estado no es unavailable / unknown / vacío,
"R05_valor_numerico":    try_cast(state AS DOUBLE) no nulo (o binario on/off),
"R06_rango_fisico":      valor dentro del rango de su magnitud (sólo si hay valor)
```

Cada fila acumula en un array los nombres de las reglas que incumple. Las filas con el array vacío pasan a silver y el resto van a `lecturas_rechazadas` con sus motivos.

### 6.5 Gold incremental con `replaceWhere`

```python
(mart.write.format("delta").mode("overwrite")
     .option("replaceWhere", f"fecha >= '{d0}' AND fecha <= '{d1}'")
     .saveAsTable("iot_hogar.gold.energia_diaria"))
```

Sólo se recalculan las fechas que han recibido lecturas nuevas. Recalcular un día da siempre el mismo resultado, de modo que la escritura es idempotente.

### 6.6 Seguridad: función de política y vista dinámica

```sql
CREATE OR REPLACE FUNCTION iot_hogar.ops.fn_area_visible(area STRING) RETURNS BOOLEAN
  RETURN iot_hogar.ops.fn_es_ingeniero()
      OR area NOT IN ('dormitorio', 'dormitorio_principal', 'bano');

CREATE OR REPLACE VIEW iot_hogar.consumo.v_energia_diaria AS
  SELECT fecha, nombre, iot_hogar.ops.fn_mascara_consumo(consumo_kwh) AS consumo_kwh
  FROM iot_hogar.gold.energia_diaria;

GRANT USE CATALOG ON CATALOG iot_hogar         TO `account users`;
GRANT USE SCHEMA, SELECT ON SCHEMA iot_hogar.consumo TO `account users`;
REVOKE ALL PRIVILEGES ON SCHEMA iot_hogar.gold FROM `account users`;
```

### 6.7 Lakeflow Job (extracto del Asset Bundle)

```yaml
max_concurrent_runs: 1
parameters: [{name: catalog, default: iot_hogar}, {name: fail_task, default: ""}]
trigger: {pause_status: PAUSED, file_arrival: {url: /Volumes/iot_hogar/bronze/landing/}}
email_notifications: {on_failure: [<usuario del workspace>]}
health: {rules: [{metric: RUN_DURATION_SECONDS, op: GREATER_THAN, value: 1200}]}
tasks:
  - task_key: silver_lecturas
    depends_on: [{task_key: bronze_estados}]
    max_retries: 1
    notebook_task: {notebook_path: ../notebooks/02_silver_lecturas.py}
```

## 7. Calidad, seguridad, automatización y optimización

### 7.1 Calidad de datos (Bloque E)

* **Reglas por fila (R01–R06)**: los rechazos se separan a una cuarentena con su motivo y no llegan a silver ni a gold.
* **Tratamiento sin rechazo**: las unidades no canónicas se convierten (°F→°C, K→°C, kW→W, Wh/MWh→kWh, Pa/mbar→hPa) guardando la original.
  Los campos inesperados quedan en `_rescued_data` y los duplicados se descartan y se cuentan.
* **Métricas por lote** en `ops.metricas_calidad`: filas de entrada, válidas, rechazadas, duplicados, insertadas, actualizadas, ya existentes y fallos por regla.
* **8 validaciones de extremo a extremo** (tarea `validacion`): unicidad de la clave, conciliación bronze↔métricas y rechazos↔métricas, ausencia de nulos,
  rangos físicos, una sola versión vigente por sensor, gold horario cuadra con silver y energía no negativa. Si alguna falla, la tarea lanza
  una excepción y el job termina en **FAILED**.

![Rechazos por regla en el lote 3 (gráfica a partir de ops.metricas_calidad)](graficas/rechazos_por_regla.png)

### 7.2 Seguridad y gobierno (Bloque B)

**Modelo de acceso.** El *ingeniero* es propietario del lakehouse y ve todo. El *analista* sólo puede leer el esquema `consumo`.
En él, las estancias privadas (dormitorios y baño, que revelan horarios de la vivienda) quedan ocultas y el consumo eléctrico llega redondeado a 5 kWh.

**Adaptación a Free Edition.** Free Edition no tiene consola de cuenta, así que no se pueden crear grupos de cuenta, y los grupos de workspace
no son principales de Unity Catalog (`PRINCIPAL_DOES_NOT_EXIST`). Por eso:

* los privilegios se conceden al grupo de cuenta integrado **`account users`** (todos los usuarios menos el propietario), con `REVOKE` explícito en bronze, silver, gold y ops;
* el rol se resuelve con la función `fn_es_ingeniero()`, que comprueba `is_account_group_member('ingenieros_datos')` **o** la tabla de control `ops.roles_acceso`.
  En un workspace con grupos de cuenta basta con crear los grupos y sustituir `account users` por `analistas_iot`.

**Verificación del efecto** (notebook 40, una sola identidad cambiando su rol):

| Rol | `consumo.v_confort_diario` | `consumo.v_energia_diaria` (1 nov) |
|---|---|---|
| analista | 3 estancias (cocina, despacho, salón) | 10,0 kWh (redondeado) |
| ingeniero | 6 estancias | 11,678 kWh (exacto) |

**Gobierno.** Tags en esquemas (`capa`, `retencion`, `acceso`), tablas (`sensibilidad = habitos_domesticos`, `dominio`) y columnas (`tipo_dato = ubicacion`),
comentarios en todas las tablas, columnas y funciones, propietario visible en `information_schema.tables` y **linaje** capturado automáticamente por Unity Catalog.

### 7.3 Automatización (Bloque F)

```
setup ─┬─ bronze_estados ─── silver_lecturas ────┬─ gold_marts ── validacion
       └─ bronze_entidades ── silver_dim_sensor ─┘
```

* **Dependencias** en paralelo donde es posible: estados y entidades se procesan a la vez.
* **Reintentos**: 2 en bronze y 1 en silver/gold, con 30 s entre intentos. Todas las tareas son idempotentes, así que reintentar es seguro.
* **Notificación por email** si el job falla, y **alerta de salud** si dura más de 20 minutos (`timeout_seconds: 3600`).
* **Disparador por llegada de ficheros** al Volume de landing (pausado en dev) y `max_concurrent_runs: 1`, para que dos ejecuciones no compitan por las marcas de agua.
* **Observabilidad**: historial de *runs* de Lakeflow y la tabla `ops.ejecuciones`, con una fila por tarea, estado, duración, filas y mensaje de error.
* **Prueba de errores**: el parámetro `fail_task` inyecta un fallo controlado en la tarea indicada.

### 7.4 Optimización (Bloque G)

**Operación estudiada.** Es la consulta típica de un dashboard: la media horaria de un sensor durante una semana sobre `ops.bench_lecturas`
(**844.680 filas**, 40 réplicas de silver). Para simular muchas cargas incrementales pequeñas, la tabla se escribe en **200 ficheros**
con todos los sensores mezclados.

| Escenario (Databricks serverless, mediana de 5) | Ficheros tabla | Tamaño | Ficheros leídos | Tiempo |
|---|---|---|---|---|
| Antes: 200 ficheros pequeños mezclados | 200 | 6,44 MB | 200 | 0,618 s |
| `OPTIMIZE … ZORDER BY (entity_id, ts)` | 1 | 1,35 MB | 1 | **0,398 s (−35,6 %)** |
| Liquid Clustering `CLUSTER BY (entity_id, fecha)` | 1 | 1,31 MB | 1 | **0,374 s (−39,5 %)** |

![Comparativa de la optimización](graficas/optimizacion.png)

**Interpretación.** Al ordenar los datos se comprimen tanto (6,4 → 1,3 MB) que `OPTIMIZE` los deja en un único fichero. La mejora
en Databricks procede, por tanto, de la **compactación**: se evita abrir 199 ficheros y la sobrecarga de planificación. El *data skipping* por estadísticas
min/max se observa en la prueba local (Spark 4.0 + Delta 4.0, con un tamaño máximo de fichero de 4 MB). Allí quedan 3 ficheros, la consulta lee **sólo 1**
y el tiempo baja de 0,50 s a 0,20 s. Liquid Clustering obtiene el mejor tiempo y además es incremental, así que es la opción recomendada para
`silver.lecturas`. No se ejecuta `VACUUM`, para conservar el *time travel*.

## 8. Capturas de ejecuciones y resultados

**Origen de las capturas.** Las figuras con fondo de notebook son exportaciones de las **ejecuciones reales del job y de los notebooks en
Databricks** (`databricks jobs export-run` / export de notebook) renderizadas a imagen. Las figuras con estilo de terminal o panel se
generaron a partir de la respuesta de la **API de Databricks** (definición e historial del job) o de la **ejecución local** (generador y pytest), y llevan su origen
indicado. Las gráficas se han dibujado con los datos consultados en las tablas de Databricks.

### 8.1 Orquestación: definición del job e historial

![Definición del job iot-hogar-pipeline y grafo de tareas (API de Jobs)](evidencias/24_job_definicion_grafo.png)

![Historial de ejecuciones: lote 1, re-ejecución, lote 2, lote 3 y ejecución con fallo inyectado (API de Jobs)](evidencias/25_job_historial_ejecuciones.png)

### 8.2 Carga inicial e ingesta bronze

![Recuento por capa tras las cargas](evidencias/10_demo_recuento_capas.png)

![Tarea bronze_estados del lote 3: Auto Loader ingiere el lote con errores (corruptos y schema drift)](evidencias/02_bronze_autoloader_lote3.png)

### 8.3 Segunda carga: MERGE incremental

![Salida de la tarea silver_lecturas en el lote 2: 6.602 insertadas, 25 actualizadas, 487 ya existentes, 25 duplicadas en el lote](evidencias/03_silver_merge_lote2.png)

![Resultado del MERGE por lote (ops.metricas_calidad)](graficas/merge_por_lote.png)

![Métricas de calidad por lote y DESCRIBE HISTORY de silver.lecturas](evidencias/11_demo_metricas_e_historial.png)

![Time travel: comparación de silver.lecturas entre la versión de la carga 1 y la de la carga 2](evidencias/12_demo_time_travel.png)

La re-ejecución sin datos nuevos produjo **0 filas nuevas** en todas las capas, y el reenvío de las 6 h solapadas del lote 2 se resolvió
como *ya existentes* o como *actualizadas* (sólo las 25 correcciones), sin duplicados. La validación `silver_clave_unica` lo confirma: 21.117 filas
y 21.117 claves distintas.

### 8.4 Dimensión SCD2

![Tarea silver_dim_sensor del lote 2: versiones cerradas y abiertas](evidencias/04_scd2_dim_sensor.png)

![Historial SCD2: dormitorio → dormitorio_principal, renombrado del sensor de CO₂ y sensor nuevo del despacho](evidencias/14_demo_scd2.png)

### 8.5 Calidad: lote con errores

![Tarea silver_lecturas del lote 3: 11 rechazos por regla, conversión °F→°C](evidencias/05_calidad_rechazos_lote3.png)

![Rechazos con sus motivos y registro con schema drift capturado en _rescued_data](evidencias/13_demo_rechazos_y_drift.png)

### 8.6 Gold y resultados de negocio

![Tarea gold_marts: rango de fechas recalculado y filas por mart](evidencias/06_gold_marts.png)

![Energía diaria y confort por estancia](evidencias/15_demo_energia_confort.png)

![Consumo eléctrico diario (gold.energia_diaria)](graficas/energia_diaria.png)

![Confort por estancia (gold.confort_diario)](graficas/confort_estancias.png)

![Temperatura horaria por estancia (gold.sensor_horario)](graficas/temperatura_horaria.png)

### 8.7 Validación y monitorización

![Tarea validacion: 8 comprobaciones OK y ops.ejecuciones](evidencias/07_validacion_ejecuciones.png)

![Estado actual de los sensores y resumen de ops.ejecuciones (SUCCESS / FAILED)](evidencias/16_demo_estado_actual_ejecuciones.png)

### 8.8 Comportamiento ante errores

Ejecución con `fail_task=gold_marts`: la tarea falla en los dos intentos (reintento configurado), `validacion` queda en
**UPSTREAM_FAILED**, el job termina en **FAILED** (con aviso por email) y `ops.ejecuciones` registra los dos intentos con el error.

![Traza del fallo inyectado en gold_marts](evidencias/08_fallo_inyectado_traceback.png)

### 8.9 Seguridad y gobierno

![SHOW GRANTS: account users sólo tiene acceso a consumo; ningún privilegio en bronze, silver, gold y ops](evidencias/17_seguridad_grants.png)

![Tags, comentarios y propietarios en information_schema](evidencias/18_seguridad_tags_propietarios.png)

![Efecto de las políticas: rol analista frente a rol ingeniero](evidencias/19_seguridad_efecto_roles.png)

![Linaje registrado por Unity Catalog (API de lineage-tracking)](evidencias/20_linaje.png)

### 8.10 Optimización

![Resultados del estudio de optimización en Databricks](evidencias/21_optimizacion_resultados.png)

![DESCRIBE HISTORY con la operación OPTIMIZE y tabla con Liquid Clustering](evidencias/22_optimizacion_history_liquid.png)

### 8.11 Pruebas

![pytest ejecutado en Databricks (notebook 90_tests)](evidencias/23_tests_databricks.png)

![pytest local: 25 tests superados (20 unitarios + 5 de extremo a extremo)](evidencias/27_pytest_local_terminal.png)

## 9. Problemas encontrados y soluciones

| Problema | Causa | Solución |
|---|---|---|
| El workspace *trial* no ejecutaba nada | la cuenta de prueba no tenía créditos | migración a **Databricks Free Edition** (serverless gratuito) |
| La API no podía crear el catálogo | en Free Edition el catálogo necesita el almacenamiento por defecto, que la API no asigna | `CREATE CATALOG iot_hogar` desde SQL (documentado como paso manual) |
| `GRANT … TO analistas_iot` → `PRINCIPAL_DOES_NOT_EXIST` | los grupos de workspace no son principales de UC y Free Edition no permite grupos de cuenta | GRANT a `account users` + rol en `ops.roles_acceso`; verificación cambiando el rol propio |
| `CAST` de `state` fallaba en serverless | ANSI activado: un cast inválido lanza error | `try_cast` y regla R05 para los no numéricos |
| R06 duplicaba motivos | la regla de rango evaluaba también valores nulos (`unavailable`) | R06 sólo se evalúa cuando hay valor |
| Energía: 8 fechas con 7 días de datos | 7 días UTC caen en 8 fechas locales (Europe/Madrid) | agregación por fecha local, test ajustado |
| Reinicio del contador de energía daba consumo negativo | el contador vuelve a 0 tras un corte | si el contador baja, se toma el valor nuevo como consumo y se cuenta el reinicio |
| Varias instantáneas de entidades en un lote | el SCD2 debe aplicarse en orden | se aplican las instantáneas una a una por `snapshot_ts` |
| Tests locales: Spark no arrancaba | Java 25 no es compatible con Spark 4.0 | JDK 21; las tablas se escriben con `format("delta")` explícito (en OSS el formato por defecto es Parquet) |
| `delta.targetFileSize` desconocido en local | propiedad exclusiva de Databricks | sólo se aplica cuando `unity_catalog=True` |
| Duración de tareas mucho mayor en Lakeflow que en `ops.ejecuciones` | en el lote 2, `validacion` tardó 616 s en el job y 8,3 s de cómputo real: arranque y espera de serverless en Free Edition | se registra la duración real en `ops.ejecuciones` y se documenta; en producción, cómputo dedicado o *warm pool* |

**Limitaciones del entorno.** Free Edition no tiene grupos de cuenta. El linaje se consulta con la API de `lineage-tracking` y en serverless no
hay Spark UI clásica, así que se usan las métricas del commit Delta y los ficheros leídos medidos con `_metadata.file_path`. El cómputo es sólo serverless. Ninguna de estas limitaciones impide demostrar los bloques, pero sí han condicionado las decisiones técnicas anteriores.

## 10. Conclusiones

* **Lo esencial es la idempotencia.** El checkpoint de Auto Loader, las marcas de agua y un `MERGE` con condición de versión permiten re-ejecutar
  cualquier tarea, o el job entero, sin duplicar ni perder datos. Las métricas del commit Delta convierten esa garantía en un número verificable
  (0 filas nuevas al re-ejecutar; 487 ya existentes y 25 actualizadas en la segunda carga).
* **La calidad se ve.** Cada fila descartada tiene un motivo trazable, cada lote deja sus métricas y la validación final detiene el job si los números
  no cuadran. El lote con errores muestra las 6 reglas en acción y el *schema drift* capturado sin romper la ingesta.
* **El gobierno se adapta al entorno.** Las restricciones de Free Edition obligaron a diseñar un modelo de roles con tabla de control. Su efecto
  sobre las vistas se ha medido, y el diseño es directamente trasladable a grupos de cuenta.
* **Medir antes de optimizar.** La compactación da −36 % y Liquid Clustering −40 % con un volumen pequeño. La explicación (compresión, ficheros leídos)
  importa más que la cifra, y con volúmenes reales los efectos de compactación y *data skipping* se suman.
* **Reproducible desde GitHub.** Con `databricks bundle deploy` y el notebook de datos de ejemplo se reproduce todo el flujo. Los mismos resultados
  se obtienen en local con pytest (25/25) y en Databricks.

**Mejoras futuras:** migrar silver/gold a *Lakeflow Declarative Pipelines* con `EXPECTATIONS`, aplicar Liquid Clustering a `silver.lecturas`,
conectar una fuente real (MQTT → Event Hubs → Auto Loader), publicar un dashboard AI/BI sobre `consumo` y añadir CI en GitHub Actions con `pytest` y
`databricks bundle validate`.

## 11. Anexo: reproducir el proyecto y relación de evidencias

### Reproducción

```bash
databricks auth login --host https://<workspace>.cloud.databricks.com
# SQL: CREATE CATALOG iot_hogar;   (paso manual en Free Edition)
databricks bundle deploy                       # sube código y crea el job
# notebook 10_cargar_datos_ejemplo  lote=1     # genera datos en el Volume
databricks bundle run iot_pipeline             # ejecuta el pipeline
# repetir con lote=2 y lote=3; sql/03_seguridad.sql; notebooks 20, 30, 40 y 90
```

En local: `pip install -r requirements-dev.txt && pytest -v` (requiere Java 17/21).

### Relación de evidencias (`docs/evidencias/`)

| Fichero | Contenido | Origen |
|---|---|---|
| 01 | Catálogo, esquemas, tablas y volúmenes | notebook en Databricks |
| 02–08 | Salida de las tareas del job (bronze, silver, SCD2, calidad, gold, validación, fallo) | `jobs export-run` |
| 10–16 | Demo de resultados (recuentos, historial, time travel, rechazos, SCD2, gold, ejecuciones) | notebook 20 |
| 17–20 | Seguridad: grants, tags, efecto de roles, linaje | notebook 40 |
| 21–22 | Optimización | notebook 30 |
| 23 | pytest en Databricks | notebook 90 |
| 24–25 | Definición e historial del job | API de Jobs |
| 26–27 | Generador y pytest | terminal local |
