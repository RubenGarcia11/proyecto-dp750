# Procesamiento de datos de sensores IoT con Azure Databricks

Proyecto final **DP-750 · Azure Databricks Data Engineer Associate** — nivel 3 (avanzado).

Pipeline lakehouse que ingiere de forma incremental en **Unity Catalog** las lecturas de los sensores de una vivienda
domotizada (generadas con un simulador en Python) y lo transforma por capas **Bronze → Silver → Gold**, con control de calidad,
carga incremental con `MERGE`, dimensión **SCD Tipo 2**, orquestación con **Lakeflow Jobs**, seguridad con
**GRANT/REVOKE y vistas dinámicas** (filtrado de filas y enmascarado de columnas), un estudio de **optimización** medido y
despliegue reproducible con **Databricks Asset Bundles** y **pytest**. Todo se ha ejecutado en un workspace real de
Databricks Free Edition; las cifras de este README son las de esas ejecuciones.

![Arquitectura](docs/arquitectura.png)

| Entregable | Enlace |
|---|---|
| Memoria del proyecto (PDF) | [docs/proyecto.pdf](docs/proyecto.pdf) · fuente: [docs/proyecto.md](docs/proyecto.md) |
| Presentación | [presentation/dp750-project.pptx](presentation/dp750-project.pptx) |
| Evidencias de ejecución en Databricks | [docs/evidencias/](docs/evidencias/) (índice en su README) |
| Gráficas con datos reales | [docs/graficas/](docs/graficas/) |

---

## 1. Descripción

**Problema de negocio.** Una vivienda domotizada genera miles de lecturas al día (temperatura, humedad, CO₂, presión,
potencia y energía eléctrica, puertas y movimiento). Los datos llegan como texto, mezclan unidades (°C/°F, W/kW,
Wh/kWh), incluyen estados no numéricos (`unavailable`, `unknown`), se repiten cuando las extracciones se solapan, traen
correcciones de valores ya enviados y los sensores cambian de nombre o de estancia. Con esos datos en bruto no se
puede responder de forma fiable a preguntas como *¿cuánto consumo cada día?*, *¿qué estancias están fuera de confort?*
o *¿cuándo se dispara el CO₂?*

**Datos.** El script [scripts/generar_datos.py](scripts/generar_datos.py) simula 16 sensores con patrones realistas
(ciclo diario, calefacción, duchas, ocupación, consumo con picos) y genera tres lotes: carga inicial, carga incremental
y un lote con errores deliberados. Los ficheros JSONL se escriben en un *Volume* de Unity Catalog. Un Lakeflow Job en
Databricks serverless:

1. ingiere los ficheros nuevos con **Auto Loader** (bronze, con captura de registros corruptos y *schema drift*);
2. valida 6 **reglas de calidad**, normaliza unidades, separa los rechazos a una tabla de cuarentena y deduplica;
3. integra los datos con **`MERGE INTO`** por la clave de negocio `(entity_id, ts)`: idempotente ante re-envíos y capaz de aplicar correcciones;
4. mantiene una **dimensión de sensores SCD2** (historial de nombre/estancia/unidad);
5. recalcula de forma incremental **3 data marts gold** (estadísticas horarias, energía diaria y confort por estancia);
6. ejecuta **validaciones de extremo a extremo** que hacen fallar el job si los datos no cuadran.

**Resultado esperado.** Tablas gold fiables y gobernadas, listas para dashboards, en las que cada fila descartada tiene un
motivo trazable y cada ejecución queda registrada con sus métricas.

## 2. Arquitectura

```mermaid
flowchart LR
  GEN[Generador Python<br/>generar_datos.py] -->|JSONL| VOL[(Volume<br/>bronze.landing)]
  VOL -->|Auto Loader<br/>availableNow| B[bronze.estados_raw<br/>bronze.entidades_raw]
  B -->|reglas R01-R06<br/>dedup + MERGE| S1[silver.lecturas]
  B -->|rechazos| SQ[silver.lecturas_rechazadas]
  B -->|SCD2 MERGE| SD[silver.dim_sensor]
  S1 --> G1[gold.sensor_horario]
  S1 & SD --> G2[gold.energia_diaria]
  S1 & SD --> G3[gold.confort_diario]
  G2 & G3 --> C[consumo.v_*<br/>vistas seguras]
  C -->|GRANT SELECT| AN((account users))
```

**Recorrido de los datos.** `Generador → JSONL en Volume → Bronze (crudo + linaje) → Silver (limpio, único, SCD2)
→ Gold (agregado) → Consumo (vistas con seguridad)`. El esquema `ops` guarda el historial de ejecuciones, las métricas
de calidad por lote y las marcas de agua de los procesos incrementales.

**Orquestación** (Lakeflow Job `iot-hogar-pipeline`, definido en [resources/iot_pipeline.job.yml](resources/iot_pipeline.job.yml)):

```
setup ─┬─ bronze_estados ── silver_lecturas ────┬─ gold_marts ── validacion
       └─ bronze_entidades ── silver_dim_sensor ┘
```
Reintentos por tarea, notificación por email si falla, alerta si dura más de 20 min, `max_concurrent_runs: 1` y
disparador por **llegada de ficheros** al Volume (al generar un lote, el job arranca solo).

## 3. Tecnologías

Databricks Free Edition (**serverless**; el código funciona igual en Azure Databricks) · Unity Catalog (catálogos, esquemas, volúmenes, tags, linaje, GRANT,
funciones de política) · Delta Lake (`MERGE`, `replaceWhere`, time travel, `DESCRIBE HISTORY`, `OPTIMIZE`/`ZORDER`,
Liquid Clustering) · Auto Loader · Lakeflow Jobs · Databricks Asset Bundles · PySpark · Spark SQL · Python 3 ·
pytest · Git/GitHub.

## 4. Instalación y configuración

### Requisitos
* Workspace de Databricks (Free Edition o trial de Azure) con Unity Catalog y cómputo serverless.
* Permiso para crear un catálogo (o usar uno existente con el parámetro `catalog`).
* Opcional: [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) para desplegar con Asset Bundles.

### Paso 1 · Traer el código al workspace
**Opción A (UI, sin CLI):** *Workspace → Create → Git folder* con la URL de este repositorio.
**Opción B (Asset Bundle):**
```bash
databricks auth login --host https://<tu-workspace>.cloud.databricks.com
databricks bundle validate
databricks bundle deploy          # sube código + crea el Lakeflow Job
```

### Paso 2 · Crear el catálogo, esquemas, volúmenes y tablas
Ejecutar el notebook [notebooks/00_setup.py](notebooks/00_setup.py) (idempotente). DDL equivalente: [sql/01_catalogo_y_tablas.sql](sql/01_catalogo_y_tablas.sql).

### Paso 3 · Generar los datos
**En Databricks** (recomendado): notebook [notebooks/10_cargar_datos_ejemplo.py](notebooks/10_cargar_datos_ejemplo.py)
con `lote = 1`, `2` o `3`. Escribe directamente en `/Volumes/iot_hogar/bronze/landing/`.

**En local** (y subir después los ficheros al Volume desde *Catalog Explorer → Upload to volume*):
```bash
python scripts/generar_datos.py --lote 1            # -> data/landing/estados/... y data/landing/entidades/...
python scripts/generar_datos.py --lote todos --destino /tmp/landing
```
Sólo usa la librería estándar de Python. Hay muestras pequeñas del formato en [data/sample/](data/sample/).

### Paso 4 · Ejecutar el pipeline
* Con bundle: `databricks bundle run iot_pipeline`.
* Desde la UI: *Jobs & Pipelines → iot-hogar-pipeline → Run now* (o crearlo a mano siguiendo [docs/configuracion_job.md](docs/configuracion_job.md)).

### Paso 5 · Seguridad y gobierno
Ejecutar [sql/03_seguridad.sql](sql/03_seguridad.sql) en el editor SQL. Free Edition no tiene consola de cuenta y no permite
crear grupos de cuenta (los grupos de workspace no son principales de Unity Catalog). Por eso los `GRANT` se conceden a
`account users` y el rol (ingeniero/analista) se resuelve con la tabla `ops.roles_acceso`. El efecto se verifica cambiando el rol
propio (sección 8 del script, o de forma automática con el notebook [notebooks/40_seguridad_verificacion.py](notebooks/40_seguridad_verificacion.py), que además muestra grants, tags, propietarios y linaje):

| Rol | `consumo.v_confort_diario` | `consumo.v_energia_diaria` (1 nov) |
|---|---|---|
| analista | 3 estancias (cocina, despacho, salón): se ocultan dormitorios y baño | 10,0 kWh (redondeado a 5) |
| ingeniero | 6 estancias | 11,678 kWh (exacto) |

`SHOW GRANTS` confirma `USE CATALOG` sobre `iot_hogar` y `USE SCHEMA` + `SELECT` sobre `consumo` para `account users`, y ningún
privilegio sobre `gold`, `silver`, `bronze` ni `ops`. Además hay tags en esquemas, tablas y columnas, comentarios en todas las tablas y linaje en
Catalog Explorer.

### Configuración que hay que crear a mano
| Elemento | Dónde | Motivo |
|---|---|---|
| Catálogo `iot_hogar` | Editor SQL: `CREATE CATALOG iot_hogar` | en Free Edition la API no puede crear catálogos con almacenamiento por defecto (por SQL sí) |
| Reanudar el disparador por fichero | Jobs → Trigger → *Resume* | en el target `dev` queda en pausa |

### Pruebas locales (opcional)
Requiere Java 17 o 21.
```bash
pip install -r requirements-dev.txt
pytest -v          # 20 tests unitarios + 5 de extremo a extremo (lote1 → re-ejecución → lote2 → lote3 → fallo)
```
En Databricks: notebook [notebooks/90_tests.py](notebooks/90_tests.py).

## 5. Datos y modelo

### Fuente
Ficheros JSONL generados por [scripts/generar_datos.py](scripts/generar_datos.py) con el formato habitual de un hub domótico:
* `estados/AAAA/MM/DD/*.jsonl`: un registro por cambio de estado con `entity_id` (`sensor.salon_temperatura`),
  `state` (**texto**), `attributes` (JSON variable: `unit_of_measurement`, `device_class`, `state_class`, `friendly_name`),
  `last_changed`, `last_updated` y `_extracted_at`.
* `entidades/AAAA/MM/DD/*.jsonl`: instantánea del registro de sensores (nombre, estancia, unidad, clase).

16 sensores en 8 estancias (salón, dormitorio, cocina, baño, exterior, cuadro eléctrico, lavadero, recibidor); en el lote 2
aparece el despacho y el dormitorio pasa a llamarse dormitorio_principal. Las
lecturas son cada 10 minutos y los sensores binarios sólo emiten cuando cambian. Todos los datos son sintéticos y no contienen
información personal.

### Problemas que presentan los datos y su tratamiento
| Problema | Tratamiento | Dónde |
|---|---|---|
| `state` es texto (`"21.5"`, `"on"`, `"unavailable"`) | `try_cast` a DOUBLE; binarios on/off → 1/0; no disponibles → rechazo R04 | `quality.parse_estados` |
| Unidades mezcladas (°F, K, kW, Wh, MWh, Pa) | conversión a unidad canónica (°C, W, kWh, hPa), guardando la original | `quality.normalizar_unidades` |
| Valores físicamente imposibles (150 °C, 120 %) | rangos por magnitud → rechazo R06 | `quality.RANGOS_FISICOS` |
| Líneas JSON corruptas | `_corrupt_record` en bronze → rechazo R01 | Auto Loader |
| Campos nuevos inesperados (*schema drift*) | `_rescued_data` en bronze; no se rechaza | Auto Loader |
| Duplicados por ventanas solapadas y re-envíos | dedup por `(entity_id, ts)` + `MERGE` idempotente | `silver.deduplicar` / `merge_lecturas` |
| Correcciones de un valor ya cargado | gana el `last_updated` más reciente → `UPDATE` | `MERGE … WHEN MATCHED AND s.last_updated > t.last_updated` |
| Sensores renombrados o movidos de estancia | SCD Tipo 2 + join temporal en gold | `silver.aplicar_scd2`, `gold.con_dimension` |
| Reinicio del contador de energía | si el contador baja, se cuenta el valor nuevo como consumo | `gold.mart_energia_diaria` |
| Timestamps nulos o futuros, `entity_id` mal formado | rechazo R03 / R02 | `quality.reglas` |

### Reglas de calidad
| Regla | Condición de validez |
|---|---|
| R01_json_valido | la línea se pudo parsear |
| R02_entity_id_valido | `^[a-z_]+\.[a-z0-9_]+$` |
| R03_timestamp_valido | no nulo, ≥ 2015-01-01 y ≤ ahora + 1 h |
| R04_estado_disponible | no es `unavailable`, `unknown`, vacío… |
| R05_valor_numerico | el estado se convierte a número (o es un binario reconocido) |
| R06_rango_fisico | dentro del rango de su magnitud (p.ej. humedad 0–100 %, temperatura −40–85 °C) |

### Modelo (catálogo `iot_hogar`)
| Esquema | Tabla | Grano / clave | Descripción |
|---|---|---|---|
| bronze | `estados_raw` | 1 fila por línea de fichero | estados crudos + `_source_file`, `_ingested_at`, `_corrupt_record`, `_rescued_data` |
| bronze | `entidades_raw` | 1 fila por entidad e instantánea | registro de entidades |
| silver | `lecturas` | **(entity_id, ts)** | lecturas válidas, tipadas, normalizadas y únicas |
| silver | `lecturas_rechazadas` | — | cuarentena con array `motivos` |
| silver | `dim_sensor` | sensor_sk; (entity_id, valido_desde) | SCD2: `valido_desde`, `valido_hasta`, `es_actual` |
| gold | `sensor_horario` | (entity_id, hora) | media/mín/máx/nº lecturas |
| gold | `energia_diaria` | (fecha, entity_id) | kWh/día, reinicios de contador |
| gold | `confort_diario` | (fecha, area) | temp./humedad/CO₂ y % del tiempo en confort |
| gold | `v_estado_actual` (vista) | entity_id | último valor de cada sensor |
| consumo | `v_confort_diario`, `v_energia_diaria`, `v_sensor_horario` | — | vistas seguras para analistas |
| ops | `ejecuciones`, `metricas_calidad`, `watermarks` | — | monitorización de ejecuciones y calidad |
| ops | `roles_acceso`, funciones `fn_*` | — | control de roles y funciones de política de seguridad |
| ops | `bench_lecturas` | — | tabla del estudio de optimización |

Convención de nombres: `<catalogo>.<capa>.<entidad>` en `snake_case` y en español; sufijo `_raw` en bronze, prefijo
`dim_` en dimensiones, `v_` en vistas y `fn_` en funciones; columnas técnicas con prefijo `_`. Todas las tablas son **managed** (Unity Catalog gestiona
ficheros, borrado y optimización predictiva); los ficheros de entrada viven en un **managed volume**, porque no
hace falta un almacenamiento externo propio. El catálogo es un parámetro (`catalog`), así que el mismo código despliega en
`iot_hogar` y en un catálogo de pruebas.

## 6. Ejemplos de ejecución

### Demo reproducible (datos sintéticos)
| Paso | Acción | Resultado obtenido en Databricks (idéntico al de `tests/test_pipeline_e2e.py` en local) |
|---|---|---|
| 1 | `10_cargar_datos_ejemplo` lote=1 → Run job | bronze 14.438 · silver 14.438 insertadas · 0 rechazos · 16 sensores · 8 días de energía |
| 2 | Run job otra vez sin datos nuevos | 0 filas nuevas en todas las capas (idempotente) |
| 3 | lote=2 → Run job | 7.139 de entrada · **6.602 insertadas · 25 actualizadas · 487 ya existentes · 25 duplicados en el lote** · 3 versiones SCD2 nuevas (cambio de área, renombrado y sensor nuevo) |
| 4 | lote=3 → Run job | 88 de entrada · **11 rechazadas** (R01–R06), 2 lecturas en °F convertidas a °C, 1 reinicio de contador detectado, 1 registro con *schema drift* (`context`) capturado en `_rescued_data` por Auto Loader |
| 5 | Run job con parámetro `fail_task=gold_marts` | `gold_marts` falla y se reintenta (intento 2 también FAILED), `validacion` queda **UPSTREAM_FAILED**, el job termina FAILED (con notificación por email configurada) y quedan 2 filas `FAILED` en `ops.ejecuciones` con el error |

Salida de `silver_lecturas` en el lote 2:
```
silver.lecturas: entrada=7139 válidas=7139 rechazadas=0 dup_lote=25 insertadas=6602 actualizadas=25 ya_existentes=487
```
Validación final (tarea `validacion`):
```
[OK ] silver_clave_unica                  filas=21117 claves_distintas=21117
[OK ] conciliacion_bronze_metricas        bronze=21665 procesadas=21665
[OK ] conciliacion_rechazos               tabla_rechazos=11 metricas=11
[OK ] silver_sin_nulos                    filas_con_nulos=0
[OK ] silver_rangos_fisicos               fuera_de_rango=0
[OK ] dim_una_version_vigente             sensores_con_varias=0
[OK ] gold_horario_cuadra_con_silver      gold=21117 silver=21117
[OK ] gold_energia_no_negativa            dias_negativos=0
```
Las consultas para capturar todas las evidencias (conteos por capa, `DESCRIBE HISTORY`, time travel entre la
carga 1 y la 2, rechazos por regla, historial SCD2, data marts, ejecuciones) están en
[notebooks/20_demo_resultados.py](notebooks/20_demo_resultados.py) y [sql/02_consultas.sql](sql/02_consultas.sql).

### Resultados

| Consumo eléctrico diario (`gold.energia_diaria`) | Resultado del MERGE por lote (`ops.metricas_calidad`) |
|---|---|
| ![Energía diaria](docs/graficas/energia_diaria.png) | ![MERGE por lote](docs/graficas/merge_por_lote.png) |
| **Confort por estancia** (`gold.confort_diario`) | **Rechazos por regla en el lote 3** |
| ![Confort](docs/graficas/confort_estancias.png) | ![Rechazos](docs/graficas/rechazos_por_regla.png) |

Todas las capturas de las ejecuciones en Databricks (job, MERGE, SCD2, calidad, seguridad, optimización y tests) están en
[docs/evidencias/](docs/evidencias/), con su índice.

### Optimización (Bloque G)
Notebook [notebooks/30_optimizacion.py](notebooks/30_optimizacion.py). Consulta: media horaria de un sensor durante una semana
sobre ~845.000 filas, inicialmente repartidas en 200 ficheros pequeños con todos los sensores mezclados (simulan muchas cargas incrementales).

**Databricks serverless (Free Edition)**, mediana de 5 ejecuciones tras un calentamiento ([docs/resultados/optimizacion_databricks.json](docs/resultados/optimizacion_databricks.json)):

| Escenario | Ficheros tabla | Tamaño | Ficheros leídos | Mediana |
|---|---|---|---|---|
| Antes: 200 ficheros pequeños mezclados | 200 | 6,44 MB | 200 | 0,62 s |
| `OPTIMIZE … ZORDER BY (entity_id, ts)` | 1 | 1,35 MB | 1 | **0,40 s (−36 %)** |
| Liquid Clustering `CLUSTER BY (entity_id, fecha)` | 1 | 1,31 MB | 1 | **0,37 s (−40 %)** |

**Local (Spark 4.0 + Delta 4.0)**, con un tamaño máximo de fichero de 4 MB ([docs/resultados/optimizacion_local.json](docs/resultados/optimizacion_local.json)):
de 200 a 3 ficheros, la consulta lee **1 de 3** (*data skipping* por las estadísticas min/max) y baja de 0,50 s a 0,20 s (−60 %).

**Interpretación.** En Databricks, los datos ordenados comprimen tanto (6,4 → 1,3 MB) que `OPTIMIZE` los deja en un único fichero.
Por eso la mejora procede sobre todo de la **compactación**: se eliminan la apertura de 199 ficheros y la sobrecarga de planificación.
El *data skipping* se aprecia en la prueba local, donde quedan varios ficheros. Con volúmenes reales (GB), ambos efectos se suman.
Liquid Clustering obtiene un resultado algo mejor y es incremental, así que es la opción recomendada para `silver.lecturas`.
No se ejecuta `VACUUM`, para conservar el *time travel* a la versión previa.

## 7. Conclusiones

* **Lo aprendido.** La idempotencia es lo que hace fiable un pipeline incremental: Auto Loader con checkpoint, las marcas de agua
  y un `MERGE` con condición de versión permiten re-ejecutar cualquier tarea sin duplicar ni perder datos. Las métricas
  `numTargetRowsInserted/Updated` del commit Delta convierten esa garantía en evidencia medible.
* **Dificultades y soluciones.**
  * `state` llega como texto y con ANSI activo (serverless) un `CAST` inválido falla. Se resolvió con `try_cast`.
  * La regla de rango marcaba también los `unavailable` (valor nulo), lo que duplicaba motivos. Se acotó para evaluarse sólo con valor.
  * Los datos diarios deben agruparse en hora local: 7 días UTC son 8 fechas en Madrid.
  * El SCD2 con varias instantáneas en un mismo lote exige aplicarlas en orden cronológico.
  * La API no podía crear el catálogo en Free Edition: se crea con `CREATE CATALOG` desde SQL.
  * `GRANT` a grupos de workspace falla (`PRINCIPAL_DOES_NOT_EXIST`) y Free Edition no permite grupos de cuenta: se usa `account users` más la tabla `ops.roles_acceso`.
  * En serverless (Free Edition) las tareas tardan mucho más en el job que su cómputo real (en el lote 2, `validacion` tardó 616 s en el job y 8,3 s según `ops.ejecuciones`) por el arranque y la espera del cómputo. Por eso `ops.ejecuciones` guarda la duración real.

  La lista completa está en la sección 9 de la [memoria](docs/proyecto.pdf).
* **Mejoras futuras.** Migrar silver/gold a *Lakeflow Declarative Pipelines* con `EXPECTATIONS`; Liquid Clustering en
  `silver.lecturas`; sustituir el generador por una fuente real (MQTT → Event Hubs → Auto Loader); un dashboard AI/BI sobre `consumo`;
  CI en GitHub Actions con `pytest` y `databricks bundle validate`.

---

### Estructura del repositorio
```
├── config/               configuración separada del código
├── data/sample/          muestras pequeñas (sintéticas) del formato de entrada
├── databricks.yml        Asset Bundle  ─┐
├── resources/            Lakeflow Job  ─┘
├── docs/                 arquitectura, memoria (proyecto.md/.pdf), evidencias, gráficas, configuración del job, resultados
├── notebooks/            tareas del job (00–05), demo (10, 20), optimización (30), seguridad (40), tests (90), reset (99)
├── presentation/         dp750-project.pptx
├── scripts/              generar_datos.py (generador de datos) · exportar_ddl.py
├── sql/                  DDL, consultas de análisis, seguridad y gobierno
├── src/iot_pipeline/     lógica del pipeline (reutilizada por notebooks y tests)
└── tests/                pytest: unitarios + extremo a extremo
```
Sin secretos en el repositorio: la autenticación de Databricks se hace con el perfil de la CLI o con la sesión del navegador.
Todos los datos son sintéticos.
