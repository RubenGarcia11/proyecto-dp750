# Evidencias de ejecución

Capturas de las ejecuciones reales en Databricks Free Edition (serverless) usadas en la memoria ([../proyecto.pdf](../proyecto.pdf)) y en la presentación.

**Origen.** Las capturas de notebook son exportaciones de las ejecuciones (`databricks jobs export-run` o export del notebook) renderizadas a imagen.
Los paneles 24–27 se generaron a partir de la respuesta de la API de Jobs o de la salida del terminal local, y llevan su fuente indicada.
El usuario del workspace aparece anonimizado como `usuario@ejemplo.com`.

| Fichero | Qué muestra | Origen |
|---|---|---|
| `01_catalogo_unity_catalog.png` | Catálogo `iot_hogar`: esquemas, tablas, vistas y volúmenes | tarea `setup` (lote 1) |
| `02_bronze_autoloader_lote3.png` | Auto Loader ingiriendo el lote con errores: `_corrupt_record` y `_rescued_data` | tarea `bronze_estados` (lote 3) |
| `03_silver_merge_lote2.png` | Métricas del MERGE de la segunda carga (6.602 insertadas, 25 actualizadas, 487 ya existentes) | tarea `silver_lecturas` (lote 2) |
| `04_scd2_dim_sensor.png` | Versiones SCD2 cerradas y abiertas | tarea `silver_dim_sensor` (lote 2) |
| `05_calidad_rechazos_lote3.png` | 11 rechazos por regla, conversión °F→°C | tarea `silver_lecturas` (lote 3) |
| `06_gold_marts.png` | Rango de fechas recalculado y filas por data mart | tarea `gold_marts` (lote 3) |
| `07_validacion_ejecuciones.png` | 8 validaciones OK y `ops.ejecuciones` | tarea `validacion` (lote 3) |
| `08_fallo_inyectado_traceback.png` | Error controlado con `fail_task=gold_marts` | tarea `gold_marts` (intento 2) |
| `10`–`16_demo_*.png` | Recuento por capa, métricas e historial, time travel, rechazos y drift, SCD2, energía y confort, estado actual y ejecuciones | notebook `20_demo_resultados` |
| `17_seguridad_grants.png` | `SHOW GRANTS`: `account users` sólo accede a `consumo` | notebook `40_seguridad_verificacion` |
| `18_seguridad_tags_propietarios.png` | Tags, comentarios y propietarios | notebook 40 |
| `19_seguridad_efecto_roles.png` | Misma vista con rol analista y con rol ingeniero | notebook 40 |
| `20_linaje.png` | Linaje registrado por Unity Catalog | notebook 40 (API lineage-tracking) |
| `21_optimizacion_resultados.png` | Antes/después: tiempos y ficheros leídos | notebook `30_optimizacion` |
| `22_optimizacion_history_liquid.png` | `DESCRIBE HISTORY` con OPTIMIZE y tabla con Liquid Clustering | notebook 30 |
| `23_tests_databricks.png` | pytest en Databricks | notebook `90_tests` |
| `24_job_definicion_grafo.png` | Definición del Lakeflow Job y grafo de tareas | API de Jobs |
| `25_job_historial_ejecuciones.png` | Historial de las 5 ejecuciones (incluida la fallida) | API de Jobs |
| `26_generador_datos_terminal.png` | Ejecución de `scripts/generar_datos.py` | terminal local |
| `27_pytest_local_terminal.png` | 25 tests en local (PySpark 4.0 + Delta 4.0) | terminal local |

Las gráficas de [../graficas/](../graficas/) se dibujaron con los datos consultados en las tablas gold y ops de Databricks.
