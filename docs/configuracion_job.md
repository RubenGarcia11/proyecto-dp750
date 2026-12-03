# Configuración manual del Lakeflow Job (sin Asset Bundles)

Si no se usa `databricks bundle deploy`, el job se crea desde la UI con la misma definición que
[`resources/iot_pipeline.job.yml`](../resources/iot_pipeline.job.yml).

1. **Jobs & Pipelines → Create → Job**. Nombre: `iot-hogar-pipeline`.
2. **Job parameters**: `catalog = iot_hogar`, `fail_task = ` (vacío).
3. Añadir las tareas (tipo *Notebook*, origen *Workspace* apuntando al Git folder, cómputo **Serverless**):

| Task key | Notebook | Depends on | Parámetros de tarea | Reintentos |
|---|---|---|---|---|
| `setup` | `notebooks/00_setup` | — | `run_id = {{job.run_id}}` | 0 |
| `bronze_estados` | `notebooks/01_bronze_ingesta` | setup | `dataset = estados`, `run_id = {{job.run_id}}` | 2 (30 s) |
| `bronze_entidades` | `notebooks/01_bronze_ingesta` | setup | `dataset = entidades`, `run_id = {{job.run_id}}` | 2 (30 s) |
| `silver_lecturas` | `notebooks/02_silver_lecturas` | bronze_estados | `run_id = {{job.run_id}}` | 1 |
| `silver_dim_sensor` | `notebooks/03_silver_dim_sensor` | bronze_entidades | `run_id = {{job.run_id}}` | 1 |
| `gold_marts` | `notebooks/04_gold_marts` | silver_lecturas, silver_dim_sensor | `run_id = {{job.run_id}}` | 1 |
| `validacion` | `notebooks/05_validacion` | gold_marts | `run_id = {{job.run_id}}` | 0 |

4. **Trigger**: *File arrival* → `/Volumes/iot_hogar/bronze/landing/`, mínimo 600 s entre ejecuciones.
   (Alternativa: *Scheduled*, p.ej. cada hora.)
5. **Notifications**: email *On failure* al propio usuario.
6. **Advanced**: *Maximum concurrent runs* = 1; *Timeout* = 3600 s; *Duration warning* = 1200 s.

## Evidencias
La definición desplegada y el historial real de ejecuciones (incluida la ejecución con `fail_task = gold_marts`) están en
[evidencias/24_job_definicion_grafo.png](evidencias/24_job_definicion_grafo.png) y
[evidencias/25_job_historial_ejecuciones.png](evidencias/25_job_historial_ejecuciones.png). El estado de cada tarea también queda
registrado en la tabla `iot_hogar.ops.ejecuciones`.
