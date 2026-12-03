# Databricks notebook source
# MAGIC %md
# MAGIC # 90 · Pruebas automatizadas (pytest) en Databricks
# MAGIC
# MAGIC Ejecuta los tests unitarios de `tests/` sobre el cómputo serverless (reglas de calidad,
# MAGIC normalización, deduplicación, marts gold, join temporal SCD2 y grafo de tareas).
# MAGIC El test E2E (`test_pipeline_e2e.py`) se salta aquí: en Databricks la prueba de extremo a extremo es el propio job.
# MAGIC Se puede añadir como tarea final del job para que un fallo de test bloquee la ejecución.

# COMMAND ----------

# MAGIC %pip install -q pytest

# COMMAND ----------

import os, sys
import pytest

REPO = os.path.abspath("..")
sys.dont_write_bytecode = True            # no escribir __pycache__ en el Git folder
os.chdir(REPO)
codigo = pytest.main(["tests", "-v", "-p", "no:cacheprovider", "--tb=short"])
assert codigo == 0, f"pytest terminó con código {codigo}"
