# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Pruebas unitarias (pytest)
# MAGIC
# MAGIC Ejecuta las pruebas de `tests/` sobre las funciones de `src/ventas/` con la sesión de Spark del notebook.
# MAGIC Prueban la lógica (reglas, deduplicación, normalización, importes) con DataFrames pequeños creados en el propio test,
# MAGIC sin tocar las tablas del proyecto.

# COMMAND ----------

# MAGIC %pip install pytest --quiet

# COMMAND ----------

import os
import sys

import pytest

sys.dont_write_bytecode = True  # los ficheros del workspace no admiten caché .pyc
RAIZ = os.path.abspath(os.path.join(os.getcwd(), ".."))
codigo = pytest.main([os.path.join(RAIZ, "tests"), "-v", "-p", "no:cacheprovider"])
assert codigo == 0, f"Hay pruebas fallidas (código {codigo})"
