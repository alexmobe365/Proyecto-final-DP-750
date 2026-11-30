# Databricks notebook source
# MAGIC %md
# MAGIC # 99 · Reiniciar el entorno
# MAGIC
# MAGIC Borra **todos** los esquemas del proyecto (bronze, silver, gold y calidad, incluido el volumen con los ficheros)
# MAGIC para repetir la demostración desde cero: `00` → `01/02/03/04` con `carga_01` → `01/02/03/04` con `carga_02`.
# MAGIC
# MAGIC ⚠️ Es una operación destructiva e irreversible. Para ejecutarla hay que escribir `BORRAR` en el widget `confirmar`.
# MAGIC El catálogo no se borra.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "src")))
from ventas.config import cargar_config

cfg = cargar_config()
dbutils.widgets.text("catalogo", cfg["catalogo"], "Catálogo")
dbutils.widgets.text("confirmar", "", "Escribe BORRAR para confirmar")
CATALOGO = dbutils.widgets.get("catalogo")

# COMMAND ----------

if dbutils.widgets.get("confirmar") != "BORRAR":
    dbutils.notebook.exit("No se ha borrado nada: escribe BORRAR en el widget 'confirmar'.")

for esquema in cfg["esquemas"].values():
    spark.sql(f"DROP SCHEMA IF EXISTS {CATALOGO}.{esquema} CASCADE")
    print(f"Eliminado {CATALOGO}.{esquema}")
print("Entorno reiniciado. Ejecuta de nuevo 00_setup_unity_catalog.")
