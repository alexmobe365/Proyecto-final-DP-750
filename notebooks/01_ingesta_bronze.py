# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Ingesta en bronze (Bloque C)
# MAGIC
# MAGIC Lee los ficheros de un lote desde el volumen `bronze.landing/<lote>/` y los guarda en las tablas `*_raw`.
# MAGIC
# MAGIC - **Fuentes:** `clientes.csv`, `productos.csv` (CSV con cabecera) y `pedidos.json` (JSON por líneas, con un array anidado de líneas).
# MAGIC - **Esquema explícito** en la lectura: no se infiere. Todo es texto, para conservar también los valores erróneos.
# MAGIC - **JSON mal formado:** no detiene la carga. La línea se guarda en `_corrupt_record` y silver la rechaza.
# MAGIC - **Idempotente:** se escribe con `replaceWhere _lote = '<lote>'`. Reejecutar un lote sustituye sus filas, no las duplica.
# MAGIC
# MAGIC Parámetros: `lote` (`carga_01` o `carga_02`) y `copiar_desde_repo`, que simula la llegada de los ficheros copiándolos de `data/sample/` al volumen.

# COMMAND ----------

import os
import shutil
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "src")))
from pyspark.sql import functions as F
from pyspark.sql import types as T
from ventas.config import RUTA_DATOS_EJEMPLO, Nombres, cargar_config

cfg = cargar_config()
dbutils.widgets.text("catalogo", cfg["catalogo"], "Catálogo")
dbutils.widgets.dropdown("lote", "carga_01", list(cfg["lotes"].keys()), "Lote")
dbutils.widgets.dropdown("copiar_desde_repo", "si", ["si", "no"], "Copiar ficheros del repo al volumen")

CATALOGO = dbutils.widgets.get("catalogo")
LOTE = dbutils.widgets.get("lote")
n = Nombres(cfg, CATALOGO)
RUTA_LOTE = n.ruta_lote(LOTE)
FICHEROS = cfg["ficheros"]
print(f"Lote: {LOTE}  ·  ruta: {RUTA_LOTE}")

# COMMAND ----------

# MAGIC %md ## 1. Llegada de los ficheros al volumen

# COMMAND ----------

if dbutils.widgets.get("copiar_desde_repo") == "si":
    origen = os.path.join(RUTA_DATOS_EJEMPLO, LOTE)
    os.makedirs(RUTA_LOTE, exist_ok=True)
    for fichero in FICHEROS.values():
        shutil.copyfile(os.path.join(origen, fichero), f"{RUTA_LOTE}/{fichero}")
        print(f"Copiado {fichero} -> {RUTA_LOTE}/")

display(dbutils.fs.ls(RUTA_LOTE))

# COMMAND ----------

# MAGIC %md ## 2. Lectura con esquema explícito

# COMMAND ----------

def esquema_texto(columnas):
    return T.StructType([T.StructField(c, T.StringType()) for c in columnas])


def columnas_control(df):
    return (df.withColumn("_lote", F.lit(LOTE))
              .withColumn("_fichero", F.col("_metadata.file_path"))
              .withColumn("_fecha_ingesta", F.current_timestamp()))


def leer_csv(fichero, columnas):
    df = (spark.read.format("csv")
          .option("header", "true")
          .option("encoding", "UTF-8")
          .schema(esquema_texto(columnas))
          .load(f"{RUTA_LOTE}/{fichero}"))
    return columnas_control(df)


esquema_linea = T.StructType([T.StructField(c, T.StringType())
                              for c in ["producto_id", "cantidad", "precio_unitario", "descuento_pct"]])
esquema_pedidos = T.StructType([
    *[T.StructField(c, T.StringType()) for c in ["pedido_id", "cliente_id", "fecha_pedido", "canal", "estado"]],
    T.StructField("lineas", T.ArrayType(esquema_linea)),
    T.StructField("_corrupt_record", T.StringType()),
])

clientes_raw = leer_csv(FICHEROS["clientes"], ["cliente_id", "nombre", "email", "ciudad", "segmento", "fecha_alta"])
productos_raw = leer_csv(FICHEROS["productos"], ["producto_id", "nombre", "categoria", "precio_lista", "activo"])
pedidos_raw = columnas_control(
    spark.read.format("json")
    .option("mode", "PERMISSIVE")
    .option("columnNameOfCorruptRecord", "_corrupt_record")
    .schema(esquema_pedidos)
    .load(f"{RUTA_LOTE}/{FICHEROS['pedidos']}"))

display(pedidos_raw.limit(5))

# COMMAND ----------

# MAGIC %md ## 3. Escritura idempotente en bronze

# COMMAND ----------

destinos = {
    "clientes_raw": clientes_raw,
    "productos_raw": productos_raw,
    "pedidos_raw": pedidos_raw,
}
for tabla, df in destinos.items():
    (df.write.format("delta")
       .mode("overwrite")
       .option("replaceWhere", f"_lote = '{LOTE}'")
       .saveAsTable(n.bronze(tabla)))
    print(f"✔ {n.bronze(tabla)} ← lote {LOTE}")

# COMMAND ----------

# MAGIC %md ## 4. Comprobación: filas en el fichero vs filas en bronze

# COMMAND ----------

def lineas_fichero(fichero, con_cabecera):
    total = spark.read.text(f"{RUTA_LOTE}/{fichero}").filter(F.length(F.trim("value")) > 0).count()
    return total - 1 if con_cabecera else total


resumen = []
for tabla, fichero, cabecera in [("clientes_raw", FICHEROS["clientes"], True),
                                  ("productos_raw", FICHEROS["productos"], True),
                                  ("pedidos_raw", FICHEROS["pedidos"], False)]:
    en_fichero = lineas_fichero(fichero, cabecera)
    en_bronze = spark.table(n.bronze(tabla)).filter(F.col("_lote") == LOTE).count()
    resumen.append((tabla, fichero, en_fichero, en_bronze, "OK" if en_fichero == en_bronze else "DIFERENCIA"))

display(spark.createDataFrame(resumen, "tabla string, fichero string, filas_fichero long, filas_bronze long, resultado string"))
assert all(r[-1] == "OK" for r in resumen), "Bronze no coincide con los ficheros de origen"

# COMMAND ----------

display(spark.sql(f"""
  SELECT _lote, count(*) AS filas, count(_corrupt_record) AS json_mal_formado
  FROM {n.bronze('pedidos_raw')} GROUP BY _lote ORDER BY _lote
"""))
