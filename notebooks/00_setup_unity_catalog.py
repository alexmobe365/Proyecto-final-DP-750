# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Configuración del entorno en Unity Catalog (Bloque A)
# MAGIC
# MAGIC Crea toda la estructura del proyecto. Se ejecuta **una sola vez** (es idempotente: reejecutarlo no rompe nada).
# MAGIC
# MAGIC **Cómputo elegido: serverless.**
# MAGIC Databricks Free Edition solo ofrece cómputo serverless, pero además es la opción adecuada para este caso:
# MAGIC volúmenes pequeños, ejecuciones cortas y esporádicas, sin tiempo de arranque de clúster y sin coste en reposo.
# MAGIC Con un clúster clásico pagaríamos por máquinas encendidas para procesar unos pocos miles de filas.
# MAGIC
# MAGIC **Organización:**
# MAGIC ```
# MAGIC dp750_ventas                      (catálogo del proyecto)
# MAGIC ├── bronze    datos tal como llegan + volumen landing con los ficheros
# MAGIC ├── silver    datos limpios, tipados, deduplicados e históricos (SCD)
# MAGIC ├── gold      data marts listos para informes
# MAGIC └── calidad   rechazos y métricas de calidad de cada carga
# MAGIC ```
# MAGIC
# MAGIC **Convenciones de nombres:** snake_case en español · bronze con sufijo `_raw` · data marts con prefijo `dm_` ·
# MAGIC vistas con prefijo `vw_` · columnas técnicas con prefijo `_` (`_lote`, `_fichero`, `_fecha_ingesta`).
# MAGIC
# MAGIC **Tablas administradas (managed):** todas las tablas son *managed*. Unity Catalog gestiona su almacenamiento y ciclo
# MAGIC de vida, y Free Edition no permite ubicaciones de almacenamiento propias, así que las tablas externas no aportan nada aquí.
# MAGIC Los ficheros de entrada se guardan en un **volumen administrado** (`bronze.landing`), gobernado igual que las tablas.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "src")))
from ventas.config import Nombres, cargar_config

cfg = cargar_config()
dbutils.widgets.text("catalogo", cfg["catalogo"], "Catálogo")
dbutils.widgets.text("ubicacion_gestionada", "", "Managed location (opcional)")
CATALOGO = dbutils.widgets.get("catalogo")
UBICACION = dbutils.widgets.get("ubicacion_gestionada").strip()
n = Nombres(cfg, CATALOGO)
print("Catálogo:", CATALOGO)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Catálogo, esquemas y volumen
# MAGIC Si el metastore **no tiene almacenamiento raíz** (error `UC_METASTORE_STORAGE_ROOT_URL_NOT_FOUND...`), el catálogo
# MAGIC necesita una ubicación gestionada. Hay dos opciones: crearlo una vez desde **Catalog Explorer** (usa el almacenamiento
# MAGIC por defecto) o indicar en el widget `ubicacion_gestionada` una ruta `abfss://...` de una *external location* existente.
# MAGIC La ruta es propia de cada workspace, por eso no se escribe en el código.

# COMMAND ----------

existe = spark.sql(f"SHOW CATALOGS LIKE '{CATALOGO}'").count() > 0
if existe:
    print(f"El catálogo '{CATALOGO}' ya existe: no se crea.")
else:
    ubicacion_sql = f"MANAGED LOCATION '{UBICACION}'" if UBICACION else ""
    try:
        spark.sql(f"CREATE CATALOG {CATALOGO} {ubicacion_sql} COMMENT 'Proyecto final DP-750: ventas y pedidos'")
        print(f"Catálogo '{CATALOGO}' creado" + (f" en {UBICACION}" if UBICACION else ""))
    except Exception as e:
        raise RuntimeError(
            f"No se pudo crear el catálogo '{CATALOGO}'. Si el error es UC_METASTORE_STORAGE_ROOT_URL_NOT_FOUND, "
            "créalo desde Catalog Explorer o rellena el widget 'ubicacion_gestionada' con una ruta abfss:// de una "
            "external location (Catalog > External data > External locations) y vuelve a ejecutar."
        ) from e

esquemas = {
    "bronze": "Capa bronze: datos tal como llegan de los ficheros, sin limpiar, con columnas de control de carga",
    "silver": "Capa silver: datos limpios, tipados, deduplicados y con historial (SCD1/SCD2)",
    "gold": "Capa gold: data marts agregados para informes",
    "calidad": "Rechazos y métricas de calidad de cada carga",
}
for clave, comentario in esquemas.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{cfg['esquemas'][clave]} COMMENT '{comentario}'")

spark.sql(f"""
  CREATE VOLUME IF NOT EXISTS {CATALOGO}.{cfg['esquemas']['bronze']}.{cfg['volumen_landing']}
  COMMENT 'Zona de aterrizaje: ficheros CSV y JSON de cada lote (una carpeta por lote)'
""")
display(spark.sql(f"SHOW SCHEMAS IN {CATALOGO}"))

# COMMAND ----------

# MAGIC %md ## 2. Tablas bronze
# MAGIC Todas las columnas de negocio son `STRING`: bronze guarda el dato **tal como llega**, también los valores erróneos,
# MAGIC para no perder información. La conversión de tipos se hace en silver.

# COMMAND ----------

CONTROL = """
    _lote STRING COMMENT 'Identificador del lote de carga (carga_01, carga_02...)',
    _fichero STRING COMMENT 'Ruta del fichero de origen',
    _fecha_ingesta TIMESTAMP COMMENT 'Momento de la ingesta en bronze'
"""

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {n.bronze('clientes_raw')} (
    cliente_id STRING, nombre STRING, email STRING, ciudad STRING, segmento STRING, fecha_alta STRING,
    {CONTROL}
) COMMENT 'Clientes tal como llegan en clientes.csv'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {n.bronze('productos_raw')} (
    producto_id STRING, nombre STRING, categoria STRING, precio_lista STRING, activo STRING,
    {CONTROL}
) COMMENT 'Productos tal como llegan en productos.csv'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {n.bronze('pedidos_raw')} (
    pedido_id STRING, cliente_id STRING, fecha_pedido STRING, canal STRING, estado STRING,
    lineas ARRAY<STRUCT<producto_id: STRING, cantidad: STRING, precio_unitario: STRING, descuento_pct: STRING>>,
    _corrupt_record STRING COMMENT 'Texto original de las líneas JSON mal formadas',
    {CONTROL}
) COMMENT 'Pedidos tal como llegan en pedidos.json (un pedido por línea, con array de líneas)'
""")

# COMMAND ----------

# MAGIC %md ## 3. Tablas silver
# MAGIC - `clientes`: **SCD Tipo 2** (guarda el historial de cambios de ciudad, segmento y email).
# MAGIC - `productos`: **SCD Tipo 1** (se sobrescribe el valor; solo interesa el precio actual).
# MAGIC - `pedidos` y `lineas_pedido`: upsert por clave de negocio (los pedidos cambian de estado).

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {n.silver('clientes')} (
    cliente_sk BIGINT GENERATED ALWAYS AS IDENTITY COMMENT 'Clave subrogada (una por versión)',
    cliente_id STRING NOT NULL COMMENT 'Clave de negocio del cliente (C0000)',
    nombre STRING, email STRING, ciudad STRING,
    segmento STRING COMMENT 'Particular, Empresa o VIP',
    fecha_alta DATE,
    hash_atributos STRING COMMENT 'SHA-256 de los atributos: detecta cambios',
    fecha_inicio DATE COMMENT 'Inicio de validez de la versión',
    fecha_fin DATE COMMENT 'Fin de validez (NULL si es la versión actual)',
    es_actual BOOLEAN COMMENT 'TRUE solo en la versión vigente',
    lote_origen STRING COMMENT 'Lote que creó la versión'
) COMMENT 'Dimensión de clientes con historial SCD Tipo 2'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {n.silver('productos')} (
    producto_id STRING NOT NULL COMMENT 'Clave de negocio del producto (P000)',
    nombre STRING, categoria STRING,
    precio_lista DECIMAL(10,2) COMMENT 'Precio de catálogo actual (EUR)',
    activo BOOLEAN,
    hash_atributos STRING,
    fecha_creacion TIMESTAMP, fecha_actualizacion TIMESTAMP, lote_origen STRING
) COMMENT 'Catálogo de productos (SCD Tipo 1)'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {n.silver('pedidos')} (
    pedido_id STRING NOT NULL COMMENT 'Clave de negocio del pedido (PED-000000)',
    cliente_id STRING NOT NULL,
    fecha_pedido DATE,
    canal STRING COMMENT 'web, tienda o app',
    estado STRING COMMENT 'pendiente, enviado, entregado o cancelado',
    hash_atributos STRING,
    fecha_creacion TIMESTAMP, fecha_actualizacion TIMESTAMP, lote_origen STRING
) COMMENT 'Cabecera de pedidos validados'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {n.silver('lineas_pedido')} (
    pedido_id STRING NOT NULL, num_linea INT NOT NULL,
    producto_id STRING NOT NULL,
    cantidad INT, precio_unitario DECIMAL(10,2), descuento_pct DECIMAL(5,2),
    importe_bruto DECIMAL(12,2) COMMENT 'cantidad * precio_unitario',
    importe_descuento DECIMAL(12,2), importe_neto DECIMAL(12,2) COMMENT 'importe_bruto - importe_descuento',
    hash_atributos STRING,
    fecha_creacion TIMESTAMP, fecha_actualizacion TIMESTAMP, lote_origen STRING
) COMMENT 'Líneas de pedido validadas con importes calculados'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Restricciones CHECK en silver
# MAGIC Segunda línea de defensa: aunque el código de validación tuviera un fallo, Delta Lake **rechaza la escritura**
# MAGIC de cualquier fila que incumpla estas restricciones.

# COMMAND ----------

restricciones = [
    (n.silver("lineas_pedido"), "cantidad_positiva", "cantidad > 0"),
    (n.silver("lineas_pedido"), "precio_positivo", "precio_unitario > 0"),
    (n.silver("pedidos"), "estado_valido", "estado IN ('pendiente', 'enviado', 'entregado', 'cancelado')"),
    (n.silver("productos"), "precio_lista_positivo", "precio_lista > 0"),
]
for tabla, nombre, condicion in restricciones:
    existentes = spark.sql(f"SHOW TBLPROPERTIES {tabla}").filter(f"key = 'delta.constraints.{nombre}'").count()
    if existentes == 0:
        spark.sql(f"ALTER TABLE {tabla} ADD CONSTRAINT {nombre} CHECK ({condicion})")
    print(f"✔ {tabla}: CHECK {nombre} ({condicion})")

# COMMAND ----------

# MAGIC %md ## 4. Tablas de calidad

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {n.calidad('rechazos')} (
    lote STRING, tabla STRING,
    clave STRING COMMENT 'Clave de negocio del registro rechazado',
    reglas_incumplidas ARRAY<STRING> COMMENT 'Reglas de calidad que no cumple',
    registro STRING COMMENT 'Registro original en JSON',
    fecha_rechazo TIMESTAMP
) COMMENT 'Registros que no pasan a silver (duplicados o con errores de calidad)'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {n.calidad('metricas_calidad')} (
    lote STRING, tabla STRING,
    leidos BIGINT, duplicados BIGINT, rechazados BIGINT, validos BIGINT,
    insertados BIGINT COMMENT 'Filas insertadas por el MERGE',
    actualizados BIGINT COMMENT 'Filas actualizadas por el MERGE',
    version_antes BIGINT COMMENT 'Versión Delta de la tabla silver antes del MERGE',
    version_despues BIGINT COMMENT 'Versión Delta de la tabla silver después del MERGE',
    fecha_proceso TIMESTAMP
) COMMENT 'Métricas de cada ejecución del proceso silver (histórico de ejecuciones)'
""")

# COMMAND ----------

# MAGIC %md ## 5. Comprobación: objetos creados

# COMMAND ----------

for esq in ["bronze", "silver", "calidad"]:
    print(f"--- {CATALOGO}.{esq}")
    display(spark.sql(f"SHOW TABLES IN {CATALOGO}.{esq}"))
display(spark.sql(f"SHOW VOLUMES IN {CATALOGO}.bronze"))

# COMMAND ----------

display(spark.sql(f"DESCRIBE TABLE EXTENDED {n.silver('clientes')}"))
