# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver: limpieza, calidad y carga incremental (Bloques C, D y E)
# MAGIC
# MAGIC Para cada tabla del lote:
# MAGIC
# MAGIC ```
# MAGIC bronze (lote) ─► normalizar y tipar ─► deduplicar ─► reglas de calidad ─┬─► válidos ──► MERGE INTO silver
# MAGIC                                                                         └─► rechazos ─► calidad.rechazos
# MAGIC                                                       métricas de la ejecución ─► calidad.metricas_calidad
# MAGIC ```
# MAGIC
# MAGIC | Tabla silver | Clave de negocio | Estrategia de carga |
# MAGIC |---|---|---|
# MAGIC | `clientes` | `cliente_id` | **SCD Tipo 2**: un cambio cierra la versión actual y abre una nueva |
# MAGIC | `productos` | `producto_id` | **SCD Tipo 1**: un cambio sobrescribe la fila |
# MAGIC | `pedidos` | `pedido_id` | Upsert: inserta los nuevos y actualiza los que cambian (p. ej. de estado) |
# MAGIC | `lineas_pedido` | `pedido_id`, `num_linea` | Upsert |
# MAGIC
# MAGIC **Cómo se evitan duplicados:** (1) deduplicación por clave dentro del lote; (2) `MERGE` por clave de negocio contra silver;
# MAGIC (3) el MERGE solo actualiza si cambia la huella `hash_atributos`, así un registro repetido sin cambios no genera escrituras.
# MAGIC
# MAGIC **Cómo se evitan pérdidas:** nada se descarta en silencio. Lo que no pasa a silver queda en `calidad.rechazos` con el
# MAGIC registro original y las reglas que incumple, y se comprueba que `leidos = duplicados + rechazados + validos`.
# MAGIC
# MAGIC Orden obligatorio: clientes → productos → pedidos → líneas (las reglas de integridad referencial necesitan
# MAGIC que existan antes los clientes y los productos).

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "src")))
from pyspark.sql import functions as F
from ventas.calidad import (aplicar_reglas, construir_rechazos, registrar_metricas, registrar_rechazos,
                            separar_duplicados, separar_validos)
from ventas.config import Nombres, cargar_config
from ventas.reglas import REGLAS_CLIENTES, REGLAS_LINEAS, REGLAS_PEDIDOS, REGLAS_PRODUCTOS
from ventas.transformaciones import (calcular_importes, explotar_lineas, marcar_existencia, normalizar_clientes,
                                     normalizar_pedidos, normalizar_productos)

cfg = cargar_config()
dbutils.widgets.text("catalogo", cfg["catalogo"], "Catálogo")
dbutils.widgets.dropdown("lote", "carga_01", list(cfg["lotes"].keys()), "Lote")
dbutils.widgets.dropdown("forzar", "no", ["no", "si"], "Forzar reproceso fuera de orden")

CATALOGO = dbutils.widgets.get("catalogo")
LOTE = dbutils.widgets.get("lote")
FECHA_EFECTIVA = cfg["lotes"][LOTE]["fecha_carga"]
n = Nombres(cfg, CATALOGO)
T_RECHAZOS, T_METRICAS = n.calidad("rechazos"), n.calidad("metricas_calidad")
ORDEN_DEDUP = [F.col("_fecha_ingesta").desc(), F.col("_fichero")]
print(f"Lote {LOTE} · fecha efectiva {FECHA_EFECTIVA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Control de orden de los lotes
# MAGIC Con SCD2, procesar un lote antiguo **después** de uno más reciente reabriría valores ya superados.
# MAGIC Por eso el proceso se niega a hacerlo salvo que se fuerce de forma explícita.

# COMMAND ----------

procesados = [r.lote for r in spark.table(T_METRICAS).select("lote").distinct().collect()]
posteriores = sorted(l for l in procesados if l > LOTE)
if posteriores and dbutils.widgets.get("forzar") != "si":
    raise RuntimeError(f"Ya se han procesado lotes posteriores a {LOTE}: {posteriores}. "
                       "Reprocesar fuera de orden alteraría el historial SCD2. Usa 99_reset_entorno para empezar de cero.")
print("Lotes ya procesados:", sorted(procesados) or "ninguno")

# COMMAND ----------

def version_actual(tabla):
    return spark.sql(f"DESCRIBE HISTORY {tabla} LIMIT 1").first()["version"]


def ejecutar_merge(sql):
    """Ejecuta un MERGE y devuelve (insertadas, actualizadas) según las métricas que devuelve Databricks."""
    r = spark.sql(sql).first()
    return int(r["num_inserted_rows"]), int(r["num_updated_rows"])


def procesar_calidad(df_normalizado, tabla, claves, reglas, deduplicar=True):
    """Deduplica, aplica reglas, guarda rechazos y devuelve (válidos, métricas parciales)."""
    if deduplicar:
        unicos, duplicados = separar_duplicados(df_normalizado, claves, ORDEN_DEDUP)
    else:
        unicos, duplicados = df_normalizado, None
    validos, rechazados = separar_validos(aplicar_reglas(unicos, reglas))

    todos_rechazos = rechazados if duplicados is None else rechazados.unionByName(duplicados)
    registrar_rechazos(spark, construir_rechazos(todos_rechazos, LOTE, tabla, claves), T_RECHAZOS, LOTE, tabla)

    metricas = {
        "lote": LOTE, "tabla": tabla,
        "leidos": df_normalizado.count(),
        "duplicados": 0 if duplicados is None else duplicados.count(),
        "rechazados": rechazados.count(),
        "validos": validos.count(),
    }
    assert metricas["leidos"] == metricas["duplicados"] + metricas["rechazados"] + metricas["validos"], metricas
    print(f"{tabla}: {metricas}")
    return validos, metricas


def cerrar_metricas(metricas, tabla_silver, version_antes, insertados, actualizados):
    metricas.update(insertados=insertados, actualizados=actualizados,
                    version_antes=version_antes, version_despues=version_actual(tabla_silver))
    registrar_metricas(spark, T_METRICAS, metricas)
    return metricas


resultados = []

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Clientes · SCD Tipo 2
# MAGIC Truco del MERGE SCD2: los clientes que cambian se envían **dos veces**. Con `merge_key = cliente_id` cierran la versión
# MAGIC actual (`WHEN MATCHED`); con `merge_key = NULL` no casan con nada y se insertan como versión nueva (`WHEN NOT MATCHED`).

# COMMAND ----------

clientes = normalizar_clientes(spark.table(n.bronze("clientes_raw")).filter(F.col("_lote") == LOTE))
validos, metricas = procesar_calidad(clientes, "clientes", ["cliente_id"], REGLAS_CLIENTES)

(validos.withColumn("lote", F.lit(LOTE))
        .withColumn("fecha_efectiva", F.lit(FECHA_EFECTIVA).cast("date"))
        .createOrReplaceTempView("clientes_lote"))

T = n.silver("clientes")
v0 = version_actual(T)
ins, upd = ejecutar_merge(f"""
MERGE INTO {T} AS d
USING (
    SELECT s.cliente_id AS merge_key, s.* FROM clientes_lote s
    UNION ALL
    SELECT NULL AS merge_key, s.* FROM clientes_lote s
    JOIN {T} act ON act.cliente_id = s.cliente_id AND act.es_actual AND act.hash_atributos <> s.hash_atributos
) AS s
ON d.cliente_id = s.merge_key AND d.es_actual
WHEN MATCHED AND d.hash_atributos <> s.hash_atributos THEN
    UPDATE SET d.es_actual = false, d.fecha_fin = s.fecha_efectiva
WHEN NOT MATCHED THEN
    INSERT (cliente_id, nombre, email, ciudad, segmento, fecha_alta, hash_atributos,
            fecha_inicio, fecha_fin, es_actual, lote_origen)
    VALUES (s.cliente_id, s.nombre, s.email, s.ciudad, s.segmento, s.fecha_alta, s.hash_atributos,
            s.fecha_efectiva, NULL, true, s.lote)
""")
resultados.append(cerrar_metricas(metricas, T, v0, ins, upd))

# COMMAND ----------

# MAGIC %md ## 2. Productos · SCD Tipo 1

# COMMAND ----------

productos = normalizar_productos(spark.table(n.bronze("productos_raw")).filter(F.col("_lote") == LOTE))
validos, metricas = procesar_calidad(productos, "productos", ["producto_id"], REGLAS_PRODUCTOS)
validos.withColumn("lote", F.lit(LOTE)).createOrReplaceTempView("productos_lote")

T = n.silver("productos")
v0 = version_actual(T)
ins, upd = ejecutar_merge(f"""
MERGE INTO {T} AS d
USING productos_lote AS s
ON d.producto_id = s.producto_id
WHEN MATCHED AND d.hash_atributos <> s.hash_atributos THEN UPDATE SET
    d.nombre = s.nombre, d.categoria = s.categoria, d.precio_lista = s.precio_lista, d.activo = s.activo,
    d.hash_atributos = s.hash_atributos, d.fecha_actualizacion = current_timestamp(), d.lote_origen = s.lote
WHEN NOT MATCHED THEN INSERT
    (producto_id, nombre, categoria, precio_lista, activo, hash_atributos, fecha_creacion, fecha_actualizacion, lote_origen)
    VALUES (s.producto_id, s.nombre, s.categoria, s.precio_lista, s.activo, s.hash_atributos,
            current_timestamp(), current_timestamp(), s.lote)
""")
resultados.append(cerrar_metricas(metricas, T, v0, ins, upd))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Pedidos (cabecera)
# MAGIC Si la cabecera incumple una regla, se rechaza el pedido completo (con sus líneas dentro del JSON del rechazo).
# MAGIC La regla `cliente_existe` comprueba la integridad referencial contra `silver.clientes`.

# COMMAND ----------

pedidos = normalizar_pedidos(spark.table(n.bronze("pedidos_raw")).filter(F.col("_lote") == LOTE))
pedidos = marcar_existencia(pedidos, spark.table(n.silver("clientes")), "cliente_id", "_cliente_existe")
pedidos_validos, metricas = procesar_calidad(pedidos, "pedidos", ["pedido_id"], REGLAS_PEDIDOS)
pedidos_validos.withColumn("lote", F.lit(LOTE)).createOrReplaceTempView("pedidos_lote")

T = n.silver("pedidos")
v0 = version_actual(T)
ins, upd = ejecutar_merge(f"""
MERGE INTO {T} AS d
USING pedidos_lote AS s
ON d.pedido_id = s.pedido_id
WHEN MATCHED AND d.hash_atributos <> s.hash_atributos THEN UPDATE SET
    d.cliente_id = s.cliente_id, d.fecha_pedido = s.fecha_pedido, d.canal = s.canal, d.estado = s.estado,
    d.hash_atributos = s.hash_atributos, d.fecha_actualizacion = current_timestamp(), d.lote_origen = s.lote
WHEN NOT MATCHED THEN INSERT
    (pedido_id, cliente_id, fecha_pedido, canal, estado, hash_atributos, fecha_creacion, fecha_actualizacion, lote_origen)
    VALUES (s.pedido_id, s.cliente_id, s.fecha_pedido, s.canal, s.estado, s.hash_atributos,
            current_timestamp(), current_timestamp(), s.lote)
""")
resultados.append(cerrar_metricas(metricas, T, v0, ins, upd))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Líneas de pedido
# MAGIC Se obtienen **explotando** el array `lineas` de los pedidos válidos (una fila por línea) y se calculan los importes.
# MAGIC Una línea errónea se rechaza sola: el resto del pedido sigue adelante. No se deduplica aquí porque
# MAGIC `(pedido_id, num_linea)` ya es único por construcción (los pedidos llegan deduplicados).

# COMMAND ----------

lineas = calcular_importes(explotar_lineas(pedidos_validos))
lineas = marcar_existencia(lineas, spark.table(n.silver("productos")), "producto_id", "_producto_existe")
lineas_validas, metricas = procesar_calidad(lineas, "lineas_pedido", ["pedido_id", "num_linea"], REGLAS_LINEAS,
                                            deduplicar=False)
lineas_validas.withColumn("lote", F.lit(LOTE)).createOrReplaceTempView("lineas_lote")

T = n.silver("lineas_pedido")
v0 = version_actual(T)
ins, upd = ejecutar_merge(f"""
MERGE INTO {T} AS d
USING lineas_lote AS s
ON d.pedido_id = s.pedido_id AND d.num_linea = s.num_linea
WHEN MATCHED AND d.hash_atributos <> s.hash_atributos THEN UPDATE SET
    d.producto_id = s.producto_id, d.cantidad = s.cantidad, d.precio_unitario = s.precio_unitario,
    d.descuento_pct = s.descuento_pct, d.importe_bruto = s.importe_bruto, d.importe_descuento = s.importe_descuento,
    d.importe_neto = s.importe_neto, d.hash_atributos = s.hash_atributos,
    d.fecha_actualizacion = current_timestamp(), d.lote_origen = s.lote
WHEN NOT MATCHED THEN INSERT
    (pedido_id, num_linea, producto_id, cantidad, precio_unitario, descuento_pct, importe_bruto,
     importe_descuento, importe_neto, hash_atributos, fecha_creacion, fecha_actualizacion, lote_origen)
    VALUES (s.pedido_id, s.num_linea, s.producto_id, s.cantidad, s.precio_unitario, s.descuento_pct,
            s.importe_bruto, s.importe_descuento, s.importe_neto, s.hash_atributos,
            current_timestamp(), current_timestamp(), s.lote)
""")
resultados.append(cerrar_metricas(metricas, T, v0, ins, upd))

# COMMAND ----------

# MAGIC %md ## 5. Resumen de la ejecución

# COMMAND ----------

display(spark.createDataFrame(
    [(r["tabla"], r["leidos"], r["duplicados"], r["rechazados"], r["validos"], r["insertados"], r["actualizados"],
      r["version_antes"], r["version_despues"]) for r in resultados],
    "tabla string, leidos long, duplicados long, rechazados long, validos long, insertados long, actualizados long, "
    "version_antes long, version_despues long"))

# COMMAND ----------

# MAGIC %md ### Rechazos del lote por regla

# COMMAND ----------

display(spark.sql(f"""
    SELECT tabla, regla, count(*) AS registros, collect_list(clave) AS claves
    FROM {T_RECHAZOS} LATERAL VIEW explode(reglas_incumplidas) r AS regla
    WHERE lote = '{LOTE}'
    GROUP BY tabla, regla
    ORDER BY tabla, regla
"""))

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {T_RECHAZOS} WHERE lote = '{LOTE}' ORDER BY tabla, clave"))
