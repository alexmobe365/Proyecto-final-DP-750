# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Validación de resultados y comparación entre cargas
# MAGIC
# MAGIC Pruebas automáticas que demuestran que el pipeline funciona. **Si alguna falla, el notebook termina con error.**
# MAGIC
# MAGIC 1. **Origen vs bronze:** filas del fichero = filas en bronze.
# MAGIC 2. **Conciliación:** `leidos = duplicados + rechazados + validos` (no se pierde ningún registro).
# MAGIC 3. **Resultado esperado:** las métricas coinciden con `data/sample/esperado.json` (calculado por el generador de datos).
# MAGIC 4. **Unicidad** de las claves de negocio en silver.
# MAGIC 5. **Integridad referencial** y reglas de negocio en silver.
# MAGIC 6. **SCD2:** cada cliente tiene exactamente una versión actual.
# MAGIC 7. **Gold cuadra con silver:** el importe neto total coincide en los tres data marts.
# MAGIC
# MAGIC Con `lote = carga_02` se añade la **comparación antes/después** de la segunda carga usando el historial de Delta (time travel).

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "src")))
from pyspark.sql import functions as F
from ventas.config import Nombres, cargar_config, cargar_esperado

cfg = cargar_config()
esperado = cargar_esperado()
dbutils.widgets.text("catalogo", cfg["catalogo"], "Catálogo")
dbutils.widgets.dropdown("lote", "carga_01", list(cfg["lotes"].keys()), "Lote")
CATALOGO = dbutils.widgets.get("catalogo")
LOTE = dbutils.widgets.get("lote")
n = Nombres(cfg, CATALOGO)
T_METRICAS = n.calidad("metricas_calidad")

resultados = []


def comprobar(prueba, ok, detalle=""):
    resultados.append((prueba, "OK" if ok else "FALLO", str(detalle)))


def valor(sql):
    return spark.sql(sql).first()[0]

# COMMAND ----------

# MAGIC %md ## 1-3. Bronze, conciliación y métricas esperadas

# COMMAND ----------

ruta_lote = n.ruta_lote(LOTE)
for tabla, fichero, cabecera in [("clientes_raw", "clientes.csv", True), ("productos_raw", "productos.csv", True),
                                  ("pedidos_raw", "pedidos.json", False)]:
    en_fichero = spark.read.text(f"{ruta_lote}/{fichero}").filter(F.length(F.trim("value")) > 0).count() - int(cabecera)
    en_bronze = spark.table(n.bronze(tabla)).filter(F.col("_lote") == LOTE).count()
    comprobar(f"Fichero = bronze · {fichero}", en_fichero == en_bronze, f"fichero={en_fichero} bronze={en_bronze}")

metricas = spark.sql(f"""
    SELECT *, row_number() OVER (PARTITION BY tabla ORDER BY fecha_proceso) AS ejecucion,
              count(*) OVER (PARTITION BY tabla) AS total_ejecuciones
    FROM {T_METRICAS} WHERE lote = '{LOTE}'
""")
ultima = {r.tabla: r for r in metricas.filter("ejecucion = total_ejecuciones").collect()}
primera = {r.tabla: r for r in metricas.filter("ejecucion = 1").collect()}

for tabla, esp in esperado[LOTE].items():
    m = ultima.get(tabla)
    if m is None:
        comprobar(f"Métricas registradas · {tabla}", False, "no hay métricas: ¿se ejecutó 02_silver_calidad?")
        continue
    comprobar(f"Conciliación leidos = dup + rech + válidos · {tabla}",
              m.leidos == m.duplicados + m.rechazados + m.validos,
              f"{m.leidos} = {m.duplicados} + {m.rechazados} + {m.validos}")
    for campo in ["leidos", "duplicados", "rechazados", "validos"]:
        comprobar(f"Esperado {campo} · {tabla}", m[campo] == esp[campo], f"real={m[campo]} esperado={esp[campo]}")
    p = primera[tabla]
    comprobar(f"MERGE 1ª ejecución (insertados, actualizados) · {tabla}",
              (p.insertados, p.actualizados) == (esp["insertados"], esp["actualizados"]),
              f"real=({p.insertados}, {p.actualizados}) esperado=({esp['insertados']}, {esp['actualizados']})")
    if m.total_ejecuciones > 1:
        comprobar(f"Reejecución idempotente (0 cambios) · {tabla}", (m.insertados, m.actualizados) == (0, 0),
                  f"ejecución {m.total_ejecuciones}: ({m.insertados}, {m.actualizados})")

# COMMAND ----------

# MAGIC %md ## 4-6. Unicidad, integridad y SCD2 en silver

# COMMAND ----------

S = n.silver
pruebas_cero = {
    "Unicidad pedido_id": f"SELECT count(*) - count(DISTINCT pedido_id) FROM {S('pedidos')}",
    "Unicidad (pedido_id, num_linea)": f"SELECT count(*) - count(DISTINCT pedido_id, num_linea) FROM {S('lineas_pedido')}",
    "Unicidad producto_id": f"SELECT count(*) - count(DISTINCT producto_id) FROM {S('productos')}",
    "SCD2: clientes sin exactamente 1 versión actual":
        f"SELECT count(*) FROM (SELECT cliente_id FROM {S('clientes')} GROUP BY cliente_id HAVING count_if(es_actual) <> 1)",
    "SCD2: versiones cerradas sin fecha_fin": f"SELECT count(*) FROM {S('clientes')} WHERE NOT es_actual AND fecha_fin IS NULL",
    "Pedidos con cliente inexistente":
        f"SELECT count(*) FROM {S('pedidos')} p LEFT ANTI JOIN {S('clientes')} c ON c.cliente_id = p.cliente_id",
    "Líneas sin pedido": f"SELECT count(*) FROM {S('lineas_pedido')} l LEFT ANTI JOIN {S('pedidos')} p ON p.pedido_id = l.pedido_id",
    "Líneas con producto inexistente":
        f"SELECT count(*) FROM {S('lineas_pedido')} l LEFT ANTI JOIN {S('productos')} p ON p.producto_id = l.producto_id",
    "Líneas con cantidad o precio no positivos":
        f"SELECT count(*) FROM {S('lineas_pedido')} WHERE NOT (cantidad > 0 AND precio_unitario > 0)",
    "Líneas con importe_neto incoherente":
        f"SELECT count(*) FROM {S('lineas_pedido')} WHERE importe_neto <> importe_bruto - importe_descuento",
    "Pedidos con fecha futura": f"SELECT count(*) FROM {S('pedidos')} WHERE fecha_pedido > current_date()",
}
for prueba, sql in pruebas_cero.items():
    v = valor(sql)
    comprobar(prueba + " = 0", v == 0, f"encontrados={v}")

# Totales de silver: solo se comparan si este es el último lote procesado
ultimo_lote = valor(f"SELECT max(lote) FROM {T_METRICAS}")
if ultimo_lote == LOTE:
    tot = esperado["totales"][LOTE]
    reales = {
        "silver.clientes_filas": valor(f"SELECT count(*) FROM {S('clientes')}"),
        "silver.clientes_actuales": valor(f"SELECT count_if(es_actual) FROM {S('clientes')}"),
        "silver.productos": valor(f"SELECT count(*) FROM {S('productos')}"),
        "silver.pedidos": valor(f"SELECT count(*) FROM {S('pedidos')}"),
        "silver.lineas_pedido": valor(f"SELECT count(*) FROM {S('lineas_pedido')}"),
    }
    for k, v in reales.items():
        comprobar(f"Total esperado · {k}", v == tot[k], f"real={v} esperado={tot[k]}")

# COMMAND ----------

# MAGIC %md ## 7. Gold cuadra con silver

# COMMAND ----------

G = n.gold
neto_silver = valor(f"""SELECT sum(l.importe_neto) FROM {S('lineas_pedido')} l
                        JOIN {S('pedidos')} p ON p.pedido_id = l.pedido_id WHERE p.estado <> 'cancelado'""")
for dm in ["dm_ventas_mensuales", "dm_productos"]:
    v = valor(f"SELECT sum(importe_neto) FROM {G(dm)}")
    comprobar(f"Importe neto {dm} = silver", v == neto_silver, f"{dm}={v} silver={neto_silver}")
v = valor(f"SELECT sum(importe_neto_total) FROM {G('dm_clientes')}")
comprobar("Importe neto dm_clientes = silver", v == neto_silver, f"dm_clientes={v} silver={neto_silver}")
v = valor(f"SELECT count(*) FROM {G('dm_clientes')}")
a = valor(f"SELECT count_if(es_actual) FROM {S('clientes')}")
comprobar("dm_clientes: una fila por cliente actual", v == a, f"dm={v} actuales={a}")

# COMMAND ----------

# MAGIC %md ## Resultado de las pruebas

# COMMAND ----------

df_resultados = spark.createDataFrame(resultados, "prueba string, resultado string, detalle string")
display(df_resultados)
fallos = [r for r in resultados if r[1] == "FALLO"]
print(f"{len(resultados) - len(fallos)} / {len(resultados)} pruebas correctas")
assert not fallos, f"{len(fallos)} pruebas fallidas: {[f[0] for f in fallos]}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Comparación antes / después de la segunda carga (solo `carga_02`)
# MAGIC Las métricas guardan la versión Delta de cada tabla **antes** del MERGE de la carga 2. Con *time travel*
# MAGIC (`VERSION AS OF`) se compara el estado anterior con el actual.

# COMMAND ----------

if LOTE == "carga_02":
    comparacion = []
    for tabla in ["clientes", "productos", "pedidos", "lineas_pedido"]:
        v_antes = primera[tabla].version_antes
        antes = valor(f"SELECT count(*) FROM {S(tabla)} VERSION AS OF {v_antes}")
        despues = valor(f"SELECT count(*) FROM {S(tabla)}")
        comparacion.append((tabla, v_antes, antes, despues, despues - antes))
    display(spark.createDataFrame(comparacion, "tabla string, version_antes long, filas_antes long, filas_despues long, diferencia long"))
else:
    print("La comparación entre cargas se muestra al validar carga_02.")

# COMMAND ----------

# MAGIC %md ### Pedidos que han cambiado de estado entre cargas

# COMMAND ----------

if LOTE == "carga_02":
    v = primera["pedidos"].version_antes
    display(spark.sql(f"""
        SELECT a.pedido_id, a.estado AS estado_antes, d.estado AS estado_despues,
               a.fecha_actualizacion AS actualizado_antes, d.fecha_actualizacion AS actualizado_despues
        FROM {S('pedidos')} VERSION AS OF {v} a
        JOIN {S('pedidos')} d ON d.pedido_id = a.pedido_id
        WHERE a.hash_atributos <> d.hash_atributos
        ORDER BY a.pedido_id
    """))

# COMMAND ----------

# MAGIC %md ### Historial SCD2 de los clientes que han cambiado

# COMMAND ----------

if LOTE == "carga_02":
    display(spark.sql(f"""
        SELECT cliente_sk, cliente_id, nombre, email, ciudad, segmento, fecha_inicio, fecha_fin, es_actual, lote_origen
        FROM {S('clientes')}
        WHERE cliente_id IN (SELECT cliente_id FROM {S('clientes')} GROUP BY cliente_id HAVING count(*) > 1)
        ORDER BY cliente_id, fecha_inicio
    """))

# COMMAND ----------

# MAGIC %md ### Productos actualizados (SCD1) y registros repetidos que no generaron cambios

# COMMAND ----------

if LOTE == "carga_02":
    v = primera["productos"].version_antes
    display(spark.sql(f"""
        SELECT d.producto_id, d.nombre,
               a.precio_lista AS precio_antes, d.precio_lista AS precio_despues,
               CASE WHEN a.producto_id IS NULL THEN 'alta'
                    WHEN a.hash_atributos <> d.hash_atributos THEN 'actualizado'
                    ELSE 'sin cambios (repetido)' END AS resultado
        FROM {S('productos')} d
        LEFT JOIN {S('productos')} VERSION AS OF {v} a ON a.producto_id = d.producto_id
        WHERE d.producto_id IN (SELECT upper(trim(producto_id)) FROM {n.bronze('productos_raw')} WHERE _lote = 'carga_02')
        ORDER BY resultado, d.producto_id
    """))

# COMMAND ----------

# MAGIC %md ### Historial de versiones Delta de silver.pedidos

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {S('pedidos')}")
        .select("version", "timestamp", "operation", "operationMetrics"))
