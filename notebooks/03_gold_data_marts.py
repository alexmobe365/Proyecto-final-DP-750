# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold: data marts para informes (Bloque D · modelado)
# MAGIC
# MAGIC Tres data marts, cada uno pensado para un tipo de usuario distinto:
# MAGIC
# MAGIC | Data mart | Grano (una fila por…) | Uso |
# MAGIC |---|---|---|
# MAGIC | `dm_ventas_mensuales` | mes y canal | Evolución de ventas por canal (dirección comercial) |
# MAGIC | `dm_clientes` | cliente (versión actual del SCD2) | Valor y recencia de cada cliente (marketing) |
# MAGIC | `dm_productos` | producto | Ranking y cuota dentro de su categoría (compras) |
# MAGIC
# MAGIC Más una vista `vw_kpis_generales` con los indicadores globales.
# MAGIC
# MAGIC **Estrategia de carga:** gold se **recalcula completo** desde silver (`CREATE OR REPLACE TABLE`).
# MAGIC Lo incremental se resuelve en silver; con este volumen recalcular los agregados cuesta segundos y garantiza
# MAGIC que gold siempre cuadra con silver. Delta guarda igualmente el historial de versiones de cada data mart.
# MAGIC
# MAGIC Los pedidos **cancelados** no cuentan como venta.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "src")))
from ventas.config import Nombres, cargar_config

cfg = cargar_config()
dbutils.widgets.text("catalogo", cfg["catalogo"], "Catálogo")
n = Nombres(cfg, dbutils.widgets.get("catalogo"))
PEDIDOS, LINEAS, CLIENTES, PRODUCTOS = (n.silver("pedidos"), n.silver("lineas_pedido"),
                                         n.silver("clientes"), n.silver("productos"))

# COMMAND ----------

# MAGIC %md ## 1. dm_ventas_mensuales

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {n.gold('dm_ventas_mensuales')}
COMMENT 'Ventas netas por mes y canal (excluye pedidos cancelados)'
AS
SELECT
    trunc(p.fecha_pedido, 'MM')                         AS mes,
    date_format(p.fecha_pedido, 'yyyy-MM')              AS anio_mes,
    p.canal,
    count(DISTINCT p.pedido_id)                         AS num_pedidos,
    count(DISTINCT p.cliente_id)                        AS num_clientes,
    sum(l.cantidad)                                     AS unidades,
    sum(l.importe_bruto)                                AS importe_bruto,
    sum(l.importe_descuento)                            AS importe_descuento,
    sum(l.importe_neto)                                 AS importe_neto,
    round(sum(l.importe_neto) / count(DISTINCT p.pedido_id), 2) AS ticket_medio
FROM {PEDIDOS} p
JOIN {LINEAS} l ON l.pedido_id = p.pedido_id
WHERE p.estado <> 'cancelado'
GROUP BY ALL
""")
display(spark.sql(f"SELECT * FROM {n.gold('dm_ventas_mensuales')} ORDER BY mes, canal"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. dm_clientes
# MAGIC Usa la versión **actual** de cada cliente (`es_actual = true`) del SCD2. Incluye también los clientes sin compras.
# MAGIC `nivel_valor` reparte a los clientes con compras en tres tramos iguales (Alto / Medio / Bajo) según su importe.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {n.gold('dm_clientes')}
COMMENT 'Resumen de compras por cliente (versión actual del cliente)'
AS
WITH ventas AS (
    SELECT p.cliente_id,
           count(DISTINCT p.pedido_id) AS num_pedidos,
           sum(l.importe_neto)         AS importe_neto,
           min(p.fecha_pedido)         AS primera_compra,
           max(p.fecha_pedido)         AS ultima_compra
    FROM {PEDIDOS} p JOIN {LINEAS} l ON l.pedido_id = p.pedido_id
    WHERE p.estado <> 'cancelado'
    GROUP BY p.cliente_id
),
referencia AS (SELECT max(fecha_pedido) AS fecha_ref FROM {PEDIDOS}),
base AS (
    SELECT c.cliente_id, c.nombre, c.ciudad, c.segmento, c.fecha_alta,
           coalesce(v.num_pedidos, 0)                    AS num_pedidos,
           coalesce(v.importe_neto, 0)                   AS importe_neto_total,
           round(v.importe_neto / v.num_pedidos, 2)      AS ticket_medio,
           v.primera_compra, v.ultima_compra,
           datediff(r.fecha_ref, v.ultima_compra)        AS dias_desde_ultima_compra
    FROM {CLIENTES} c
    LEFT JOIN ventas v ON v.cliente_id = c.cliente_id
    CROSS JOIN referencia r
    WHERE c.es_actual
)
SELECT *,
       CASE WHEN num_pedidos = 0 THEN 'Sin compras'
            ELSE element_at(array('Alto', 'Medio', 'Bajo'),
                            CAST(ntile(3) OVER (PARTITION BY num_pedidos = 0 ORDER BY importe_neto_total DESC) AS INT))
       END AS nivel_valor
FROM base
""")
display(spark.sql(f"SELECT * FROM {n.gold('dm_clientes')} ORDER BY importe_neto_total DESC"))

# COMMAND ----------

# MAGIC %md ## 3. dm_productos

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {n.gold('dm_productos')}
COMMENT 'Ventas por producto con ranking y cuota dentro de su categoría'
AS
WITH ventas AS (
    SELECT l.producto_id,
           sum(l.cantidad)             AS unidades,
           count(DISTINCT l.pedido_id) AS num_pedidos,
           sum(l.importe_neto)         AS importe_neto
    FROM {LINEAS} l JOIN {PEDIDOS} p ON p.pedido_id = l.pedido_id
    WHERE p.estado <> 'cancelado'
    GROUP BY l.producto_id
)
SELECT pr.producto_id, pr.nombre, pr.categoria, pr.precio_lista, pr.activo,
       coalesce(v.unidades, 0)     AS unidades_vendidas,
       coalesce(v.num_pedidos, 0)  AS num_pedidos,
       coalesce(v.importe_neto, 0) AS importe_neto,
       dense_rank() OVER (PARTITION BY pr.categoria ORDER BY coalesce(v.importe_neto, 0) DESC) AS ranking_en_categoria,
       round(100 * coalesce(v.importe_neto, 0)
             / nullif(sum(coalesce(v.importe_neto, 0)) OVER (PARTITION BY pr.categoria), 0), 2) AS cuota_categoria_pct
FROM {PRODUCTOS} pr
LEFT JOIN ventas v ON v.producto_id = pr.producto_id
""")
display(spark.sql(f"SELECT * FROM {n.gold('dm_productos')} ORDER BY categoria, ranking_en_categoria"))

# COMMAND ----------

# MAGIC %md ## 4. Vista de KPIs generales

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {n.gold('vw_kpis_generales')}
COMMENT 'Indicadores globales de ventas calculados a partir de los data marts'
AS
SELECT
    sum(num_pedidos)                                AS total_pedidos,
    sum(unidades)                                   AS total_unidades,
    sum(importe_neto)                               AS importe_neto_total,
    round(sum(importe_neto) / sum(num_pedidos), 2)  AS ticket_medio,
    (SELECT count(*) FROM {n.gold('dm_clientes')} WHERE num_pedidos > 0) AS clientes_con_compras,
    (SELECT count(*) FROM {n.gold('dm_productos')} WHERE unidades_vendidas > 0) AS productos_vendidos
FROM {n.gold('dm_ventas_mensuales')}
""")
display(spark.sql(f"SELECT * FROM {n.gold('vw_kpis_generales')}"))

# COMMAND ----------

display(spark.sql(f"SHOW TABLES IN {n.catalogo}.{cfg['esquemas']['gold']}"))
