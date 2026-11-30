-- =============================================================================
-- Consultas de análisis sobre la capa gold (ejecutables en el SQL Editor)
-- Si usas otro catálogo, cambia la primera línea.
-- =============================================================================
USE CATALOG dp750_ventas;

-- KPIs generales
SELECT * FROM gold.vw_kpis_generales;

-- Evolución mensual de ventas netas (todos los canales)
SELECT anio_mes, sum(num_pedidos) AS pedidos, sum(importe_neto) AS importe_neto,
       round(sum(importe_neto) / sum(num_pedidos), 2) AS ticket_medio
FROM gold.dm_ventas_mensuales
GROUP BY anio_mes
ORDER BY anio_mes;

-- Peso de cada canal en las ventas
SELECT canal, sum(importe_neto) AS importe_neto,
       round(100 * sum(importe_neto) / sum(sum(importe_neto)) OVER (), 2) AS cuota_pct
FROM gold.dm_ventas_mensuales
GROUP BY canal
ORDER BY importe_neto DESC;

-- Top 10 clientes por importe
SELECT cliente_id, nombre, ciudad, segmento, num_pedidos, importe_neto_total, nivel_valor
FROM gold.dm_clientes
ORDER BY importe_neto_total DESC
LIMIT 10;

-- Ventas por segmento de cliente
SELECT segmento, count(*) AS clientes, sum(num_pedidos) AS pedidos, sum(importe_neto_total) AS importe_neto
FROM gold.dm_clientes
GROUP BY segmento
ORDER BY importe_neto DESC;

-- Producto líder de cada categoría
SELECT categoria, nombre, unidades_vendidas, importe_neto, cuota_categoria_pct
FROM gold.dm_productos
WHERE ranking_en_categoria = 1
ORDER BY importe_neto DESC;
