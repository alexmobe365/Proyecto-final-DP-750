-- =============================================================================
-- Calidad, carga incremental e historial Delta (evidencias para la memoria)
-- =============================================================================
USE CATALOG dp750_ventas;

-- Métricas de cada ejecución: leidos = duplicados + rechazados + validos
SELECT lote, tabla, leidos, duplicados, rechazados, validos, insertados, actualizados,
       version_antes, version_despues, fecha_proceso
FROM calidad.metricas_calidad
ORDER BY fecha_proceso;

-- Rechazos por lote, tabla y regla
SELECT lote, tabla, regla, count(*) AS registros
FROM calidad.rechazos LATERAL VIEW explode(reglas_incumplidas) r AS regla
GROUP BY lote, tabla, regla
ORDER BY lote, tabla, regla;

-- Detalle de rechazos con el registro original
SELECT lote, tabla, clave, reglas_incumplidas, registro
FROM calidad.rechazos
ORDER BY lote, tabla, clave;

-- SCD2: clientes con más de una versión
SELECT cliente_sk, cliente_id, ciudad, segmento, email, fecha_inicio, fecha_fin, es_actual, lote_origen
FROM silver.clientes
WHERE cliente_id IN (SELECT cliente_id FROM silver.clientes GROUP BY cliente_id HAVING count(*) > 1)
ORDER BY cliente_id, fecha_inicio;

-- Historial de versiones Delta (cada MERGE es una versión)
DESCRIBE HISTORY silver.pedidos;

-- Time travel: pedidos por estado en la versión anterior a la segunda carga vs ahora
-- (sustituye <v> por la columna version_antes de metricas_calidad para lote 'carga_02' y tabla 'pedidos')
-- SELECT estado, count(*) FROM silver.pedidos VERSION AS OF <v> GROUP BY estado;
SELECT estado, count(*) AS pedidos FROM silver.pedidos GROUP BY estado;

-- Restricciones CHECK y propiedades de una tabla
SHOW TBLPROPERTIES silver.lineas_pedido;

-- Metadatos: comentarios de tablas y columnas
DESCRIBE TABLE EXTENDED silver.clientes;
