-- =============================================================================
-- Consultas de negocio DataMart S.A.S.
-- Schema: data_jose_david
-- Todas las consultas usan SET search_path al inicio (PgBouncer no permite
-- search_path en la URL de conexión).
-- =============================================================================

SET search_path TO data_jose_david;

-- -----------------------------------------------------------------------------
-- Q1. Revenue bruto mensual (ventas y devoluciones por separado)
--     ¿Cómo evoluciona el negocio mes a mes?
-- -----------------------------------------------------------------------------
SELECT
    DATE_TRUNC('month', fecha_negocio)::DATE AS mes,
    tipo,
    COUNT(*)                                  AS num_transacciones,
    SUM(cantidad)                             AS unidades,
    ROUND(SUM(revenue_bruto)::NUMERIC, 2)     AS revenue_bruto
FROM fct_transaccion
GROUP BY 1, 2
ORDER BY 1, 2;


-- -----------------------------------------------------------------------------
-- Q2. Top 10 productos por revenue de ventas
--     ¿Qué productos generan más ingresos?
-- -----------------------------------------------------------------------------
SELECT
    f.product_code,
    p.descripcion_canonica,
    p.categoria,
    COUNT(*)                               AS num_ventas,
    SUM(f.cantidad)                        AS unidades_vendidas,
    ROUND(SUM(f.revenue_bruto)::NUMERIC, 2) AS revenue_ventas
FROM fct_transaccion f
JOIN dim_producto p USING (product_code)
WHERE f.tipo = 'venta'
GROUP BY 1, 2, 3
ORDER BY revenue_ventas DESC
LIMIT 10;


-- -----------------------------------------------------------------------------
-- Q3. Revenue neto por país (ventas menos devoluciones)
--     ¿Qué mercados aportan más al resultado final?
-- -----------------------------------------------------------------------------
SELECT
    pais,
    ROUND(SUM(revenue_bruto)::NUMERIC, 2)                         AS revenue_neto,
    ROUND(SUM(CASE WHEN tipo = 'venta'      THEN revenue_bruto ELSE 0 END)::NUMERIC, 2) AS revenue_ventas,
    ROUND(SUM(CASE WHEN tipo = 'devolucion' THEN revenue_bruto ELSE 0 END)::NUMERIC, 2) AS revenue_devoluciones,
    COUNT(DISTINCT invoice)                                        AS num_facturas
FROM fct_transaccion
GROUP BY pais
ORDER BY revenue_neto DESC
LIMIT 20;


-- -----------------------------------------------------------------------------
-- Q4. Tasa de devolución por producto (top 10 más devueltos en unidades)
--     ¿Qué productos tienen mayor volumen de devoluciones?
-- -----------------------------------------------------------------------------
SELECT
    f.product_code,
    p.descripcion_canonica,
    p.categoria,
    SUM(CASE WHEN f.tipo = 'venta'      THEN  f.cantidad ELSE 0 END) AS unidades_vendidas,
    SUM(CASE WHEN f.tipo = 'devolucion' THEN -f.cantidad ELSE 0 END) AS unidades_devueltas,
    ROUND(
        100.0
        * SUM(CASE WHEN f.tipo = 'devolucion' THEN -f.cantidad ELSE 0 END)
        / NULLIF(SUM(CASE WHEN f.tipo = 'venta' THEN f.cantidad ELSE 0 END), 0),
        2
    ) AS tasa_devolucion_pct
FROM fct_transaccion f
JOIN dim_producto p USING (product_code)
GROUP BY 1, 2, 3
HAVING SUM(CASE WHEN f.tipo = 'devolucion' THEN -f.cantidad ELSE 0 END) > 0
ORDER BY unidades_devueltas DESC
LIMIT 10;


-- -----------------------------------------------------------------------------
-- Q5. Top 10 clientes por gasto total (clientes identificados)
--     ¿Quiénes son los clientes más valiosos?
-- -----------------------------------------------------------------------------
SELECT
    customer_id,
    COUNT(DISTINCT invoice)                        AS num_facturas,
    COUNT(*)                                       AS num_lineas,
    ROUND(SUM(revenue_bruto)::NUMERIC, 2)          AS gasto_neto,
    ROUND(AVG(revenue_bruto)::NUMERIC, 2)          AS ticket_medio_linea
FROM fct_transaccion
WHERE cliente_identificado = TRUE
  AND tipo = 'venta'
GROUP BY customer_id
ORDER BY gasto_neto DESC
LIMIT 10;


-- -----------------------------------------------------------------------------
-- Q6. Revenue y volumen por categoría de producto
--     ¿Qué categorías impulsan el negocio?
-- -----------------------------------------------------------------------------
SELECT
    p.categoria,
    COUNT(DISTINCT f.product_code)                  AS num_productos,
    COUNT(*)                                        AS num_lineas_venta,
    SUM(f.cantidad)                                 AS unidades_vendidas,
    ROUND(SUM(f.revenue_bruto)::NUMERIC, 2)         AS revenue_ventas,
    ROUND(AVG(f.revenue_bruto)::NUMERIC, 2)         AS revenue_medio_linea
FROM fct_transaccion f
JOIN dim_producto p USING (product_code)
WHERE f.tipo = 'venta'
GROUP BY p.categoria
ORDER BY revenue_ventas DESC;


-- -----------------------------------------------------------------------------
-- Q7. Distribución de ventas por día de la semana
--     ¿Qué día se genera más actividad comercial?
-- -----------------------------------------------------------------------------
SELECT
    TO_CHAR(fecha_negocio, 'Day')                   AS dia_semana,
    EXTRACT(DOW FROM fecha_negocio)::INT            AS num_dia,   -- 0=domingo
    COUNT(*)                                        AS num_transacciones,
    COUNT(DISTINCT invoice)                         AS num_facturas,
    ROUND(SUM(revenue_bruto)::NUMERIC, 2)           AS revenue_bruto
FROM fct_transaccion
WHERE tipo = 'venta'
GROUP BY 1, 2
ORDER BY num_dia;
