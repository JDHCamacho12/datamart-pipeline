-- DDL del REPOSITORIO ANALÍTICO (base 'datamart').

CREATE SCHEMA IF NOT EXISTS data_jose_david;
SET search_path TO data_jose_david;

-- Dimensión de producto: un registro por código de producto.
CREATE TABLE IF NOT EXISTS dim_producto (
    product_code                    TEXT PRIMARY KEY,
    descripcion_canonica            TEXT,
    categoria                       TEXT NOT NULL DEFAULT 'Otros',
    tiene_descripcion_inconsistente BOOLEAN NOT NULL DEFAULT FALSE
);

-- Hechos: una fila por línea de factura. Ventas y devoluciones
-- conviven aquí, separadas por 'tipo' y por el signo de 'cantidad'.
-- El neto = SUM(revenue_bruto) sobre ambos tipos.
CREATE TABLE IF NOT EXISTS fct_transaccion (
    id                   BIGSERIAL PRIMARY KEY,
    invoice              TEXT,
    product_code         TEXT REFERENCES dim_producto(product_code),
    customer_id          TEXT,
    cliente_identificado BOOLEAN NOT NULL,
    pais                 TEXT,
    fecha_utc            TIMESTAMPTZ,
    fecha_negocio        DATE,
    tipo                 TEXT NOT NULL CHECK (tipo IN ('venta','devolucion')),
    cantidad             INTEGER NOT NULL,
    precio_unitario      NUMERIC(12,2) NOT NULL,
    revenue_bruto        NUMERIC(14,2) NOT NULL,
    fuente               TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_fct_fecha_negocio ON fct_transaccion(fecha_negocio);
CREATE INDEX IF NOT EXISTS idx_fct_product       ON fct_transaccion(product_code);

-- Log de rechazos: requisito de la prubba
CREATE TABLE IF NOT EXISTS log_rechazos (
    id          BIGSERIAL PRIMARY KEY,
    fuente      TEXT NOT NULL,
    fila_origen JSONB,
    motivo      TEXT NOT NULL,
    cargado_en  TIMESTAMPTZ NOT NULL DEFAULT now()
);