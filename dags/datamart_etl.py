"""
Pipeline ETL DataMart S.A.S.
Extrae 2 CSV -> transforma -> valida -> carga al DW analítico local.
Carga idempotente: delete-insert por fecha_negocio.
DW: contenedor postgres-dwh (localhost:5433 desde el host).
"""
import json
import os
from datetime import datetime, timedelta

import pandas as pd
from psycopg2.extras import execute_values

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from etl.transformaciones import (
    deduplicar,
    leer_fuente,
    normalizar,
    separar_rechazos,
    separar_y_calcular,
)

DWH_CONN_ID = "dwh_postgres"
STAGING = "/opt/airflow/data/staging"

default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}


def _schema():
    return Variable.get("dwh_schema", default_var="data_jose_david")


# ---------------------------------------------------------------------------
# Tarea 0: crear tablas si no existen (DDL idempotente, autoprovisiona el DW)
# ---------------------------------------------------------------------------

def create_tables(**_):
    """
    Crea el schema y las tablas si no existen (DDL idempotente).
    El init-script de Docker ya los crea en el primer arranque;
    esta tarea sirve de fallback y garantía en re-ejecuciones.
    """
    schema = _schema()
    hook = PostgresHook(postgres_conn_id=DWH_CONN_ID)
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema};")
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {schema}.dim_producto (
                    product_code                    TEXT PRIMARY KEY,
                    descripcion_canonica            TEXT,
                    categoria                       TEXT NOT NULL DEFAULT 'Otros',
                    tiene_descripcion_inconsistente BOOLEAN NOT NULL DEFAULT FALSE
                );
            """)
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {schema}.fct_transaccion (
                    id                   BIGSERIAL PRIMARY KEY,
                    invoice              TEXT,
                    product_code         TEXT REFERENCES {schema}.dim_producto(product_code),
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
            """)
            cur.execute(f"""
                CREATE INDEX IF NOT EXISTS idx_fct_fecha_negocio
                    ON {schema}.fct_transaccion(fecha_negocio);
            """)
            cur.execute(f"""
                CREATE INDEX IF NOT EXISTS idx_fct_product
                    ON {schema}.fct_transaccion(product_code);
            """)
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {schema}.log_rechazos (
                    id          BIGSERIAL PRIMARY KEY,
                    fuente      TEXT NOT NULL,
                    fila_origen JSONB,
                    motivo      TEXT NOT NULL,
                    cargado_en  TIMESTAMPTZ NOT NULL DEFAULT now()
                );
            """)
        conn.commit()
    finally:
        conn.close()
    print(f"[create_tables] Tablas verificadas/creadas en schema '{schema}'")


# ---------------------------------------------------------------------------
# Tarea 1: verificar variables y conexión
# ---------------------------------------------------------------------------

def check_setup(**_):
    data_dir = Variable.get("data_dir")
    seeds_dir = Variable.get("seeds_dir")
    dedup_priority = Variable.get("dedup_priority")
    print(f"Variables OK -> data_dir={data_dir} seeds_dir={seeds_dir} dedup_priority={dedup_priority}")

    hook = PostgresHook(postgres_conn_id=DWH_CONN_ID)
    schema = _schema()
    one = hook.get_first(f"SET search_path TO {schema}; SELECT 1")
    print(f"Connection '{DWH_CONN_ID}' OK -> SELECT 1 = {one[0]} (schema={schema})")


# ---------------------------------------------------------------------------
# Tareas 2a/2b: extracción (corren en paralelo)
# ---------------------------------------------------------------------------

def extract_daily(**_):
    data_dir = Variable.get("data_dir")
    df = leer_fuente(f"{data_dir}/data.csv", "daily")
    df = normalizar(df)
    os.makedirs(STAGING, exist_ok=True)
    df.to_pickle(f"{STAGING}/daily.pkl")
    print(f"[extract_daily] {len(df):,} filas leídas y normalizadas")


def extract_history(**_):
    data_dir = Variable.get("data_dir")
    df = leer_fuente(f"{data_dir}/online_retail_II.csv", "history")
    df = normalizar(df)
    os.makedirs(STAGING, exist_ok=True)
    df.to_pickle(f"{STAGING}/history.pkl")
    print(f"[extract_history] {len(df):,} filas leídas y normalizadas")


# ---------------------------------------------------------------------------
# Tarea 3: transformación
# ---------------------------------------------------------------------------

def transform(**_):
    dedup_priority = Variable.get("dedup_priority", default_var="daily")

    daily = pd.read_pickle(f"{STAGING}/daily.pkl")
    history = pd.read_pickle(f"{STAGING}/history.pkl")
    print(f"[transform] daily={len(daily):,} history={len(history):,}")

    combined = pd.concat([daily, history], ignore_index=True)
    combined = separar_y_calcular(combined)
    combined = deduplicar(combined, prioridad=dedup_priority)

    validos, rechazados = separar_rechazos(combined)

    validos.to_pickle(f"{STAGING}/validos.pkl")
    rechazados.to_pickle(f"{STAGING}/rechazados.pkl")
    print(f"[transform] validos={len(validos):,} rechazados={len(rechazados):,}")


# ---------------------------------------------------------------------------
# Tarea 4: validación
# ---------------------------------------------------------------------------

def validate(**_):
    df = pd.read_pickle(f"{STAGING}/validos.pkl")

    assert df["StockCode"].notna().all(), "StockCode con nulos"
    assert df["InvoiceDate"].notna().all(), "InvoiceDate con nulos"
    assert df["tipo"].isin(["venta", "devolucion"]).all(), "tipo inválido"
    assert df["revenue_bruto"].notna().all(), "revenue_bruto con nulos"

    ventas_precio_invalido = (df["tipo"] == "venta") & (df["UnitPrice"] <= 0)
    assert not ventas_precio_invalido.any(), (
        f"Ventas con precio <= 0 llegaron a validate: {ventas_precio_invalido.sum()}"
    )

    sin_fecha_negocio = df["fecha_negocio"].isna()
    assert not sin_fecha_negocio.any(), (
        f"Filas sin fecha_negocio: {sin_fecha_negocio.sum()}"
    )

    n_productos = df["StockCode"].nunique()
    print(f"[validate] OK -> {len(df):,} filas válidas, {n_productos:,} productos distintos")


# ---------------------------------------------------------------------------
# Tarea 5: carga idempotente al DW
# ---------------------------------------------------------------------------

def _safe_str(v):
    """Convierte CustomerID (float con NaN) a string limpio o None."""
    if pd.isna(v):
        return None
    try:
        return str(int(float(v)))
    except (ValueError, TypeError):
        return str(v)


def _row_to_json(row: pd.Series) -> str:
    """Serializa una fila a JSON manejando tipos no serializables."""
    d = {}
    for k, v in row.items():
        if pd.isna(v) if not isinstance(v, (list, dict)) else False:
            d[k] = None
        elif hasattr(v, "isoformat"):
            d[k] = v.isoformat()
        else:
            d[k] = v
    return json.dumps(d, default=str)


def load(**_):
    schema = _schema()
    seeds_dir = Variable.get("seeds_dir")

    validos = pd.read_pickle(f"{STAGING}/validos.pkl")
    rechazados = pd.read_pickle(f"{STAGING}/rechazados.pkl")
    categoria_map = pd.read_csv(f"{seeds_dir}/categoria_map.csv", dtype=str)

    # --- Preparar dim_producto ---
    productos = (
        validos.groupby("StockCode", sort=False)
        .agg(
            descripcion_canonica=("Description", lambda x: x.mode().iloc[0] if len(x) > 0 else ""),
            tiene_descripcion_inconsistente=("Description", lambda x: x.nunique() > 1),
        )
        .reset_index()
        .rename(columns={"StockCode": "product_code"})
    )
    productos = productos.merge(categoria_map, on="product_code", how="left")
    productos["categoria"] = productos["categoria"].fillna("Otros")

    # --- Preparar fct_transaccion ---
    fct = validos[[
        "InvoiceNo", "StockCode", "CustomerID", "cliente_identificado",
        "Country", "InvoiceDate", "fecha_negocio", "tipo",
        "Quantity", "UnitPrice", "revenue_bruto", "fuente",
    ]].copy()
    fct["CustomerID"] = fct["CustomerID"].apply(_safe_str)

    fechas_batch = fct["fecha_negocio"].dropna().unique().tolist()

    hook = PostgresHook(postgres_conn_id=DWH_CONN_ID)
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            # Usar nombres calificados (schema.tabla) en todos los SQL para no depender
            # de SET search_path, que PgBouncer en transaction-mode puede reiniciar.

            # 1. Borrar hechos de las fechas que vamos a (re)insertar (idempotencia)
            cur.execute(
                f"DELETE FROM {schema}.fct_transaccion WHERE fecha_negocio = ANY(%s);",
                (fechas_batch,),
            )
            print(f"[load] DELETE fct_transaccion para {len(fechas_batch)} fechas")

            # 2. Upsert dim_producto (sin borrar: podría tener categorías manuales)
            dim_rows = [
                (
                    row["product_code"],
                    row["descripcion_canonica"],
                    row["categoria"],
                    bool(row["tiene_descripcion_inconsistente"]),
                )
                for _, row in productos.iterrows()
            ]
            execute_values(
                cur,
                f"""
                INSERT INTO {schema}.dim_producto
                    (product_code, descripcion_canonica, categoria, tiene_descripcion_inconsistente)
                VALUES %s
                ON CONFLICT (product_code) DO UPDATE SET
                    descripcion_canonica            = EXCLUDED.descripcion_canonica,
                    categoria                       = EXCLUDED.categoria,
                    tiene_descripcion_inconsistente = EXCLUDED.tiene_descripcion_inconsistente;
                """,
                dim_rows,
                page_size=500,
            )
            print(f"[load] UPSERT dim_producto: {len(dim_rows):,} productos")

            # 3. Insert fct_transaccion en lotes (vectorizado para ~1M filas)
            fct_rows = list(zip(
                [str(x) if pd.notna(x) else None for x in fct["InvoiceNo"]],
                fct["StockCode"].astype(str).tolist(),
                fct["CustomerID"].tolist(),
                fct["cliente_identificado"].astype(bool).tolist(),
                [str(x) if pd.notna(x) else None for x in fct["Country"]],
                [x.to_pydatetime() if pd.notna(x) else None for x in fct["InvoiceDate"]],
                fct["fecha_negocio"].tolist(),
                fct["tipo"].tolist(),
                fct["Quantity"].astype(int).tolist(),
                fct["UnitPrice"].astype(float).tolist(),
                fct["revenue_bruto"].astype(float).tolist(),
                fct["fuente"].tolist(),
            ))
            execute_values(
                cur,
                f"""
                INSERT INTO {schema}.fct_transaccion
                    (invoice, product_code, customer_id, cliente_identificado, pais,
                     fecha_utc, fecha_negocio, tipo, cantidad, precio_unitario,
                     revenue_bruto, fuente)
                VALUES %s;
                """,
                fct_rows,
                page_size=1000,
            )
            print(f"[load] INSERT fct_transaccion: {len(fct_rows):,} filas")

            # 4. Log de rechazos: truncate + insert (siempre refleja el último run)
            cur.execute(f"TRUNCATE TABLE {schema}.log_rechazos;")
            if len(rechazados) > 0:
                log_rows = [
                    (
                        str(row["fuente"]),
                        _row_to_json(row),
                        str(row["motivo"]),
                    )
                    for _, row in rechazados.iterrows()
                ]
                execute_values(
                    cur,
                    f"INSERT INTO {schema}.log_rechazos (fuente, fila_origen, motivo) VALUES %s;",
                    log_rows,
                    page_size=500,
                )
                print(f"[load] INSERT log_rechazos: {len(log_rows):,} rechazos")

        conn.commit()
        print("[load] COMMIT OK — pipeline completo")
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------

with DAG(
    dag_id="datamart_etl",
    description="Pipeline ETL DataMart: extract -> transform -> validate -> load",
    default_args=default_args,
    start_date=datetime(2023, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["datamart", "etl"],
) as dag:

    t_create = PythonOperator(task_id="create_tables", python_callable=create_tables)
    t_check  = PythonOperator(task_id="check_setup",   python_callable=check_setup)
    t_daily  = PythonOperator(task_id="extract_daily",   python_callable=extract_daily)
    t_hist   = PythonOperator(task_id="extract_history", python_callable=extract_history)
    t_xform  = PythonOperator(task_id="transform",       python_callable=transform)
    t_valid  = PythonOperator(task_id="validate",        python_callable=validate)
    t_load   = PythonOperator(task_id="load",            python_callable=load)

    t_create >> t_check >> [t_daily, t_hist] >> t_xform >> t_valid >> t_load
