# DataMart S.A.S. — Pipeline ETL

Pipeline ETL de extremo a extremo: dos fuentes CSV → transformación → validación → carga a un repositorio analítico PostgreSQL, orquestado con Apache Airflow en Docker.

## Requisitos previos

- Docker y Docker Compose instalados
- Credenciales del DW remoto (ver sección siguiente)
- Python 3.8+ (solo para ejecutar los scripts de exploración opcionales)

## Puesta en marcha (<10 minutos)

### 1. Clonar y configurar el entorno

```bash
git clone <url-del-repo>
cd datamart-pipeline
cp .env.example .env
```

Editar `.env` con los valores reales del DW remoto:
```
POSTGRES_DWH_HOST=<host>
POSTGRES_DWH_PORT=6432
POSTGRES_DWH_USER=<usuario>
POSTGRES_DWH_PASSWORD=<contraseña>
POSTGRES_DWH_DB=datamart_dw
AIRFLOW_CONN_DWH_POSTGRES=postgresql://<usuario>:<contraseña>@<host>:6432/datamart_dw
```

### 2. Levantar el entorno Docker

```bash
docker compose up -d
```

Esto levanta 4 servicios:
- `postgres-airflow`: metadatos internos de Airflow (local)
- `airflow-init`: migra la BD y crea el usuario admin
- `airflow-webserver`: UI en http://localhost:8080
- `airflow-scheduler`: detecta y ejecuta los DAGs

Esperar ~30 segundos a que `airflow-init` termine. Verificar con:
```bash
docker compose ps
```

### 3. Ejecutar el pipeline

**Opción A – Desde la UI de Airflow:**
1. Abrir http://localhost:8080 (admin / admin)
2. Activar el DAG `datamart_etl` si está pausado
3. Hacer click en "Trigger DAG"

**Opción B – Desde la línea de comandos:**
```bash
docker compose exec airflow-webserver airflow dags trigger datamart_etl
```

El pipeline completa en ~5–8 minutos (la tarea `load` inserta ~1M filas vía red).

### 4. Verificar resultados

```bash
# Ver estado de las tareas
docker compose exec airflow-webserver airflow dags list-runs -d datamart_etl

# Conectarse al DW y consultar
psql postgresql://<usuario>:<clave>@<host>:6432/datamart_dw -c \
  "SET search_path TO data_jose_david; SELECT COUNT(*) FROM fct_transaccion;"
```

## Estructura del proyecto

```
datamart-pipeline/
├── dags/
│   ├── datamart_etl.py          # DAG principal (7 tareas)
│   └── etl/
│       └── transformaciones.py  # Lógica pura de transformación
├── data/
│   ├── data.csv                 # Fuente "daily"
│   └── online_retail_II.csv     # Fuente "history"
├── seeds/
│   └── categoria_map.csv        # Mapeo estático product_code → categoría
├── init-dwh/
│   └── 01-ddl.sql               # DDL del DW (referencia; el DAG lo ejecuta)
├── consultas/
│   └── queries.sql              # 7 consultas SQL de negocio
├── scripts/
│   └── probar_transformacion.py # Test local del módulo de transformación
├── DECISIONES.md                # Registro de decisiones técnicas
├── docker-compose.yml
├── Dockerfile
├── .env.example                 # Plantilla de variables de entorno
└── .gitignore
```

## Flujo del pipeline

```
create_tables → check_setup → extract_daily ─┐
                                              ├─→ transform → validate → load
                              extract_history ─┘
```

| Tarea | Descripción |
|---|---|
| `create_tables` | Crea schema y tablas en el DW (idempotente) |
| `check_setup` | Verifica Variables y conexión al DW |
| `extract_daily` | Lee `data.csv` (fuente daily) y normaliza |
| `extract_history` | Lee `online_retail_II.csv` (fuente history) y normaliza |
| `transform` | Unifica, deduplica, clasifica ventas/devoluciones, separa rechazos |
| `validate` | Aserciones de calidad sobre los datos transformados |
| `load` | Carga idempotente al DW (delete-insert por `fecha_negocio`) |

## Modelo del DW (schema `data_jose_david`)

- **`dim_producto`**: catálogo de productos con categoría y flag de descripción inconsistente
- **`fct_transaccion`**: hechos de ventas y devoluciones (grano = línea de factura)
- **`log_rechazos`**: registro de filas descartadas con motivo

## Decisiones técnicas clave

Ver [DECISIONES.md](DECISIONES.md) para el detalle completo.

- **Sin dbt**: transformaciones en Python/pandas dentro del DAG
- **PgBouncer**: nombres de tabla calificados con schema (`data_jose_david.tabla`) en todos los SQL
- **Idempotencia**: delete-insert por `fecha_negocio`; upsert en `dim_produto`
- **Fuentes solapadas**: deduplicación por coincidencia exacta, prioridad a `daily`
- **25% sin CustomerID**: se incluyen con `cliente_identificado = false`

## Consultas SQL de negocio

Ver [consultas/queries.sql](consultas/queries.sql):

1. Revenue bruto mensual (ventas y devoluciones)
2. Top 10 productos por revenue de ventas
3. Revenue neto por país
4. Tasa de devolución por producto
5. Top 10 clientes por gasto total
6. Revenue y volumen por categoría
7. Distribución de ventas por día de la semana
