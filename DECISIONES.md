## Exploración de fuentes

### Problemas de calidad encontrados
- Nombres de columna distintos entre fuentes (Invoice/InvoiceNo, Price/UnitPrice, Customer ID/CustomerID) -> renombro a esquema canónico.
- Formatos de fecha distintos: daily = M/D/Y, history = D/M/Y -> parseo cada fuente con su formato, luego estandarizo a UTC.
- Precio en history con coma decimal ("2,55") -> reemplazo coma por punto y convierto a numérico.
- 1.454 descripciones nulas por fuente -> mantengo la fila (la venta es válida); marco descripción inconsistente.
- 135.080 transacciones sin CustomerID (~25%) -> las incluyo con cliente_identificado=false; excluirlas sesgaría las ventas.
- 5.268 duplicados exactos por fuente -> elimino duplicados exactos.
- Las dos fuentes se solapan casi por completo -> dedup entre fuentes con clave compuesta; prioridad a 'daily'.

## Deduplicación entre fuentes
- Verifiqué que ambas fuentes cubren el mismo periodo (2010-12-01 a 2011-12-09).
- NO son copias idénticas: deduplicar por fila completa solo elimina ~14k de ~1.08M,
  lo que indica diferencias de detalle (precisión decimal, etc.) entre fuentes.
- Decisión: deduplico por coincidencia EXACTA de la fila completa de negocio.
  Prefiero conservar filas dudosas a borrar transacciones potencialmente legítimas.
- Para duplicados exactos entre fuentes, prioridad a 'daily' (Variable dedup_priority).

## Arquitectura del pipeline

### Orquestación (Airflow)
- DAG `datamart_etl` con 7 tareas: create_tables → check_setup → [extract_daily ∥ extract_history] → transform → validate → load.
- Archivos intermedios: pickle en `/opt/airflow/data/staging/` (montado como volumen).
  Pickle es la única opción sin instalar pyarrow; el volumen es local al scheduler.

### Carga al DW (idempotencia)
- Patrón delete-insert por `fecha_negocio`: antes de insertar se borran los hechos
  de las fechas presentes en el batch. Correr el pipeline dos veces el mismo día
  produce el mismo resultado (sin duplicados).
- `dim_produto` usa `INSERT ... ON CONFLICT DO UPDATE` (upsert): no se borra
  porque podría tener categorías asignadas manualmente fuera del pipeline.
- `log_rechazos` usa TRUNCATE + INSERT: siempre refleja el estado del último run.
- Las tablas se crean con `CREATE TABLE IF NOT EXISTS` al inicio del DAG
  (autoprovisioning del DW en cada ejecución).

### Conexión al DW remoto (PgBouncer)
- El DW usa PgBouncer en puerto 6432, modo transaction. `SET search_path` se reinicia
  entre transacciones, por lo que TODOS los SQL usan nombres calificados
  (`schema.tabla`) en lugar de depender del search_path.
- La base de datos correcta es `datamart_dw` (no `postgres`): el usuario tiene
  privilegio CREATE allí, lo que permite crear el schema `data_jose_david`.

### Categorías de producto
- Seed estático `seeds/categoria_map.csv` con ~35 productos representativos.
- El join es LEFT: los productos sin categoría en el seed quedan como 'Otros'.
- Categorías: Decoración, Cocina, Bolsas y Accesorios, Fiesta, Jardín,
  Papelería, Navidad, Envíos, Otros.

### Sin dbt
- Todas las transformaciones están en Python/pandas dentro de las tareas del DAG.
- Módulo `dags/etl/transformaciones.py` contiene la lógica pura, sin dependencias
  de Airflow, para facilitar el testing local (`scripts/probar_transformacion.py`).