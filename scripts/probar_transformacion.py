"""
Prueba la cadena completa de transformación con los datos reales,
fuera de Airflow, para validar la lógica antes de conectarla al DAG.
"""
import sys
sys.path.insert(0, "dags")   # para poder importar el módulo etl

from etl.transformaciones import (
    leer_fuente, normalizar, separar_y_calcular, separar_rechazos, deduplicar
)

# 1. Leer y unificar las dos fuentes
daily = leer_fuente("data/data.csv", "daily")
history = leer_fuente("data/online_retail_II.csv", "history")
print(f"Leídas -> daily: {len(daily):,} | history: {len(history):,}")
print(f"  daily fechas:   {daily['InvoiceDate'].min()} a {daily['InvoiceDate'].max()}")
print(f"  history fechas: {history['InvoiceDate'].min()} a {history['InvoiceDate'].max()}")

# 2. Unir las dos fuentes en un solo DataFrame
import pandas as pd
df = pd.concat([daily, history], ignore_index=True)
print(f"Unidas -> total: {len(df):,}")

# 3. Normalizar y calcular
df = normalizar(df)
df = separar_y_calcular(df)

# 4. Separar válidos de rechazos
validos, rechazados = separar_rechazos(df)
print(f"Válidos: {len(validos):,} | Rechazados: {len(rechazados):,}")

# 5. Deduplicar
antes = len(validos)
validos = deduplicar(validos, prioridad="daily")
print(f"Dedup -> antes: {antes:,} | después: {len(validos):,} | eliminados: {antes - len(validos):,}")

# --- Resumen de negocio ---
print("\n--- RESUMEN ---")
print(f"Ventas:      {(validos['tipo'] == 'venta').sum():,}")
print(f"Devoluciones:{(validos['tipo'] == 'devolucion').sum():,}")
print(f"Revenue bruto total: {validos['revenue_bruto'].sum():,.2f}")
print(f"Rango de fechas: {validos['fecha_negocio'].min()} a {validos['fecha_negocio'].max()}")
print(f"\nMotivos de rechazo:\n{rechazados['motivo'].value_counts()}")