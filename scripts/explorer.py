"""
Exploración de las dos fuentes CSV. Se corre UNA vez para entender los datos
y documentar sus problemas de calidad. No es parte del
pipeline productivo.
"""
import pandas as pd

ARCHIVOS = {
    "daily (data.csv)": "data/data.csv",
    "history (online_retail_II.csv)": "data/online_retail_II.csv",
}

for nombre, ruta in ARCHIVOS.items():
    print("\n" + "=" * 70)
    print(f"FUENTE: {nombre}")
    print("=" * 70)

    # data.csv viene en latin-1; lo intentamos y si falla probamos utf-8
    try:
        df = pd.read_csv(ruta, encoding="ISO-8859-1")
    except Exception as e:
        print(f"  (latin-1 falló: {e}; intentando utf-8)")
        df = pd.read_csv(ruta, encoding="utf-8")

    print(f"\nFilas: {len(df):,}   Columnas: {len(df.columns)}")
    print(f"\nNombres de columnas:\n{list(df.columns)}")
    print(f"\nTipos de dato:\n{df.dtypes}")
    print(f"\nNulos por columna:\n{df.isnull().sum()}")
    print(f"\nFilas duplicadas exactas: {df.duplicated().sum():,}")

    # Primeras filas para ver el formato real
    print(f"\nPrimeras 3 filas:\n{df.head(3).to_string()}")