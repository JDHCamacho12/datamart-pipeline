"""
Lógica de transformación del pipeline DataMart.
Separada del DAG para mantener el código limpio y fácil de cambiar.
Cada función resuelve un problema de calidad identificado en la exploración.
"""
import pandas as pd

# Esquema canónico al que unificamos ambas fuentes.
# Mapea: nombre en cada fuente -> nombre unificado.
RENOMBRES = {
    "Invoice": "InvoiceNo",
    "Price": "UnitPrice",
    "Customer ID": "CustomerID",
}


def leer_fuente(ruta: str, fuente: str) -> pd.DataFrame:
    """
    Lee un CSV y lo unifica al esquema canónico.
    'fuente' es 'daily' o 'history' (cada una tiene formato de fecha distinto).
    """
    # 1. Leer. data.csv viene en latin-1; lo intentamos primero.
    try:
        df = pd.read_csv(ruta, encoding="ISO-8859-1")
    except Exception:
        df = pd.read_csv(ruta, encoding="utf-8")

    # 2. Unificar nombres de columna (hallazgo 1).
    df = df.rename(columns=RENOMBRES)

    # 3. Arreglar el precio con coma decimal en history (hallazgo 3).
    if df["UnitPrice"].dtype == "object":
        df["UnitPrice"] = df["UnitPrice"].str.replace(",", ".", regex=False)
    df["UnitPrice"] = pd.to_numeric(df["UnitPrice"], errors="coerce")

    # 4. Parsear la fecha SEGÚN la fuente (hallazgo 2). Esto es crítico:
    #    daily = mes/día/año ; history = día/mes/año.
    dayfirst = (fuente == "history")
    df["InvoiceDate"] = pd.to_datetime(df["InvoiceDate"], dayfirst=dayfirst, errors="coerce")

    # 5. Marcar de qué fuente vino cada fila (lo usaremos para deduplicar).
    df["fuente"] = fuente

    return df

def normalizar(df: pd.DataFrame) -> pd.DataFrame:
    """
    Normaliza códigos de producto y descripciones (reglas del negocio).
    """
    # Código de producto a MAYÚSCULAS y sin espacios (regla del negocio).
    df["StockCode"] = df["StockCode"].astype(str).str.upper().str.strip()

    # Descripción: limpiamos espacios. La dejamos en mayúsculas para poder
    # detectar el nombre canónico después (mismo código, misma forma).
    df["Description"] = df["Description"].astype(str).str.strip().str.upper()

    # CustomerID: marcamos si el cliente está identificado o no (hallazgo 5).
    df["cliente_identificado"] = df["CustomerID"].notna()

    return df


def separar_y_calcular(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clasifica cada fila como venta o devolución y calcula el revenue.
    Regla del negocio: cantidad <= 0 es devolución; > 0 es venta.
    """
    # Tipo según el signo de la cantidad (regla del negocio).
    df["tipo"] = df["Quantity"].apply(lambda q: "devolucion" if q <= 0 else "venta")

    # Revenue bruto = cantidad * precio (con signo: devoluciones quedan negativas).
    df["revenue_bruto"] = df["Quantity"] * df["UnitPrice"]

    # Fecha de negocio (solo el día) para la idempotencia de la carga.
    df["fecha_negocio"] = df["InvoiceDate"].dt.date

    return df


def separar_rechazos(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Separa los registros válidos de los que se rechazan.
    Regla del negocio: una VENTA con precio <= 0 no es válida -> al log de rechazos.
    Devuelve (validos, rechazados).
    """
    # Una venta (no devolución) con precio <= 0 es inválida.
    es_venta_invalida = (df["tipo"] == "venta") & (df["UnitPrice"] <= 0)

    rechazados = df[es_venta_invalida].copy()
    rechazados["motivo"] = "precio_unitario <= 0 en venta"

    # También rechazamos filas donde la fecha no se pudo parsear (quedó nula).
    fecha_invalida = df["fecha_negocio"].isna()
    rechazos_fecha = df[fecha_invalida & ~es_venta_invalida].copy()
    rechazos_fecha["motivo"] = "fecha invalida o no parseable"

    rechazados = pd.concat([rechazados, rechazos_fecha], ignore_index=True)

    # Los válidos son los que no cayeron en ninguna de las dos condiciones.
    validos = df[~es_venta_invalida & ~fecha_invalida].copy()

    return validos, rechazados


def deduplicar(df: pd.DataFrame, prioridad: str = "daily") -> pd.DataFrame:
    """
    Elimina duplicados exactos (hallazgo 6 y duplicados entre fuentes).
    Una fila es duplicada solo si coincide en TODAS las columnas de negocio.
    Si la misma fila viene en ambas fuentes, gana la fuente con prioridad.
    """
    df = df.copy()

    # La fuente prioritaria queda primero, para que drop_duplicates la conserve.
    df["_prio"] = (df["fuente"] == prioridad).astype(int)
    df = df.sort_values("_prio", ascending=False)

    # Clave = la fila completa de negocio (todas las columnas originales),
    # SIN 'fuente' ni '_prio', para detectar la misma transacción venga de donde venga.
    columnas_negocio = [
        "InvoiceNo", "StockCode", "Description", "Quantity",
        "InvoiceDate", "UnitPrice", "CustomerID", "Country",
    ]
    df = df.drop_duplicates(subset=columnas_negocio, keep="first")

    return df.drop(columns=["_prio"])