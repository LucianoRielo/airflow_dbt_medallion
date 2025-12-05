from datetime import datetime                     # Manejo de fechas (ds)
from pathlib import Path                          # Construcción de rutas multiplataforma

import pandas as pd                                # Limpieza y procesamiento de datos
from airflow import DAG                            # Motor principal de Airflow
from airflow.decorators import task                # Decorador para crear tasks en Python

"""
DAG medallion_pipeline_basic:
- Task 1: Read (bronze) -> Clean -> Write (silver)
"""

# ============================
# RUTAS BASE DEL PROYECTO
# ============================
BASE_DIR = Path(__file__).resolve().parents[1]      # Carpeta raíz del proyecto (AIRFLOW_HOME)
RAW_DIR = BASE_DIR / "data" / "raw"                 # Carpeta con archivos raw (bronze)
CLEAN_DIR = BASE_DIR / "data" / "clean"             # Carpeta para archivos limpios (silver)

# ============================
# CONFIGURACIONES POR DEFECTO
# ============================
default_args = {
    "owner": "airflow",                             # Propietario del DAG
    "depends_on_past": False,                       # No depende de corridas previas
    "retries": 0,                                   # No reintentos
}

# ============================
# DEFINICIÓN DEL DAG
# ============================
with DAG(
    dag_id="medallion_pipeline_basic",                    # Nombre del DAG
    description="DAG que emula arquitectura medallion",  # Descripción
    default_args=default_args,                      # Config heredadas
    schedule="@daily",                              # Se ejecuta todos los días
    start_date=datetime(2025, 1, 1),                # Fecha inicial del DAG
    catchup=False,                                  # Evita ejecutar runs históricas
) as dag:

    # ===========================================
    # TASK 1: BRONZE -> SILVER
    # ===========================================
    @task
    def bronze_to_silver(ds: str):                  # ds = fecha de ejecución del DAG
        """
        Lee un CSV crudo (bronze), lo limpia,
        y genera un archivo limpio (silver).
        """

        RAW_DIR.mkdir(parents=True, exist_ok=True)  # Asegura carpeta raw
        CLEAN_DIR.mkdir(parents=True, exist_ok=True) # Asegura carpeta clean

        raw_path = RAW_DIR / f"ventas_{ds}.csv"     # Archivo de entrada según fecha
        clean_path = CLEAN_DIR / f"ventas_{ds}_clean.csv" # Archivo de salida limpio

        if not raw_path.exists():                   # Validación: archivo debe existir
            raise FileNotFoundError(f"No existe el archivo de entrada: {raw_path}")

        df = pd.read_csv(raw_path)                  # Lee archivo raw a dataframe

        # ============================================================
        #    INICIO BLOQUE DE LIMPIEZA (modificable según tus datos)
        # ============================================================

        df = df.dropna(how="all")                   # Elimina filas completamente vacías
        df = df.drop_duplicates()                   # Saca duplicados

        if "monto" in df.columns:                   # Si existe la col 'monto'
            df = df.dropna(subset=["monto"])        # Elimina filas sin monto

        df.columns = [                              # Normaliza nombres de columnas
            c.strip().lower().replace(" ", "_")     # (espacios → guiones bajos)
            for c in df.columns
        ]

        # ============================================================
        #    FIN BLOQUE DE LIMPIEZA
        # ============================================================

        df.to_csv(clean_path, index=False)          # Guarda dataframe limpio (silver)

        return str(clean_path)                      # Devuelve ruta para XCom

    bronze_task = bronze_to_silver()                # Instancia la task en el DAG
