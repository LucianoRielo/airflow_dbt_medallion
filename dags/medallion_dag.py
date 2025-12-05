from datetime import datetime                             # Manejo de fechas (ds)
from pathlib import Path                                  # Rutas multiplataforma
import subprocess                                         # Para ejecutar comandos externos
import os                                                 # Para copiar el entorno de sistema

import pandas as pd                                       # Limpieza de datos
from airflow import DAG                                   # Objeto principal de DAG
from airflow.decorators import task                       # Decorador para tasks en Python
from airflow.providers.standard.operators.python import PythonOperator  # Versión nueva de PythonOperator


"""
DAG medallion_pipeline:
1) bronze_to_silver: leer CSV raw, limpiar con pandas y guardar CSV limpio.
2) run_dbt_models: correr dbt run para cargar datos en DuckDB.
3) run_dbt_tests_and_write_file: correr dbt test y escribir archivo con resultado.
"""

# ============================
# RUTAS BASE DEL PROYECTO
# ============================
BASE_DIR = Path(__file__).resolve().parents[1]            # Carpeta raíz del proyecto (AIRFLOW_HOME)
RAW_DIR = BASE_DIR / "data" / "raw"                       # Carpeta con archivos raw (bronze)
CLEAN_DIR = BASE_DIR / "data" / "clean"                   # Carpeta con archivos limpios (silver)
QUALITY_DIR = BASE_DIR / "data" / "quality"               # Carpeta para resultados de calidad (gold / reports)
DBT_DIR = BASE_DIR / "dbt_project" / "medallion_dbt"      # Carpeta del proyecto dbt

BASE_DIR = Path(__file__).resolve().parents[1]
RAW_DIR = BASE_DIR / "data" / "raw"
CLEAN_DIR = BASE_DIR / "data" / "clean"
QUALITY_DIR = BASE_DIR / "data" / "quality"
DBT_DIR = BASE_DIR / "dbt_project" / "medallion_dbt"

DBT_BIN = BASE_DIR / "dbt_project" / "venv" / "bin" / "dbt"  #  ruta al dbt correcto (ajustá si which dbt dice otra cosa)

# ============================
# CONFIGURACIONES POR DEFECTO
# ============================
default_args = {
    "owner": "airflow",                                   # Propietario del DAG
    "depends_on_past": False,                             # No depende de runs anteriores
    "retries": 0,                                         # Sin reintentos
}

# ============================
# DEFINICIÓN DEL DAG
# ============================
with DAG(
    dag_id="medallion_pipeline",                          # Nombre del DAG
    description="DAG que emula arquitectura medallion",   # Descripción
    default_args=default_args,                            # Configuración por defecto
    schedule="@daily",                                    # Se ejecuta todos los días
    start_date=datetime(2025, 1, 1),                      # Fecha inicial
    catchup=False,                                        # No hace backfill de fechas pasadas
    tags=["medallion"],                                   # Tag opcional
) as dag:

    # ===========================================
    # TASK 1 — BRONZE → SILVER (pandas)
    # ===========================================
    @task
    def bronze_to_silver(ds: str):                        # ds = fecha de ejecución (YYYY-MM-DD)
        """
        Lee un CSV crudo (bronze) según la fecha de ejecución,
        aplica una limpieza básica con pandas
        y guarda un CSV limpio (silver).
        """

        RAW_DIR.mkdir(parents=True, exist_ok=True)        # Crea carpeta raw si no existe
        CLEAN_DIR.mkdir(parents=True, exist_ok=True)      # Crea carpeta clean si no existe

        raw_path = RAW_DIR / f"ventas_{ds}.csv"           # Ruta del archivo raw según fecha
        clean_path = CLEAN_DIR / f"ventas_{ds}_clean.csv" # Ruta del archivo limpio de salida

        if not raw_path.exists():                         # Verifica que el archivo raw exista
            raise FileNotFoundError(f"No existe el archivo de entrada: {raw_path}")

        df = pd.read_csv(raw_path)                        # Lee el CSV raw a un DataFrame

        # ============================================================
        # 🧹 INICIO BLOQUE DE LIMPIEZA (modificable según tus datos)
        # ============================================================
        df = df.dropna(how="all")                         # Elimina filas completamente vacías
        df = df.drop_duplicates()                         # Elimina filas duplicadas

        if "monto" in df.columns:                         # Si existe la columna 'monto'
            df = df.dropna(subset=["monto"])              # Elimina filas con monto nulo

        df.columns = [                                    # Normaliza nombres de columnas
            c.strip().lower().replace(" ", "_")           # Ej: "Total Venta" → "total_venta"
            for c in df.columns
        ]
        # ============================================================
        # 🧹 FIN BLOQUE DE LIMPIEZA
        # ============================================================

        df.to_csv(clean_path, index=False)                # Guarda el CSV limpio (silver)

        return str(clean_path)                            # Devuelve la ruta para referencia (XCom)

    bronze_task = bronze_to_silver()                      # Instancia la task en el DAG

    # ===========================================
    # TASK 2 — SILVER → DUCKDB via dbt run
    # ===========================================
    def run_dbt_models(ds: str, **context):               # Función para correr dbt run
        """
        Ejecuta `dbt run` pasando la fecha ds como variable
        para que el modelo lea el CSV limpio correcto.
        """

        QUALITY_DIR.mkdir(parents=True, exist_ok=True)    # Asegura carpeta de calidad

        env = os.environ.copy()                           # 👈 Partimos del entorno actual (incluye PATH)
        env["DBT_PROFILES_DIR"] = str(DBT_DIR)            # dbt usará el profiles.yml de este proyecto
        env["AIRFLOW_HOME"] = str(BASE_DIR)               # Para env_var('AIRFLOW_HOME') en modelos dbt

        cmd = [
            str(DBT_BIN),                                        # Usa el binario dbt del venv
            "run",
            "--vars",
            f'{{"ds": "{ds}"}}',                                # Pasa ds como variable
        ]

        subprocess.run(
            cmd,
            cwd=str(DBT_DIR),                             # Directorio del proyecto dbt
            env=env,                                      # 👈 ahora tiene PATH correcto
            check=True,
        )


    run_dbt_models_task = PythonOperator(                 # Task de Airflow para dbt run
        task_id="run_dbt_models",                         # Nombre de la task
        python_callable=run_dbt_models,                   # Función a ejecutar
        op_kwargs={"ds": "{{ ds }}"},                     # Pasa ds desde el contexto de Airflow
    )

    # ===========================================
    # TASK 3 — DBT TEST + ARCHIVO DE RESULTADO
    # ===========================================
    def run_dbt_tests_and_write_file(ds: str, **context):
        """
        Corre `dbt test` y escribe un archivo indicando
        si los tests pasaron o fallaron.
        """

        QUALITY_DIR.mkdir(parents=True, exist_ok=True)
        result_path = QUALITY_DIR / f"dbt_tests_{ds}.txt"

        env = os.environ.copy()                           # Hereda PATH del proceso de Airflow
        env["DBT_PROFILES_DIR"] = str(DBT_DIR)
        env["AIRFLOW_HOME"] = str(BASE_DIR)

        cmd = [
            str(DBT_BIN),
            "test",
            "--vars",
            f'{{"ds": "{ds}"}}',
        ]

        completed = subprocess.run(
            cmd,
            cwd=str(DBT_DIR),
            env=env,
            check=False,
        )

        if completed.returncode == 0:
            msg = f"{ds}: dbt tests PASSED\n"
        else:
            msg = f"{ds}: dbt tests FAILED (ver logs de dbt)\n"

        with open(result_path, "w") as f:
            f.write(msg)

        if completed.returncode != 0:
            raise RuntimeError(msg)


    run_dbt_tests_task = PythonOperator(                  # Task de Airflow para dbt test + archivo
        task_id="run_dbt_tests_and_write_file",           # Nombre de la task
        python_callable=run_dbt_tests_and_write_file,     # Función a ejecutar
        op_kwargs={"ds": "{{ ds }}"},                     # ds desde el contexto
    )

    # ===========================================
    # ORDEN DEL PIPELINE (DEPENDENCIAS)
    # ===========================================
    bronze_task >> run_dbt_models_task >> run_dbt_tests_task  # Define el orden de las 3 tasks
