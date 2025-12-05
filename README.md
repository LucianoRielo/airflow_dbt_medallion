# Guía de Configuración: Airflow + dbt + DuckDB

Este documento resume cómo instalar, configurar y ejecutar un flujo de trabajo basado en **Apache Airflow**, **dbt Core** y **DuckDB**, siguiendo la lógica de una **Medallion Architecture** (bronze -> silver).

---

# 1. Airflow

## Instalación

```bash
python3 -m venv venv
source venv/bin/activate

AIRFLOW_VERSION=3.1.3
PYTHON_VERSION="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

pip install "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"

```

##  Ejecución

```bash
export AIRFLOW_HOME=$(pwd)
airflow standalone
```

Esto creará automáticamente la estructura mínima de Airflow dentro de tu directorio actual.

## DAGs

Airflow busca automáticamente DAGs dentro de la carpeta `dags/`.

Crear el directorio:

```bash
mkdir dags

```

Estructura sugerida del proyecto:

```
tu_repo/
├─ dags/
│  └─ medallion_dag.py        # DAG principal
├─ data/
│  ├─ raw/                     # datos crudos (bronze)
│  └─ clean/                   # datos limpios (silver)
├─ dbt_project/                # proyecto dbt
└─ airflow.cfg                 # generado por "airflow standalone"

```

---

# 2. dbt (DuckDB)

## Instalación

```bash


cd dbt_project

python3 -m venv venv
source venv/bin/activate
pip install dbt-core dbt-duckdb
pip install -r requirements.txt

```

## Configuración

Inicializar el proyecto dbt apuntado a DuckDB:

```bash
dbt init .

```

Seleccionar:

- **Nombre:** `medallion_dbt`
- **Adapter:** `duckdb`

Estructura inicial esperada:

```
medallion_dbt/
├─ dbt_project.yml
├─ models/
│  ├─ example/
│  └─ (aquí van tus modelos)
└─ profiles.yml   # dependiendo de la versión, puede no generarse aquí

```

### Crear `profiles.yml`

Crear este archivo (en el repo raíz o donde decidas declarar tu `DBT_PROFILES_DIR`):

```yaml
medallion_dbt:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: "{{ env_var('AIRFLOW_HOME') }}/duckdb/database.duckdb"
      threads: 4
      schema: main

```

Crear carpeta para la base:

```bash
mkdir -p duckdb

```

Configurar la variable de entorno:

```bash
export DBT_PROFILES_DIR=$(pwd)

```

---

## Models

Tu DAG de Airflow genera archivos como:

```
data/clean/ventas_{{ ds }}_clean.csv

```

dbt no puede cargar archivos con nombres dinámicos por fecha directamente, pero podemos pasar la fecha como variable (`--vars`).

Ejemplo de modelo: `models/ventas_clean.sql`

```sql
select *
from read_csv_auto('{{ env_var("AIRFLOW_HOME") }}/data/clean/ventas_{{ var("ds") }}_clean.csv')
```

## Probar configuración

```bash
dbt debug
```

Debe decir: **All checks passed!**

### Correr el modelo

```bash
dbt run --vars "{ds: '2025-12-05'}"
```

### Inspeccionar la base de DuckDB

```bash
duckcli duckdb/database.duckdb
SELECT * FROM ventas_clean;
```

# **3. Agregar tasks en el DAG que sean Airflow + dbt**

Creamos un nuevo modelo dbt que lea las ventas clean `dbt_project/medallion_dbt/models/fact_ventas.sql`.

```sql
-- models/fact_ventas.sql
select
    *
from read_csv_auto(
    '{{ env_var("AIRFLOW_HOME") }}/data/clean/ventas_{{ var("ds") }}_clean.csv'
);
```

### Test dbt

En la misma carpeta de `models\` creamos `schema.yml`:

```yml
version: 2

models:
  - name: fact_ventas
    description: "Tabla de ventas cargada desde el CSV limpio"
    columns:
      - name: id
        tests:
          - not_null
      - name: monto
        tests:
          - not_null
```

Con esto, dbt test va a:
- fallar si id tiene NULLs
- fallar si monto tiene NULLs


### Probar dbt a mano antes de meter Airflow

Parado en `dbt_project/medallion_dbt`:

```bash
export DBT_PROFILES_DIR=$(pwd)               # ya lo tenías
export AIRFLOW_HOME=/ruta/a/tu/proyecto      # si no está exportado en esta shell

dbt run --vars '{ds: "2025-12-05"}'
dbt test --vars '{ds: "2025-12-05"}'
```

- `dbt run` debería crear la tabla `fact_ventas` en `duckdb/database.duckdb`.
- `dbt test` debería correr los tests definidos en `schema.yml`.

Si funciona, listos para ir a Airflow.

### Extender el DAG de Airflow con las tasks de dbt

Tomamos el DAG anterior y le agregamos:

- `run_dbt_models` → corre `dbt run`
- `run_dbt_tests_and_write_file` → corre `dbt test` y escribe un archivo con “PASSED” o “FAILED”.

Todo en un solo archivo `dags/medallion_dag.py`