-- models/fact_ventas.sql
select
    *
from read_csv_auto(
    '{{ env_var("AIRFLOW_HOME") }}/data/clean/ventas_{{ var("ds") }}_clean.csv'
)
