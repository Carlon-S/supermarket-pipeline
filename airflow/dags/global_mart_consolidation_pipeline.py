"""
DAG de orquestación — global_mart_consolidation_pipeline.

Orquesta el ciclo de vida del dato de punta a punta (arquitectura Medallion):
  extract_and_transform_silver (Beam)        -> Capa Silver (Parquet)
  sensor_silver_data           (FileSensor)  -> verifica el Parquet
  load_silver_to_postgres      (loader)      -> Parquet -> Postgres (raw)
  load_and_model_gold          (dbt)         -> Capa Gold (seed + run + test)

Dependencia jerárquica: Beam >> dbt. El flujo es idempotente: cada tarea
sobrescribe/recarga su salida, por lo que el DAG puede re-disparar sin duplicar.

Resiliencia (default_args): cada tarea reintenta 2 veces con 1 min de espera y
dispara una alerta (on_failure_callback) ante un fallo.
Programación: @daily en UTC, sin catchup y con una sola corrida activa a la vez.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.sensors.filesystem import FileSensor

# Rutas dentro del contenedor (montadas desde el repo).
DIR_BEAM = "/opt/airflow/beam"
DIR_DBT = "/opt/airflow/dbt_project"
RUTA_PARQUET = f"{DIR_BEAM}/output/silver/ventas_silver.parquet"


def alertar_fallo(context):
    """Callback de alerta: registra de forma visible el fallo de una tarea."""
    instancia = context["task_instance"]
    print(
        f"[ALERTA] Falló la tarea '{instancia.task_id}' "
        f"(dag={instancia.dag_id}) en logical_date={context.get('logical_date')}."
    )


# Política aplicada a TODAS las tareas del DAG (reintentos + alerta ante fallos).
default_args = {
    "owner": "data_engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "email_on_failure": True,
    "email": ["diego.carlon@usm.cl","joshua.serin@usm.cl"],
    "on_failure_callback": alertar_fallo,
}

with DAG(
    dag_id="global_mart_consolidation_pipeline",
    description="Consolidación omnicanal Super-Market: Beam -> Loader -> dbt.",
    default_args=default_args,
    start_date=datetime(2026, 6, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,          # una sola corrida a la vez (evita carreras sobre las tablas)
    tags=["supermarket", "medallion"],
) as dag:

    # Tarea 1: ejecutar Beam y FALLAR si el Parquet de salida no se generó.
    extraer_silver = BashOperator(
        task_id="extract_and_transform_silver",
        bash_command=(
            f"cd {DIR_BEAM} && python pipeline.py "
            f"&& test -f {RUTA_PARQUET}"
        ),
    )

    # Tarea 2 (opcional): verificar la existencia del Parquet antes de seguir.
    sensar_silver = FileSensor(
        task_id="sensor_silver_data",
        filepath=RUTA_PARQUET,
        poke_interval=10,
        timeout=120,
        mode="poke",
    )

    # Tarea 3: cargar la Capa Silver (Parquet) en Postgres.
    cargar_postgres = BashOperator(
        task_id="load_silver_to_postgres",
        bash_command=f"cd {DIR_BEAM} && python cargar_a_postgres.py",
    )

    # Tarea 4: modelar la Capa Gold y validar (dbt seed + run + test).
    modelar_gold = BashOperator(
        task_id="load_and_model_gold",
        bash_command=(
            f"cd {DIR_DBT} && dbt seed --profiles-dir . "
            f"&& dbt run --profiles-dir . "
            f"&& dbt test --profiles-dir ."
        ),
    )

    # Dependencias: Beam >> sensor >> loader >> dbt.
    extraer_silver >> sensar_silver >> cargar_postgres >> modelar_gold