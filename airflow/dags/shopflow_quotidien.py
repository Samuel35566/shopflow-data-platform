from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

PROJET = Path.home() / "shopflow-data-platform"


def commande(cible: str) -> str:
    return f"cd {PROJET} && source .venv/bin/activate && make {cible}"


@dag(
    schedule="0 3 * * *",
    start_date=pendulum.datetime(2026, 12, 26, tz="Europe/Paris"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["shopflow"],
)
def shopflow_quotidien():
    ingestion = BashOperator(task_id="ingestion", bash_command=commande("ingest"))
    silver = BashOperator(task_id="spark_silver", bash_command=commande("silver"))
    dbt_build = BashOperator(task_id="dbt_build", bash_command=commande("dbt-build"))

    ingestion >> silver >> dbt_build


shopflow_quotidien()
