from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag
from alertes import prevenir_echec

PROJET = Path.home() / "shopflow-data-platform"

SOURCES = {
    "commandes": "extract-orders",
    "articles": "extract-order-items",
    "produits": "extract-products",
    "clients": "extract-clients",
    "paiements": "extract-payments",
    "logs": "extract-logs",
}


def commande(cible: str) -> str:
    return f"cd {PROJET} && source .venv/bin/activate && make {cible}"


@dag(
    schedule="0 3 * * *",
    start_date=pendulum.datetime(2026, 12, 26, tz="Europe/Paris"),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
        "on_failure_callback": prevenir_echec,
    },
    tags=["shopflow"],
)
def shopflow_quotidien():
    extractions = [
        BashOperator(task_id=f"extraire_{nom}", bash_command=commande(cible))
        for nom, cible in SOURCES.items()
    ]
    silver = BashOperator(task_id="spark_silver", bash_command=commande("silver"))
    dbt_build = BashOperator(task_id="dbt_build", bash_command=commande("dbt-build"))

    extractions >> silver >> dbt_build


shopflow_quotidien()
