from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag


@dag(schedule=None, catchup=False, tags=["test"])
def bonjour_shopflow():
    bonjour = BashOperator(
        task_id="bonjour",
        bash_command="echo 'Bonjour ShopFlow'",
    )
    voir_le_lac = BashOperator(
        task_id="voir_le_lac",
        bash_command="ls ~/shopflow-data-platform/lake",
    )
    bonjour >> voir_le_lac


bonjour_shopflow()
