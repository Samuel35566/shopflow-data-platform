from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag
from alertes import prevenir_echec


@dag(schedule=None, catchup=False, tags=["test"])
def essai_alerte():
    BashOperator(
        task_id="plante_expres",
        bash_command="echo 'Je plante' && exit 1",
        on_failure_callback=prevenir_echec,
    )


essai_alerte()
