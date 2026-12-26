from datetime import datetime
from pathlib import Path

FICHIER_ALERTES = Path.home() / "shopflow-data-platform/lake/_alertes/alertes.log"


def prevenir_echec(context) -> None:
    """Ajoute une ligne au fichier d'alertes quand une tâche échoue pour de bon."""
    ti = context["ti"]
    heure = datetime.now().astimezone()
    message = (
        f"{heure:%Y-%m-%d %H:%M:%S} | ECHEC | {ti.dag_id}.{ti.task_id} "
        f"| essai {ti.try_number} | {context.get('exception')}"
    )
    FICHIER_ALERTES.parent.mkdir(parents=True, exist_ok=True)
    with FICHIER_ALERTES.open("a", encoding="utf-8") as f:
        f.write(message + "\n")
