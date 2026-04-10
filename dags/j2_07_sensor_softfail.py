# dags/j2_07_sensor_softfail.py
# Module 07 — Exercice : FileSensor avec soft_fail=True
# Objectif : voir la différence entre timeout=failed vs timeout=skipped
from airflow.decorators import dag, task
from airflow.sensors.filesystem import FileSensor
from datetime import datetime

@dag(
    dag_id="j2_07_sensor_softfail",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["formation", "j2", "sensor"],
)
def sensor_softfail():

    # soft_fail=True : si timeout atteint → état "skipped" au lieu de "failed"
    # Le pipeline continue mais la branche est ignorée
    wait_file = FileSensor(
        task_id="wait_for_file",
        filepath="/opt/airflow/dags/input/fichier_qui_nexiste_pas.csv",
        poke_interval=10,       # vérifie toutes les 10s
        timeout=30,             # abandonne après 30s (court pour le test)
        mode="reschedule",
        soft_fail=True,         # skipped au lieu de failed au timeout
    )

    @task()
    def process_file() -> str:
        # Cette tâche sera SKIPPÉE si le sensor expire avec soft_fail=True
        print("Ce message n'apparaîtra pas si le sensor a expiré")
        return "done"

    @task(trigger_rule="all_done")  # s'exécute même si process_file est skipped
    def notify() -> None:
        print("Notification envoyée — fichier présent ou absent")

    wait_file >> process_file() >> notify()

sensor_softfail()
