# dags/j2_07_sensor_demo.py
# Module 07 — TP : FileSensor en mode reschedule
from airflow.decorators import dag, task
from airflow.sensors.filesystem import FileSensor
from datetime import datetime

@dag(
    dag_id="j2_07_sensor_demo",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["formation", "j2", "sensor"],
)
def sensor_demo():

    # FileSensor — attend que le fichier existe sur le filesystem
    # mode="reschedule" : le Worker est libéré entre chaque vérification
    wait_file = FileSensor(
        task_id="wait_for_file",
        filepath="/opt/airflow/dags/input/orders_demo.csv",
        poke_interval=30,       # vérifie toutes les 30s
        timeout=600,            # abandonne après 10 min
        mode="reschedule",      # libère le Worker entre les checks
    )

    @task()
    def process_file() -> str:
        print("Fichier détecté ! Traitement en cours...")
        print("Lecture de /opt/airflow/dags/input/orders_demo.csv")
        return "done"

    wait_file >> process_file()

sensor_demo()
