# dags/j2_05_branching_dq.py
# Module 05 — TP : DAG de validation qualité avec branching conditionnel
from airflow.decorators import dag, task
from airflow.operators.empty import EmptyOperator
from datetime import datetime
import random

@dag(
    dag_id="j2_05_branching_dq",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["formation", "j2", "branching"],
)
def branching_dq():

    @task()
    def extract_data() -> dict:
        """Simule l'extraction de commandes — retourne des métadonnées."""
        total_rows = random.randint(80, 120)
        null_count = random.randint(0, 15)
        duplicate_count = random.randint(0, 10)
        print(f"Extraction : {total_rows} lignes, {null_count} nulls, {duplicate_count} doublons")
        return {
            "total_rows": total_rows,
            "null_count": null_count,
            "duplicate_count": duplicate_count,
        }

    @task()
    def compute_dq_score(metadata: dict) -> float:
        """Calcule un score de qualité entre 0 et 1."""
        total = metadata["total_rows"]
        if total == 0:
            return 0.0
        errors = metadata["null_count"] + metadata["duplicate_count"]
        score = round(1 - (errors / total), 3)
        print(f"Score DQ : {score} ({errors} erreurs / {total} lignes)")
        return score

    @task.branch()
    def check_quality(score: float) -> str:
        """Route vers la bonne branche selon le score de qualité."""
        threshold = 0.9
        if score > threshold:
            print(f"Score {score} > {threshold} → process_valid_data")
            return "process_valid_data"
        else:
            print(f"Score {score} <= {threshold} → handle_anomaly")
            return "handle_anomaly"

    @task()
    def process_valid_data() -> dict:
        print("Données validées — chargement DWH")
        return {"status": "loaded"}

    @task()
    def handle_anomaly() -> dict:
        print("Anomalie détectée — données en quarantaine")
        return {"status": "quarantined"}

    @task()
    def send_daily_report() -> None:
        print("Rapport quotidien envoyé")

    # Câblage du DAG
    data = extract_data()
    score = compute_dq_score(data)
    branch = check_quality(score)

    valid = process_valid_data()
    anomaly = handle_anomaly()

    join = EmptyOperator(
        task_id="join",
        trigger_rule="none_failed_min_one_success",
    )

    branch >> [valid, anomaly] >> join >> send_daily_report()

branching_dq()
