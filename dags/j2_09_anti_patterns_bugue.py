# dags/j2_09_anti_patterns_bugue.py
# ⚠️ CE DAG CONTIENT 4 ANTI-PATTERNS — Module 09
# Objectif : les identifier AVANT de regarder la solution

from airflow.decorators import dag, task
from datetime import datetime
import json


@dag(
    dag_id="j2_09_anti_patterns_bugue",
    schedule="@daily",
    start_date=datetime(2020, 1, 1),
    # Pas de catchup=False → catchup=True par défaut en Airflow 3.x
    tags=["formation", "j2", "anti-patterns"],
)
def pipeline_bugue():

    @task()
    def extract_all_data() -> list:
        """Simule une extraction de 100 000 lignes depuis une API."""
        import time
        time.sleep(2)

        data = []
        for i in range(100_000):
            data.append({
                "id": i,
                "customer_name": f"Customer_{i}",
                "amount": round(i * 1.5, 2),
                "category": f"cat_{i % 10}",
                "description": f"Transaction numero {i} avec un texte assez long "
                               f"pour simuler du volume" * 3,
            })
        return data  # ← retourne 100 000 dicts via XCom (~50 Mo dans PostgreSQL)

    @task()
    def process_heavy(data: list) -> dict:
        """Traitement lourd directement dans le Worker Airflow."""
        import statistics

        # Calcul lourd dans le Worker — RAM saturée, slot bloqué
        amounts = [row["amount"] for row in data]
        result = {
            "total": sum(amounts),
            "mean": statistics.mean(amounts),
            "median": statistics.median(amounts),
            "count": len(data),
            "by_category": {},
        }

        for row in data:
            cat = row["category"]
            if cat not in result["by_category"]:
                result["by_category"][cat] = []
            result["by_category"][cat].append(row["amount"])

        for cat in result["by_category"]:
            vals = result["by_category"][cat]
            result["by_category"][cat] = {
                "sum": sum(vals),
                "avg": statistics.mean(vals),
                "count": len(vals),
            }

        return result

    @task()
    def load_to_db(result: dict) -> str:
        """Charge le résultat agrégé dans la base."""
        print(f"Chargement de {result['count']} lignes agrégées")
        print(f"Total: {result['total']}, Moyenne: {result['mean']}")
        return "load_ok"

    @task()
    def write_report() -> None:
        """Écrit un rapport dans un fichier partagé."""
        report = {
            "generated_at": str(datetime.now()),
            "status": "Pipeline terminé",
        }
        # Dépendance cachée : écrit dans un fichier sans lien de dépendance
        with open("/tmp/daily_report.json", "w") as f:
            json.dump(report, f)

    @task()
    def send_report() -> str:
        """Lit le rapport et l'envoie — mais aucune dépendance déclarée."""
        # Peut s'exécuter AVANT write_report → fichier inexistant → erreur
        with open("/tmp/daily_report.json") as f:
            report = json.load(f)
        print(f"Envoi du rapport généré à {report['generated_at']}")
        return "report_sent"

    # Câblage — remarquez que write_report et send_report sont isolées
    raw_data = extract_all_data()
    result = process_heavy(raw_data)
    load_to_db(result)

    # Pas de lien entre write_report et send_report → Airflow peut les lancer en parallèle
    write_report()
    send_report()


pipeline_bugue()
