# dags/j2_09_anti_patterns_corrige.py
# DAG corrigé — les 4 anti-patterns sont éliminés
# Module 09 — Anti-patterns courants

from airflow.decorators import dag, task
from datetime import datetime
import json
import os


@dag(
    dag_id="j2_09_anti_patterns_corrige",
    schedule="@daily",
    start_date=datetime(2026, 4, 1),  # ← Correction 4 : start_date récent
    catchup=False,                    # ← Correction 4 : pas de rattrapage
    max_active_runs=1,                # ← Sécurité supplémentaire
    tags=["formation", "j2", "anti-patterns", "corrige"],
)
def pipeline_corrige():

    @task()
    def extract_and_save(**context) -> str:
        """Extrait les données et les sauvegarde dans un fichier.
        Retourne uniquement le chemin du fichier (pas les données).
        ← Correction 2 : XCom = référence, pas les données
        """
        import time
        time.sleep(2)

        ds = context["ds"]  # date du DAG Run : YYYY-MM-DD
        data = []
        for i in range(100_000):
            data.append({
                "id": i,
                "customer_name": f"Customer_{i}",
                "amount": round(i * 1.5, 2),
                "category": f"cat_{i % 10}",
                "description": f"Transaction numero {i}",
            })

        # En production : écrire sur MinIO/S3, pas /tmp
        output_dir = "/tmp/airflow_data"
        os.makedirs(output_dir, exist_ok=True)
        output_path = f"{output_dir}/extract_{ds}.json"

        with open(output_path, "w") as f:
            json.dump(data, f)

        print(f"Données extraites : {len(data)} lignes → {output_path}")
        return output_path  # ← 50 octets dans le XCom, pas 50 Mo

    @task()
    def process_with_sql(data_path: str) -> str:
        """Simule un traitement SQL — le Worker orchestre, il ne calcule pas.
        ← Correction 1 : plus de calcul lourd dans le Worker
        En production : PostgresHook.run('INSERT INTO staging SELECT ...')
        """
        print(f"Lecture du fichier : {data_path}")
        print("En production, cette task exécuterait :")
        print("  PostgresHook.run('INSERT INTO staging SELECT * FROM raw_json')")
        print("  PostgresHook.run('SELECT count(*), sum(amount) FROM staging')")

        result = {"status": "processed", "source": data_path}
        return json.dumps(result)

    @task()
    def load_to_db(result_json: str) -> str:
        """Charge le résultat dans la base."""
        result = json.loads(result_json)
        print(f"Chargement depuis {result['source']}")
        print("En production : INSERT INTO dwh.aggregated ...")
        return "load_ok"

    @task()
    def write_report(load_status: str, **context) -> str:
        """Écrit un rapport et retourne le chemin.
        ← Correction 3 : retourne le chemin pour créer la dépendance explicite
        """
        ds = context["ds"]
        output_dir = "/tmp/airflow_data"
        os.makedirs(output_dir, exist_ok=True)

        report = {
            "generated_at": str(datetime.now()),
            "execution_date": ds,
            "load_status": load_status,
            "status": "Pipeline terminé",
        }
        report_path = f"{output_dir}/report_{ds}.json"
        with open(report_path, "w") as f:
            json.dump(report, f)
        print(f"Rapport écrit : {report_path}")
        return report_path  # ← crée la dépendance explicite

    @task()
    def send_report(report_path: str) -> str:
        """Reçoit le chemin via XCom — dépendance explicite garantie.
        ← Correction 3 : send_report attend forcément write_report
        """
        with open(report_path) as f:
            report = json.load(f)
        print(f"Envoi du rapport du {report['execution_date']}")
        print(f"Statut pipeline : {report['load_status']}")
        return "report_sent"

    # Câblage : chaîne linéaire complète — toutes les tâches reliées
    data_path = extract_and_save()
    result = process_with_sql(data_path)
    status = load_to_db(result)
    report_path = write_report(status)
    send_report(report_path)


pipeline_corrige()
