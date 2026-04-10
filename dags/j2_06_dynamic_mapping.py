# dags/j2_06_dynamic_mapping.py
# Module 06 — TP : Dynamic Task Mapping — pattern fan-out / fan-in
from airflow.decorators import dag, task
from datetime import datetime
import time


@dag(
    dag_id="j2_06_dynamic_mapping",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["formation", "j2", "dynamic"],
)
def j2_dynamic_mapping():

    @task()
    def get_sources() -> list[dict]:
        """Retourne la liste des sources à ingérer.
        En production, cette liste viendrait d'une Variable Airflow,
        d'une table de config en base, ou d'un appel API.
        """
        return [
            {"source": "crm", "table": "customers", "api_endpoint": "/crm/customers"},
            {"source": "erp", "table": "orders", "api_endpoint": "/erp/orders"},
            {"source": "web", "table": "events", "api_endpoint": "/web/events"},
            {"source": "mobile", "table": "app_events", "api_endpoint": "/mobile/events"},
        ]

    @task(pool="source_pool")
    def ingest(config: dict) -> str:
        """Simule l'ingestion d'une source.
        Chaque mapped instance reçoit UN élément de la liste produite par get_sources.
        """
        source = config["source"]
        table = config["table"]
        endpoint = config["api_endpoint"]
        time.sleep(2)  # simule le temps de traitement
        rows = {
            "customers": 1500,
            "orders": 3200,
            "events": 8700,
            "app_events": 4200,
        }.get(table, 100)
        print(f"[{source}] Appel {endpoint} -> {rows} lignes récupérées")
        print(f"[{source}] Chargement de {table} dans staging.{table}")
        return f"{source}:{table}:{rows}"

    @task()
    def aggregate(results: list[str]) -> None:
        """Agrège les résultats de toutes les sources.
        Reçoit automatiquement la liste de tous les XComs des mapped instances.
        """
        total_rows = 0
        print(f"=== Rapport d'ingestion : {len(results)} sources ===")
        for result in results:
            source, table, rows = result.split(":")
            rows = int(rows)
            total_rows += rows
            print(f"  - {source}.{table} : {rows} lignes")
        print(f"=== Total : {total_rows} lignes ingérées ===")

    # Fan-out : get_sources produit la liste → ingest crée N tâches parallèles
    # Fan-in  : aggregate reçoit tous les résultats dans une liste
    sources = get_sources()
    # .expand() crée une instance par élément de la liste
    # le pool est défini directement sur le décorateur @task
    results = ingest.expand(config=sources)
    aggregate(results)


j2_dynamic_mapping()
