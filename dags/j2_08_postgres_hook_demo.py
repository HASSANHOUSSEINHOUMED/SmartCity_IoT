# dags/j2_08_postgres_hook_demo.py
# Module 08 — TP : PostgresHook — lire et écrire dans PostgreSQL DWH
from airflow.decorators import dag, task
from datetime import datetime


@dag(
    dag_id="j2_08_postgres_hook_demo",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["formation", "j2", "providers"],
)
def j2_postgres_hook_demo():

    @task()
    def create_sample_data() -> int:
        """Crée une table de démo et insère des données."""
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        hook = PostgresHook(postgres_conn_id="postgres_dwh")
        hook.run("CREATE SCHEMA IF NOT EXISTS staging;")
        hook.run("""
            CREATE TABLE IF NOT EXISTS staging.events_demo (
                id SERIAL PRIMARY KEY,
                event_type VARCHAR(50),
                payload TEXT,
                created_at TIMESTAMP DEFAULT NOW()
            );
        """)
        hook.run("""
            INSERT INTO staging.events_demo (event_type, payload)
            VALUES
                ('page_view', '{"page": "/home"}'),
                ('click', '{"button": "signup"}'),
                ('purchase', '{"amount": 49.99}')
            ON CONFLICT DO NOTHING;
        """)
        print("Table staging.events_demo créée et 3 lignes insérées")
        return 3

    @task()
    def read_events() -> list[dict]:
        """Lit les events depuis PostgreSQL via get_records()."""
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        hook = PostgresHook(postgres_conn_id="postgres_dwh")
        records = hook.get_records(
            "SELECT id, event_type, payload FROM staging.events_demo ORDER BY id"
        )
        return [
            {"id": r[0], "event_type": r[1], "payload": r[2]}
            for r in records
        ]

    @task()
    def display_results(events: list[dict]) -> None:
        """Affiche les résultats dans les logs."""
        print(f"Nombre d'events : {len(events)}")
        for e in events:
            print(f"  [{e['id']}] {e['event_type']} -> {e['payload']}")

    rows = create_sample_data()
    events = read_events()
    rows >> events  # force la séquence : create avant read
    display_results(events)


j2_postgres_hook_demo()
