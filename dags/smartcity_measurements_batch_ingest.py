from __future__ import annotations

from datetime import datetime, timedelta, timezone
import os
import sys

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

sys.path.append(os.path.join(os.path.dirname(__file__), "..", "plugins"))
from hooks.sensor_api_hook import SensorAPIHook


def _normalize_measurement(raw: dict) -> tuple[str, str, float, str]:
    ts = str(raw.get("ts") or raw.get("timestamp"))
    sensor_id = str(raw.get("sensor_id") or raw.get("id"))
    value = float(raw.get("value"))
    unit = str(raw.get("unit") or "")
    return ts, sensor_id, value, unit


@dag(
    dag_id="smartcity_measurements_batch_ingest",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["smartcity", "ingestion", "j3"],
)
def smartcity_measurements_batch_ingest():
    @task()
    def extract_and_load(**context) -> int:
        start = context.get("data_interval_start")
        if start is None:
            logical_date = context.get("logical_date")
            if logical_date is not None:
                start = logical_date - timedelta(minutes=15)
            else:
                # Manual triggers can miss logical_date in Airflow 3.
                start = datetime.now(timezone.utc) - timedelta(minutes=15)

        api_hook = SensorAPIHook(sensor_api_conn_id="sensor_api")
        pg_hook = PostgresHook(postgres_conn_id="postgres_timescale")

        rows_raw = api_hook.get_measurements(since=start)
        rows: list[tuple[str, str, float, str]] = []
        for record in rows_raw:
            try:
                rows.append(_normalize_measurement(record))
            except (TypeError, ValueError, KeyError):
                continue

        if not rows:
            return 0

        conn = pg_hook.get_conn()
        with conn, conn.cursor() as cur:
            cur.executemany(
                """
                INSERT INTO fact_measurement (ts, sensor_id, value, unit)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT DO NOTHING
                """,
                rows,
            )

        return len(rows)

    extract_and_load()


smartcity_measurements_batch_ingest()

