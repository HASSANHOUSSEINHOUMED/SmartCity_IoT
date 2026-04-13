"""
DAG : smartcity_kafka_consumer
Schedule : */1 * * * *

Consomme les messages du topic Kafka 'sensor-measurements' pendant 50 secondes
et insere les mesures en masse dans la table fact_measurement (TimescaleDB).

Pattern pseudo-streaming : un run par minute, poll 50s puis exit.
max_active_runs=1 obligatoire pour eviter les doublons sur les offsets Kafka.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

# Configuration Kafka
KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
TOPIC_NAME = "sensor-measurements"
GROUP_ID = "airflow-smartcity-main"
POLL_DURATION_SECONDS = 50.0


@dag(
    dag_id="smartcity_kafka_consumer",
    schedule="*/1 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["smartcity", "streaming", "kafka", "j3"],
    doc_md=__doc__,
)
def smartcity_kafka_consumer():

    @task()
    def consume_and_insert() -> int:
        """
        Poll Kafka pendant POLL_DURATION_SECONDS secondes,
        collecte les messages et fait un bulk insert dans fact_measurement.
        L'idempotence est assuree par ON CONFLICT DO NOTHING sur (ts, sensor_id).
        """
        import time
        from confluent_kafka import Consumer, KafkaError

        conf = {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }

        consumer = Consumer(conf)
        consumer.subscribe([TOPIC_NAME])

        messages: list[tuple[str, str, float, str]] = []
        deadline = time.time() + POLL_DURATION_SECONDS

        logging.info("Debut du poll Kafka pour %.0f secondes...", POLL_DURATION_SECONDS)

        try:
            while time.time() < deadline:
                msg = consumer.poll(1.0)

                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    logging.error("Erreur Kafka : %s", msg.error())
                    break

                try:
                    data = json.loads(msg.value().decode("utf-8"))
                    ts = str(data.get("ts") or data.get("timestamp"))
                    sensor_id = str(data.get("sensor_id"))
                    value = float(data.get("value"))
                    unit = str(data.get("unit", ""))
                    messages.append((ts, sensor_id, value, unit))
                except (KeyError, ValueError, TypeError) as exc:
                    logging.warning("Message ignore (format invalide) : %s", exc)

            if not messages:
                logging.info("Aucun message collecte lors de ce run.")
                return 0

            logging.info("%d messages collectes. Insertion en base...", len(messages))

            pg_hook = PostgresHook(postgres_conn_id="postgres_timescale")
            conn = pg_hook.get_conn()

            with conn, conn.cursor() as cur:
                cur.executemany(
                    """
                    INSERT INTO fact_measurement (ts, sensor_id, value, unit)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (ts, sensor_id) DO NOTHING
                    """,
                    messages,
                )

            consumer.commit()
            logging.info("Insertion terminee. Offsets Kafka commites.")
            return len(messages)

        finally:
            consumer.close()

    consume_and_insert()


smartcity_kafka_consumer()
