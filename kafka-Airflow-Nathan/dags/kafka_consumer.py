import json
import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from confluent_kafka import Consumer, KafkaError

# Configuration
KAFKA_BOOTSTRAP_SERVERS = 'kafka:9092'
TOPIC_NAME = 'sensor-measurements'
GROUP_ID = 'airflow-consumer-group'
POSTGRES_CONN_ID = 'timescaledb_conn'
POLL_TIMEOUT = 50.0  # Poll pendant 50 secondes

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def consume_and_insert():
    """ Consomme les messages de Kafka et les insère en masse dans TimescaleDB """
    
    # Configuration du consommateur Kafka
    conf = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'group_id': GROUP_ID,
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False  # Gestion manuelle des commits pour l'idempotence
    }
    
    consumer = Consumer(conf)
    consumer.subscribe([TOPIC_NAME])
    
    messages = []
    start_time = datetime.now()
    
    logging.info(f"Starting Kafka poll for {POLL_TIMEOUT} seconds...")
    
    try:
        while (datetime.now() - start_time).total_seconds() < POLL_TIMEOUT:
            msg = consumer.poll(1.0)  # Poll par intervalles de 1s
            
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    logging.error(f"Kafka error: {msg.error()}")
                    break
            
            # Décodage du message
            try:
                data = json.loads(msg.value().decode('utf-8'))
                # Préparation pour l'insertion (sensor_id, timestamp, temperature, humidity)
                messages.append((
                    data['sensor_id'],
                    data['timestamp'],
                    data['temperature'],
                    data['humidity']
                ))
            except Exception as e:
                logging.error(f"Error decoding message: {e}")
        
        if messages:
            logging.info(f"Collected {len(messages)} messages. Starting bulk insert...")
            
            # Connexion à TimescaleDB via PostgresHook
            pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
            
            # Requête d'insertion avec gestion de l'idempotence (ON CONFLICT DO NOTHING)
            # Note: Nécessite une contrainte d'unicité sur (sensor_id, timestamp)
            insert_sql = """
                INSERT INTO sensor_data (sensor_id, timestamp, temperature, humidity)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (sensor_id, timestamp) DO NOTHING;
            """
            
            pg_hook.insert_rows(
                table='sensor_data',
                rows=messages,
                target_fields=['sensor_id', 'timestamp', 'temperature', 'humidity'],
                commit_every=0  # Bulk insert
            )
            
            # Commit manuel des offsets Kafka après insertion réussie en DB
            consumer.commit()
            logging.info("Bulk insert completed and Kafka offsets committed.")
        else:
            logging.info("No messages collected during this run.")
            
    finally:
        consumer.close()

with DAG(
    'kafka_consumer',
    default_args=default_args,
    description='Poll Kafka and bulk insert into TimescaleDB',
    schedule_interval='*/1 * * * *',  # Toutes les minutes
    catchup=False,
    max_active_runs=1,  # Un seul run à la fois
    tags=['kafka', 'timescaledb'],
) as dag:

    consume_task = PythonOperator(
        task_id='consume_kafka_to_timescale',
        python_callable=consume_and_insert,
    )
