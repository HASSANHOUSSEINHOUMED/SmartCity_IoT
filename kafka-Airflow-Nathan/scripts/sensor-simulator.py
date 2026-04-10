import json
import time
import random
from datetime import datetime
from confluent_kafka import Producer

# Configuration Kafka
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9094'
TOPIC_NAME = 'sensor-measurements'

def delivery_report(err, msg):
    """ Rapport de livraison pour le producteur Kafka """
    if err is not None:
        print(f'Message delivery failed: {err}')
    else:
        print(f'Message delivered to {msg.topic()} [{msg.partition()}]')

def generate_sensor_data():
    """ Génère des données de capteur aléatoires """
    return {
        'sensor_id': f'sensor_{random.randint(1, 10)}',
        'timestamp': datetime.utcnow().isoformat(),
        'temperature': round(random.uniform(20.0, 35.0), 2),
        'humidity': round(random.uniform(30.0, 60.0), 2)
    }

def main():
    # Initialisation du producteur
    conf = {'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS}
    producer = Producer(conf)

    print(f"Starting sensor simulator, publishing to {TOPIC_NAME}...")

    try:
        while True:
            data = generate_sensor_data()
            producer.produce(
                TOPIC_NAME, 
                key=data['sensor_id'], 
                value=json.dumps(data).encode('utf-8'),
                callback=delivery_report
            )
            producer.flush()
            print(f"Published: {data}")
            time.sleep(2)  # Publie toutes les 2 secondes
    except KeyboardInterrupt:
        print("Simulator stopped.")

if __name__ == "__main__":
    main()
