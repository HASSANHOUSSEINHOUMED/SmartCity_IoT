# ProjetGrp2 — SmartCity IoT

Formation IPSSI — Apache Airflow 3.x

## Membres de l'équipe

| Prénom | Branche Git | Rôle |
|--------|-------------|------|
| Hassan | `feat/hassan-infra` | Infrastructure, Docker, Schema SQL, Prometheus/Grafana |
| Hedi   | `feat/hedi-hook-ingest` | Custom Hook, DAG Ingestion Batch |
| Meissa | `feat/meissa-alerting-grafana` | DAG Alerting, Dashboard Grafana |
| Nathan | `feat/nathan-kafka-streaming` | Kafka, Consumer DAG |
| Marcus | `feat/marcus-testing` | Testing & Validation, Rapport de tests complets |

## Stack technique

- Apache Airflow 3.2
- TimescaleDB 2.26.2 (PostgreSQL 18)
- MinIO (object storage)
- Grafana 13
- Prometheus + StatsD Exporter
- Kafka (Confluent Platform 8.1, mode KRaft) — Partie streaming
- Python 3.12

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        SIM["Sensor Simulator\n320 capteurs virtuels"]
    end

    subgraph Ingestion
        API["REST API\nBatch J1"]
        KAFKA["Kafka\nStreaming J2"]
    end

    subgraph Airflow
        DAG1["smartcity_measurements_batch_ingest\n*/15 * * * *"]
        DAG2["smartcity_alert_check_batch\n*/15 * * * *"]
        DAG3["smartcity_kafka_consumer\n*/1 * * * *"]
    end

    subgraph Stockage
        TSDB[("TimescaleDB\nhypertable measurements")]
    end

    subgraph Visualisation
        GRAF["Grafana\nDashboards temps-réel"]
        PROM[("Prometheus\nMétriques")]
    end

    SIM -- HTTP --> API
    SIM -- produce --> KAFKA
    API --> DAG1
    KAFKA --> DAG3
    DAG1 --> TSDB
    DAG2 --> TSDB
    DAG3 --> TSDB
    TSDB --> GRAF
    PROM --> GRAF
```

## DAGs livrés

| DAG | Rôle | Schedule |
|-----|------|----------|
| `smartcity_sensors_dims_refresh_daily` | Refresh dim_sensor et dim_location | `@daily` |
| `smartcity_measurements_batch_ingest` | Ingestion mesures toutes les 15 min | `*/15 * * * *` |
| `smartcity_alert_check_batch` | Vérification seuils réglementaires | `*/15 * * * *` |
| `smartcity_kafka_consumer` | Consumer Kafka vers TimescaleDB | `*/1 * * * *` |

## Seuils réglementaires

| Capteur | Warning | Critique | Unité |
|---------|---------|----------|-------|
| PM2.5 | 25 | 50 | µg/m³ |
| NO2 | 100 | 200 | µg/m³ |
| Bruit | 65 | 80 | dB |

## Lancement

```bash
# Cloner le repo
git clone https://github.com/HediM1312/ProjetGrp2.git
cd ProjetGrp2

# Démarrer la stack (sans Kafka)
docker compose up -d

# Attendre ~60 secondes que tout soit prêt
docker compose ps

# Vérifier que l'extension TimescaleDB est bien activée
docker compose exec timescaledb psql -U smartcity_user -d smartcity \
  -c "SELECT * FROM timescaledb_information.hypertables;"
```

## Accès aux services

| Service | URL | Credentials |
|---------|-----|-------------|
| Airflow UI | http://localhost:8080 | `admin` / `admin` |
| Grafana | http://localhost:3000 | `admin` / `admin` |
| Prometheus | http://localhost:9090 | — |
| MinIO Console | http://localhost:9001 | `minio_admin` / `minio_password_2026` |
| Sensor API | http://localhost:5001/health | Bearer `smartcity-token-2026` |
| TimescaleDB | `localhost:5433` | `smartcity_user` / `smartcity_password` / db `smartcity` |

## Connections Airflow pré-configurées

| conn_id | Service |
|---------|---------|
| `postgres_timescale` | TimescaleDB (hypertables smartcity) |
| `minio_local` | MinIO S3-compatible |
| `sensor_api` | API capteurs IoT simulée |

## Tests

```bash
docker compose exec airflow-scheduler pytest tests/ -v
```

## Commandes utiles

```bash
# Voir les logs Airflow
docker compose logs airflow-scheduler --tail=30

# Se connecter à TimescaleDB
docker compose exec timescaledb psql -U smartcity_user -d smartcity

# Tester l'API capteurs
curl -H "Authorization: Bearer smartcity-token-2026" \
  "http://localhost:5001/measurements?since=2026-04-10T08:00:00Z&sensor_type=air_quality_pm25"

# Voir les hypertables
docker compose exec timescaledb psql -U smartcity_user -d smartcity \
  -c "SELECT * FROM timescaledb_information.hypertables;"

# Reset complet
docker compose down -v
```

## Choix techniques

- **TimescaleDB** plutôt que PostgreSQL pur : les hypertables partitionnées par jour donnent des requêtes 10x à 100x plus rapides sur du time-series
- **Kafka mode KRaft** : plus besoin de Zookeeper depuis Confluent 8.x, infra plus simple
- **confluent-kafka** plutôt que kafka-python : 5-10x plus rapide (basé sur librdkafka C)
- **Grafana** plutôt que Metabase : natif time-series, refresh 10s
- **cron */1 * * * *** plutôt que @continuous : @continuous n'existe pas en Airflow 3.1.8

## Batch vs Streaming — Comparatif

| Critère | Batch (15 min) | Streaming Kafka (1 min) |
|---------|----------------|------------------------|
| Latence | ~15 min | ~1 min |
| Complexité | Faible | Élevée |
| Cas d'usage | Rapports, agrégations | Alerting temps-réel |
| Coût infra | Faible | Plus élevé (Kafka) |

## Limitations connues

- Le sensor-simulator génère des données déterministes basées sur l'heure
- Kafka non inclus dans la stack de base (voir `docker-compose.kafka.yaml` pour la partie streaming)
