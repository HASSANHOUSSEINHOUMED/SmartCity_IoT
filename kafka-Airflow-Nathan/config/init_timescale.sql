-- Création de l'extension TimescaleDB si elle n'existe pas
CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;

-- Création de la table sensor_data
CREATE TABLE IF NOT EXISTS sensor_data (
    sensor_id VARCHAR(50) NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    temperature DOUBLE PRECISION,
    humidity DOUBLE PRECISION,
    PRIMARY KEY (sensor_id, timestamp) -- Contrainte d'unicité pour l'idempotence
);

-- Transformation de la table en hypertable TimescaleDB
SELECT create_hypertable('sensor_data', 'timestamp', if_not_exists => TRUE);

-- Indexation pour les requêtes temporelles
CREATE INDEX IF NOT EXISTS idx_sensor_id_timestamp ON sensor_data (sensor_id, timestamp DESC);
