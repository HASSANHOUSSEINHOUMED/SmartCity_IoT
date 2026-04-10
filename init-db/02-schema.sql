-- =============================================================================
-- 02-schema.sql
-- Schema de donnees SmartCity IoT
-- Tables : dim_location, dim_sensor, fact_measurement (hypertable), fact_alert
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Dimension : Localisation (quartiers de la ville)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_location (
    location_id   VARCHAR(50)    PRIMARY KEY,
    district      VARCHAR(100)   NOT NULL,
    zone_type     VARCHAR(50)    NOT NULL,  -- residential, commercial, industrial
    latitude      DECIMAL(9, 6)  NOT NULL,
    longitude     DECIMAL(9, 6)  NOT NULL
);

-- -----------------------------------------------------------------------------
-- Dimension : Capteurs IoT
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_sensor (
    sensor_id      VARCHAR(50)   PRIMARY KEY,
    sensor_type    VARCHAR(50)   NOT NULL,  -- air_quality_pm25, air_quality_no2, traffic_density, noise_level, temperature
    location_id    VARCHAR(50)   NOT NULL REFERENCES dim_location(location_id),
    installed_date DATE          NOT NULL DEFAULT CURRENT_DATE,
    is_active      BOOLEAN       NOT NULL DEFAULT TRUE
);

-- -----------------------------------------------------------------------------
-- Fait : Mesures des capteurs (HYPERTABLE TimescaleDB)
-- Partitionnee par ts avec un chunk de 1 jour
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_measurement (
    ts          TIMESTAMPTZ    NOT NULL,
    sensor_id   VARCHAR(50)    NOT NULL REFERENCES dim_sensor(sensor_id),
    value       DECIMAL(10, 3) NOT NULL,
    unit        VARCHAR(20)    NOT NULL,
    PRIMARY KEY (ts, sensor_id)
);

-- Conversion en hypertable (partition par jour)
SELECT create_hypertable(
    'fact_measurement',
    'ts',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);

-- Index pour les requetes Grafana (filtre par capteur + tri par date)
CREATE INDEX IF NOT EXISTS idx_fact_measurement_sensor_ts
    ON fact_measurement (sensor_id, ts DESC);

-- Index pour les requetes par type de capteur via jointure
CREATE INDEX IF NOT EXISTS idx_fact_measurement_ts
    ON fact_measurement (ts DESC);

-- -----------------------------------------------------------------------------
-- Fait : Alertes declenchees lors des depassements de seuils
-- Table PostgreSQL classique (pas hypertable)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_alert (
    alert_id    UUID           PRIMARY KEY DEFAULT gen_random_uuid(),
    ts          TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    sensor_id   VARCHAR(50)    NOT NULL REFERENCES dim_sensor(sensor_id),
    severity    VARCHAR(20)    NOT NULL CHECK (severity IN ('warning', 'critical')),
    value       DECIMAL(10, 3) NOT NULL,
    threshold   DECIMAL(10, 3) NOT NULL,
    metric_type VARCHAR(50)    NOT NULL,
    resolved    BOOLEAN        NOT NULL DEFAULT FALSE
);

-- Index pour les requetes sur les alertes recentes
CREATE INDEX IF NOT EXISTS idx_fact_alert_ts
    ON fact_alert (ts DESC);

CREATE INDEX IF NOT EXISTS idx_fact_alert_sensor
    ON fact_alert (sensor_id, ts DESC);
