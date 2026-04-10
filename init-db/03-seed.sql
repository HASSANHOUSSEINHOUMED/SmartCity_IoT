-- =============================================================================
-- 03-seed.sql
-- Donnees initiales : quartiers et capteurs de la ville de Lyon (fictif)
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Quartiers de Lyon
-- -----------------------------------------------------------------------------
INSERT INTO dim_location (location_id, district, zone_type, latitude, longitude) VALUES
    ('LOC-01', 'Presqu''ile',       'commercial',  45.7640,  4.8357),
    ('LOC-02', 'Croix-Rousse',      'residential', 45.7756,  4.8275),
    ('LOC-03', 'Part-Dieu',         'commercial',  45.7607,  4.8594),
    ('LOC-04', 'Gerland',           'industrial',  45.7285,  4.8297),
    ('LOC-05', 'Vaise',             'industrial',  45.7724,  4.8028),
    ('LOC-06', 'Confluence',        'commercial',  45.7444,  4.8175),
    ('LOC-07', 'Monplaisir',        'residential', 45.7467,  4.8694),
    ('LOC-08', 'Bron',              'residential', 45.7367,  4.9122)
ON CONFLICT (location_id) DO NOTHING;

-- -----------------------------------------------------------------------------
-- Capteurs IoT (echantillon de 20 capteurs sur les 320 deployes)
-- -----------------------------------------------------------------------------
INSERT INTO dim_sensor (sensor_id, sensor_type, location_id, installed_date) VALUES
    -- Qualite air PM2.5
    ('SENS-AIR-PM25-01', 'air_quality_pm25', 'LOC-01', '2024-01-15'),
    ('SENS-AIR-PM25-02', 'air_quality_pm25', 'LOC-03', '2024-01-15'),
    ('SENS-AIR-PM25-03', 'air_quality_pm25', 'LOC-04', '2024-02-01'),
    ('SENS-AIR-PM25-04', 'air_quality_pm25', 'LOC-05', '2024-02-01'),
    -- Qualite air NO2
    ('SENS-AIR-NO2-01',  'air_quality_no2',  'LOC-01', '2024-01-15'),
    ('SENS-AIR-NO2-02',  'air_quality_no2',  'LOC-03', '2024-01-15'),
    ('SENS-AIR-NO2-03',  'air_quality_no2',  'LOC-04', '2024-02-01'),
    -- Trafic routier
    ('SENS-TRAF-01',     'traffic_density',  'LOC-01', '2024-03-01'),
    ('SENS-TRAF-02',     'traffic_density',  'LOC-02', '2024-03-01'),
    ('SENS-TRAF-03',     'traffic_density',  'LOC-03', '2024-03-01'),
    ('SENS-TRAF-04',     'traffic_density',  'LOC-06', '2024-03-15'),
    ('SENS-TRAF-05',     'traffic_density',  'LOC-07', '2024-03-15'),
    -- Bruit
    ('SENS-NOISE-01',    'noise_level',      'LOC-01', '2024-04-01'),
    ('SENS-NOISE-02',    'noise_level',      'LOC-02', '2024-04-01'),
    ('SENS-NOISE-03',    'noise_level',      'LOC-06', '2024-04-01'),
    -- Temperature
    ('SENS-TEMP-01',     'temperature',      'LOC-01', '2024-01-15'),
    ('SENS-TEMP-02',     'temperature',      'LOC-03', '2024-01-15'),
    ('SENS-TEMP-03',     'temperature',      'LOC-04', '2024-02-01'),
    ('SENS-TEMP-04',     'temperature',      'LOC-07', '2024-02-01'),
    ('SENS-TEMP-05',     'temperature',      'LOC-08', '2024-02-01')
ON CONFLICT (sensor_id) DO NOTHING;
