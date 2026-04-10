-- =============================================================================
-- 01-extension.sql
-- Activation de l'extension TimescaleDB
-- DOIT etre execute en premier avant tout create_hypertable
-- =============================================================================

CREATE EXTENSION IF NOT EXISTS timescaledb;
