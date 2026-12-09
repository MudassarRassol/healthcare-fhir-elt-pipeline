CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.patient (
    resource_id TEXT PRIMARY KEY,
    payload JSONB NOT NULL,
    source_file TEXT,
    ingested_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS raw.encounter (
    resource_id TEXT PRIMARY KEY,
    payload JSONB NOT NULL,
    source_file TEXT,
    ingested_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS raw.condition (
    resource_id TEXT PRIMARY KEY,
    payload JSONB NOT NULL,
    source_file TEXT,
    ingested_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);
