
-- Migration: 001_initial_warehouse
-- Description: Initialize AMR warehouse schemas and tables.

-- Create schemas.
CREATE SCHEMA IF NOT EXISTS warehouse;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS ops;


-- =========================================================
-- GOLD TABLES
-- =========================================================

CREATE TABLE IF NOT EXISTS warehouse.gold_antibiotic_exposure_resistance
(
    anon_id                     TEXT,
    encounter_id                BIGINT,
    culture_order_id            BIGINT,
    prior_medication            TEXT,
    prior_antibiotic_class      TEXT,
    prior_antibiotic_subtype    TEXT,
    days_since_prior_medication INTEGER,
    exposure_timing             TEXT,
    organism                    TEXT,
    antibiotic                  TEXT,
    susceptibility              TEXT
);


CREATE TABLE IF NOT EXISTS warehouse.gold_antibiotic_susceptibility_trends
(
    anon_id            TEXT,
    encounter_id       BIGINT,
    culture_order_id   BIGINT,
    culture_time       TIMESTAMP,
    care_setting       TEXT,
    culture_type       TEXT,
    was_positive       BOOLEAN,
    organism           TEXT,
    antibiotic         TEXT,
    susceptibility     TEXT,
    culture_year       INTEGER,
    culture_month      INTEGER,
    culture_year_month TEXT
);


CREATE TABLE IF NOT EXISTS warehouse.gold_prior_infection_resistance
(
    anon_id                    TEXT,
    encounter_id               BIGINT,
    culture_order_id           BIGINT,
    prior_organism             TEXT,
    days_since_prior_infection INTEGER,
    organism                   TEXT,
    antibiotic                 TEXT,
    susceptibility             TEXT,
    culture_type               TEXT,
    care_setting               TEXT
);


CREATE TABLE IF NOT EXISTS warehouse.gold_procedure_susceptibility
(
    anon_id                    TEXT,
    encounter_id               BIGINT,
    culture_order_id           BIGINT,
    procedure_name             TEXT,
    days_since_prior_procedure INTEGER,
    organism                   TEXT,
    antibiotic                 TEXT,
    susceptibility             TEXT,
    culture_type               TEXT,
    care_setting               TEXT
);


CREATE TABLE IF NOT EXISTS warehouse.gold_resistance_history
(
    anon_id                         TEXT,
    encounter_id                    BIGINT,
    culture_order_id                BIGINT,
    culture_time                    TIMESTAMP,
    antibiotic                      TEXT,
    resistance_to_culture_days      INTEGER,
    organism                        TEXT,
    resistance_interval_year_bucket TEXT
);


-- =========================================================
-- OPERATIONAL TABLES
-- =========================================================

CREATE TABLE IF NOT EXISTS ops.warehouse_load_audit
(
    load_id        UUID PRIMARY KEY,
    target_schema  TEXT NOT NULL,
    target_table   TEXT NOT NULL,
    staging_schema TEXT,
    staging_table  TEXT,
    source_path    TEXT,
    source_rows    BIGINT,
    staged_rows    BIGINT,
    target_rows    BIGINT,
    status         TEXT NOT NULL
        CONSTRAINT warehouse_load_audit_status_check
        CHECK (status IN ('started', 'success', 'failed')),
    started_at     TIMESTAMP WITH TIME ZONE DEFAULT NOW() NOT NULL,
    completed_at   TIMESTAMP WITH TIME ZONE,
    error_message  TEXT
);
