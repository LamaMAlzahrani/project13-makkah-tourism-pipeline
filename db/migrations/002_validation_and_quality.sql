-- =====================================================================
-- Migration 002: validation layer + data quality checks. Safe to re-run.
--   docker exec -i p13_db psql -U p13 -d makkah_tourism < db\migrations\002_validation_and_quality.sql
-- =====================================================================

-- Records refused by a validation schema (validation/schemas.py). They never
-- reach Silver; the original response stays in Bronze for audit.
CREATE TABLE IF NOT EXISTS ops.rejected_record (
    rejected_id  BIGSERIAL PRIMARY KEY,
    run_id       BIGINT REFERENCES ops.ingestion_run (run_id),
    response_id  BIGINT REFERENCES bronze.raw_api_response (response_id),
    source       TEXT        NOT NULL,
    item_key     TEXT        NOT NULL,          -- which element of the response / stream
    error        TEXT        NOT NULL,          -- exact validation message
    raw          JSONB,                         -- the refused element as received
    rejected_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_rejected_response_item
    ON ops.rejected_record (response_id, item_key) WHERE response_id IS NOT NULL;

-- A Bronze response is transformed only after it has been validated.
ALTER TABLE bronze.raw_api_response ADD COLUMN IF NOT EXISTS validated_at TIMESTAMPTZ;

-- Results of the periodic data quality checks (quality/run_checks.py).
CREATE TABLE IF NOT EXISTS ops.quality_check_result (
    result_id   BIGSERIAL PRIMARY KEY,
    run_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    check_name  TEXT    NOT NULL,
    layer       TEXT    NOT NULL,               -- bronze / silver / gold / ops
    severity    TEXT    NOT NULL CHECK (severity IN ('error', 'warning')),
    passed      BOOLEAN NOT NULL,
    observed    NUMERIC,                        -- measured value
    threshold   TEXT,                           -- rule, in words
    detail      TEXT
);
CREATE INDEX IF NOT EXISTS ix_quality_name_time ON ops.quality_check_result (check_name, run_at DESC);

-- Latest result of every check (dashboard card).
CREATE OR REPLACE VIEW gold.latest_quality_checks AS
SELECT DISTINCT ON (check_name)
       check_name, layer, severity, passed, observed, threshold, detail, run_at
FROM ops.quality_check_result
ORDER BY check_name, run_at DESC;
