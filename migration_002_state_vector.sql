-- Migration 002: Add state_vector column to tick_logs
-- Run against the main Xybernetex Postgres database

ALTER TABLE tick_logs
    ADD COLUMN IF NOT EXISTS state_vector jsonb;

CREATE INDEX IF NOT EXISTS idx_tick_logs_state_vector
    ON tick_logs USING gin (state_vector)
    WHERE state_vector IS NOT NULL;
