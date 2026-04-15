-- Tick Ingestor Tables
-- Run once against the main Xybernetex Postgres database

-- ── tick_ingest_log ───────────────────────────────────────────────────────────
-- Tracks every S3 key processed. Primary deduplication mechanism.

CREATE TABLE IF NOT EXISTS tick_ingest_log (
    s3_key        text PRIMARY KEY,
    status        text NOT NULL DEFAULT 'ok',   -- 'ok' | 'error'
    error_message text,
    ingested_at   timestamp with time zone NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_tick_ingest_log_status
    ON tick_ingest_log (status);

CREATE INDEX IF NOT EXISTS idx_tick_ingest_log_ingested_at
    ON tick_ingest_log (ingested_at DESC);


-- ── tick_logs ─────────────────────────────────────────────────────────────────
-- One row per step tick. Full telemetry stored.

CREATE TABLE IF NOT EXISTS tick_logs (
    id                  bigserial PRIMARY KEY,
    s3_key              text NOT NULL,
    run_id              text NOT NULL,
    user_id             uuid,                   -- nullable: lookup may fail for local runs
    step                integer,
    tick_timestamp      timestamp with time zone,

    -- Action
    action_index        integer,
    action_name         text,

    -- RL signals
    state_signals       jsonb NOT NULL DEFAULT '{}',
    logits              jsonb NOT NULL DEFAULT '[]',

    -- Reward
    reward_step         double precision,
    reward_cumulative   double precision,
    reward_label        text,
    done                boolean,

    -- LLM interaction (full prompt + response stored)
    llm_prompt          text,
    llm_response        text,

    -- Cognitive stream
    cognitive_stream    jsonb NOT NULL DEFAULT '[]',

    -- Goal aspects snapshot
    aspects_before      jsonb NOT NULL DEFAULT '[]',
    aspects_after       jsonb NOT NULL DEFAULT '[]',

    -- Code execution result
    exec_success        boolean,
    exec_returncode     integer,
    exec_stdout         text,
    exec_stderr         text,

    -- Meta
    tick_type           text NOT NULL DEFAULT 'step',   -- 'step' | 'summary'
    ingested_at         timestamp with time zone NOT NULL DEFAULT now(),

    UNIQUE (run_id, step)
);

CREATE INDEX IF NOT EXISTS idx_tick_logs_run_id
    ON tick_logs (run_id);

CREATE INDEX IF NOT EXISTS idx_tick_logs_user_id
    ON tick_logs (user_id);

CREATE INDEX IF NOT EXISTS idx_tick_logs_ingested_at
    ON tick_logs (ingested_at DESC);

CREATE INDEX IF NOT EXISTS idx_tick_logs_action_name
    ON tick_logs (action_name);

CREATE INDEX IF NOT EXISTS idx_tick_logs_tick_type
    ON tick_logs (tick_type);


-- ── tick_artifacts ────────────────────────────────────────────────────────────
-- One row per step where an artifact was produced.

CREATE TABLE IF NOT EXISTS tick_artifacts (
    id               bigserial PRIMARY KEY,
    s3_key           text NOT NULL,
    run_id           text NOT NULL,
    user_id          uuid,
    step             integer,
    tick_timestamp   timestamp with time zone,

    artifact_type    text,
    artifact_title   text,
    content_preview  text,
    file_path        text,

    ingested_at      timestamp with time zone NOT NULL DEFAULT now(),

    UNIQUE (run_id, step)
);

CREATE INDEX IF NOT EXISTS idx_tick_artifacts_run_id
    ON tick_artifacts (run_id);

CREATE INDEX IF NOT EXISTS idx_tick_artifacts_user_id
    ON tick_artifacts (user_id);

CREATE INDEX IF NOT EXISTS idx_tick_artifacts_artifact_type
    ON tick_artifacts (artifact_type);

CREATE INDEX IF NOT EXISTS idx_tick_artifacts_ingested_at
    ON tick_artifacts (ingested_at DESC);
