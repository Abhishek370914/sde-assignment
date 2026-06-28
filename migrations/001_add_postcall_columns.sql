-- Migration 001: Add post-call processing columns
-- Supports: priority routing, audit trail, budget tracking, recording status
--
-- Run with:
--   psql $DATABASE_URL -f migrations/001_add_postcall_columns.sql

BEGIN;

-- ── interactions table changes ────────────────────────────────────────────────

-- Priority assigned at call-end time by keyword classifier
ALTER TABLE interactions
    ADD COLUMN IF NOT EXISTS processing_priority VARCHAR(20)
        DEFAULT 'urgent'
        CHECK (processing_priority IN ('urgent', 'deferrable'));

-- Which Celery queue this interaction was routed to
ALTER TABLE interactions
    ADD COLUMN IF NOT EXISTS processing_queue VARCHAR(50);

-- Full audit trail of every processing stage
-- Structure: [{"stage": "enqueued", "ts": "...", "data": {...}}, ...]
ALTER TABLE interactions
    ADD COLUMN IF NOT EXISTS processing_audit JSONB DEFAULT '[]'::jsonb;

-- Recording pipeline status — replaces silent None return
ALTER TABLE interactions
    ADD COLUMN IF NOT EXISTS recording_status VARCHAR(20)
        DEFAULT 'pending'
        CHECK (recording_status IN ('pending', 'uploaded', 'failed', 'not_available'));

ALTER TABLE interactions
    ADD COLUMN IF NOT EXISTS recording_attempts INT DEFAULT 0;

ALTER TABLE interactions
    ADD COLUMN IF NOT EXISTS recording_failure_reason VARCHAR(100);

-- LLM token usage — source of truth for billing per interaction
ALTER TABLE interactions
    ADD COLUMN IF NOT EXISTS llm_tokens_used INT DEFAULT 0;

ALTER TABLE interactions
    ADD COLUMN IF NOT EXISTS llm_latency_ms FLOAT;

ALTER TABLE interactions
    ADD COLUMN IF NOT EXISTS llm_model VARCHAR(50);

-- ── customer_budgets table (NEW) ──────────────────────────────────────────────
-- Stores per-customer token budget configuration.
-- Updated at runtime via budget_manager.set_customer_budget()
-- without requiring a deployment.

CREATE TABLE IF NOT EXISTS customer_budgets (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id     UUID NOT NULL UNIQUE,
    tpm_allocated   INT NOT NULL DEFAULT 9000,   -- tokens per minute
    burst_enabled   BOOLEAN DEFAULT TRUE,
    notes           TEXT,
    created_at      TIMESTAMPTZ DEFAULT NOW(),
    updated_at      TIMESTAMPTZ DEFAULT NOW()
);

-- ── llm_usage_log table (NEW) ─────────────────────────────────────────────────
-- Per-interaction token usage log.
-- Answers: "how many tokens did Customer X use this hour?"
-- Required for billing and budget enforcement audit.

CREATE TABLE IF NOT EXISTS llm_usage_log (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    interaction_id  UUID NOT NULL REFERENCES interactions(id),
    customer_id     UUID NOT NULL,
    campaign_id     UUID NOT NULL,
    tokens_used     INT NOT NULL,
    model           VARCHAR(50),
    drew_from_burst BOOLEAN DEFAULT FALSE,
    burst_tokens    INT DEFAULT 0,
    logged_at       TIMESTAMPTZ DEFAULT NOW()
);

-- Index for per-customer hourly queries
CREATE INDEX IF NOT EXISTS idx_llm_usage_customer_time
    ON llm_usage_log(customer_id, logged_at DESC);

CREATE INDEX IF NOT EXISTS idx_llm_usage_campaign
    ON llm_usage_log(campaign_id, logged_at DESC);

-- ── recording_retry_log table (NEW) ──────────────────────────────────────────
-- Every recording poll attempt is logged here.
-- Answers: "why is there no recording for interaction X?"

CREATE TABLE IF NOT EXISTS recording_retry_log (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    interaction_id  UUID NOT NULL REFERENCES interactions(id),
    call_sid        VARCHAR(255),
    attempt_number  INT NOT NULL,
    status          VARCHAR(20)
        CHECK (status IN ('pending', 'success', 'failed', 'not_ready')),
    error_message   TEXT,
    attempted_at    TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_recording_retry_interaction
    ON recording_retry_log(interaction_id, attempted_at DESC);

-- ── indexes for common query patterns ────────────────────────────────────────

CREATE INDEX IF NOT EXISTS idx_interactions_priority
    ON interactions(processing_priority, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_interactions_recording_status
    ON interactions(recording_status)
    WHERE recording_status IN ('pending', 'failed');

COMMIT;