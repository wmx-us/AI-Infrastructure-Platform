-- Migration 0004: Add Phase 2 OTel GenAI spans table and Fork policy columns
-- Reference: docs/adr/0008-phase2-observability-rbac-and-time-travel-fork.md

BEGIN;

ALTER TABLE runs
    ADD COLUMN IF NOT EXISTS fork_side_effect_mode TEXT NOT NULL DEFAULT 'new_operation'
        CHECK (fork_side_effect_mode IN ('new_operation', 'continue_same_operation')),
    ADD COLUMN IF NOT EXISTS fork_overrides JSONB NOT NULL DEFAULT '{}'::jsonb;

CREATE TABLE IF NOT EXISTS spans (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id          UUID NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    tenant_id       TEXT NOT NULL,
    trace_id        TEXT NOT NULL,
    span_id         TEXT NOT NULL,
    parent_span_id  TEXT,
    name            TEXT NOT NULL,
    span_kind       TEXT NOT NULL CHECK (span_kind IN ('run', 'step', 'llm', 'tool', 'checkpoint')),
    step_name       TEXT,
    status          TEXT NOT NULL CHECK (status IN ('ok', 'error')),
    gen_ai_system   TEXT,
    model_id        TEXT,
    prompt_version  TEXT,
    pricing_version TEXT,
    input_tokens    BIGINT NOT NULL DEFAULT 0 CHECK (input_tokens >= 0),
    output_tokens   BIGINT NOT NULL DEFAULT 0 CHECK (output_tokens >= 0),
    cost_micros     BIGINT NOT NULL DEFAULT 0 CHECK (cost_micros >= 0),
    error_message   TEXT,
    attributes      JSONB NOT NULL DEFAULT '{}'::jsonb,
    started_at      TIMESTAMPTZ NOT NULL,
    ended_at        TIMESTAMPTZ NOT NULL,
    duration_ms     BIGINT NOT NULL DEFAULT 0 CHECK (duration_ms >= 0),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_spans_run_span_id UNIQUE (run_id, span_id)
);

CREATE INDEX IF NOT EXISTS idx_spans_run_started ON spans (run_id, started_at ASC);
CREATE INDEX IF NOT EXISTS idx_spans_tenant_trace ON spans (tenant_id, trace_id);

COMMIT;
