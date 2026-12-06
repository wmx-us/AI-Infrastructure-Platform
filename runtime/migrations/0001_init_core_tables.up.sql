-- Migration 0001: Initialize core Phase 1 durable runtime tables
-- Reference: docs/adr/0003-phase1-postgres-schema-and-lease-state-machine.md

BEGIN;

CREATE TABLE runs (
    id                          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id                   TEXT NOT NULL,
    thread_id                   TEXT NOT NULL,
    trace_id                    TEXT NOT NULL,
    idempotency_key             TEXT,
    status                      TEXT NOT NULL CHECK (
                                    status IN (
                                        'queued',
                                        'running',
                                        'waiting_approval',
                                        'needs_reconciliation',
                                        'completed',
                                        'failed',
                                        'cancelled'
                                    )
                                ),
    lease_owner                 TEXT,
    lease_expires_at            TIMESTAMPTZ,
    fencing_token               BIGINT NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
    last_event_seq              BIGINT NOT NULL DEFAULT 0 CHECK (last_event_seq >= 0),
    parent_run_id               UUID REFERENCES runs(id) ON DELETE SET NULL,
    forked_from_checkpoint_id   UUID,
    model_id                    TEXT,
    prompt_version              TEXT,
    pricing_version             TEXT,
    input_payload               JSONB NOT NULL DEFAULT '{}'::jsonb,
    output_payload              JSONB,
    error_message               TEXT,
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at                TIMESTAMPTZ
);

-- Prevent duplicate run submission per tenant when idempotency_key is supplied
CREATE UNIQUE INDEX idx_runs_tenant_idempotency
    ON runs (tenant_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

-- Fast worker polling for queued or lease-expired running tasks
CREATE INDEX idx_runs_schedulable
    ON runs (status, lease_expires_at, created_at)
    WHERE status IN ('queued', 'running');

-- Query lineage and trace correlation
CREATE INDEX idx_runs_tenant_thread ON runs (tenant_id, thread_id, created_at DESC);
CREATE INDEX idx_runs_trace_id ON runs (trace_id);
CREATE INDEX idx_runs_parent_run ON runs (parent_run_id) WHERE parent_run_id IS NOT NULL;

CREATE TABLE events (
    id                  BIGSERIAL PRIMARY KEY,
    run_id              UUID NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    seq                 BIGINT NOT NULL CHECK (seq > 0),
    event_type          TEXT NOT NULL CHECK (
                            event_type IN (
                                'run_queued',
                                'lease_acquired',
                                'lease_renewed',
                                'step_started',
                                'llm_call_started',
                                'llm_call_completed',
                                'llm_call_retrying',
                                'tool_call_started',
                                'tool_call_completed',
                                'tool_call_reconciling',
                                'tool_call_failed',
                                'checkpoint_saved',
                                'approval_requested',
                                'approval_resolved',
                                'run_needs_reconciliation',
                                'run_completed',
                                'run_failed',
                                'run_cancelled'
                            )
                        ),
    step_name           TEXT,
    worker_id           TEXT,
    fencing_token       BIGINT NOT NULL CHECK (fencing_token >= 0),
    idempotency_key     TEXT,
    tool_capability     TEXT CHECK (
                            tool_capability IS NULL
                            OR tool_capability IN ('idempotent', 'queryable', 'opaque')
                        ),
    payload             JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_events_run_seq UNIQUE (run_id, seq)
);

CREATE INDEX idx_events_run_type ON events (run_id, event_type, seq);
CREATE INDEX idx_events_run_idempotency
    ON events (run_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE TABLE checkpoints (
    id                      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id                  UUID NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    thread_id               TEXT NOT NULL,
    step_name               TEXT NOT NULL,
    covered_event_seq       BIGINT NOT NULL CHECK (covered_event_seq >= 0),
    state_snapshot          JSONB NOT NULL,
    pending_writes          JSONB NOT NULL DEFAULT '[]'::jsonb,
    parent_checkpoint_id    UUID REFERENCES checkpoints(id) ON DELETE SET NULL,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_checkpoints_run_seq UNIQUE (run_id, covered_event_seq)
);

CREATE INDEX idx_checkpoints_thread_created ON checkpoints (thread_id, created_at DESC);

ALTER TABLE runs
    ADD CONSTRAINT fk_runs_forked_checkpoint
    FOREIGN KEY (forked_from_checkpoint_id)
    REFERENCES checkpoints(id)
    ON DELETE SET NULL;

COMMIT;
