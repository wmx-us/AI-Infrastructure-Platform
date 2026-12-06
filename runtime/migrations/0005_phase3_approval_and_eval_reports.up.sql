-- Migration 0005: Enforce idempotent approval resolution and add eval_reports table
-- Reference: docs/adr/0009-phase3-fault-injection-gateway-and-eval-pipeline.md

BEGIN;

CREATE UNIQUE INDEX IF NOT EXISTS uq_events_run_approval_resolved
    ON events (run_id, idempotency_key)
    WHERE event_type = 'approval_resolved' AND idempotency_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS eval_reports (
    id                 UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id          TEXT NOT NULL,
    dataset_version    TEXT NOT NULL,
    comparison_mode    TEXT NOT NULL CHECK (comparison_mode IN ('fork_aligned', 'full_run_paired')),
    base_label         TEXT NOT NULL,
    compare_label      TEXT NOT NULL,
    base_model_id      TEXT,
    compare_model_id   TEXT,
    base_prompt_ver    TEXT,
    compare_prompt_ver TEXT,
    pricing_version    TEXT,
    case_count         INT NOT NULL CHECK (case_count >= 0),
    base_accuracy      DOUBLE PRECISION NOT NULL,
    compare_accuracy   DOUBLE PRECISION NOT NULL,
    summary_payload    JSONB NOT NULL,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_eval_reports_tenant_created
    ON eval_reports (tenant_id, created_at DESC);

COMMIT;
