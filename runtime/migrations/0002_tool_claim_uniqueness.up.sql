-- Migration 0002: Enforce per-run idempotency_key uniqueness for tool call start and completion
-- Reference: docs/adr/0005-atomic-tool-claim-lease-cancel-and-boundary-sanitization.md

BEGIN;

CREATE UNIQUE INDEX IF NOT EXISTS uq_events_run_tool_started
    ON events (run_id, idempotency_key)
    WHERE event_type = 'tool_call_started' AND idempotency_key IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS uq_events_run_tool_completed
    ON events (run_id, idempotency_key)
    WHERE event_type = 'tool_call_completed' AND idempotency_key IS NOT NULL;

COMMIT;
