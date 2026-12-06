-- Migration 0006: Add atomic takeover recovery claim event and fork_source_step_name
-- Reference: docs/adr/0010-hardening-recovery-auth-precision-and-eval-parity.md

ALTER TABLE runs
    ADD COLUMN IF NOT EXISTS fork_source_step_name TEXT;

ALTER TABLE events
    DROP CONSTRAINT IF EXISTS events_event_type_check;

ALTER TABLE events
    ADD CONSTRAINT events_event_type_check CHECK (
        event_type IN (
            'run_queued',
            'lease_acquired',
            'lease_renewed',
            'step_started',
            'llm_call_started',
            'llm_call_completed',
            'llm_call_retrying',
            'tool_call_started',
            'tool_takeover_claimed',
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
    );

CREATE UNIQUE INDEX IF NOT EXISTS uq_events_run_takeover_claim
    ON events (run_id, idempotency_key, fencing_token)
    WHERE event_type = 'tool_takeover_claimed' AND idempotency_key IS NOT NULL;

UPDATE events
SET event_type = 'tool_takeover_claimed',
    payload = payload - '_downgraded_event_type'
WHERE event_type = 'tool_call_reconciling'
  AND payload ? '_downgraded_event_type';
