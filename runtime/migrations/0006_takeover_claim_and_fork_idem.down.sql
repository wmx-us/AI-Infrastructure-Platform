-- Migration 0006 Down: Revert takeover claim index and fork_source_step_name
-- Reference: docs/adr/0010-hardening-recovery-auth-precision-and-eval-parity.md

DROP INDEX IF EXISTS uq_events_run_takeover_claim;

UPDATE events
SET event_type = 'tool_call_reconciling',
    payload = jsonb_set(
        COALESCE(payload, '{}'::jsonb),
        '{_downgraded_event_type}',
        '"tool_takeover_claimed"'::jsonb,
        true
    )
WHERE event_type = 'tool_takeover_claimed';

ALTER TABLE IF EXISTS events
    DROP CONSTRAINT IF EXISTS events_event_type_check;

ALTER TABLE IF EXISTS events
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

ALTER TABLE IF EXISTS runs
    DROP COLUMN IF EXISTS fork_source_step_name;
