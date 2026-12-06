-- Migration 0002 Down: Drop tool call start/completion unique partial indexes
-- Reference: docs/adr/0005-atomic-tool-claim-lease-cancel-and-boundary-sanitization.md

BEGIN;

DROP INDEX IF EXISTS uq_events_run_tool_completed;
DROP INDEX IF EXISTS uq_events_run_tool_started;

COMMIT;
