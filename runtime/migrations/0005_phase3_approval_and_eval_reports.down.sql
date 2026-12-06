-- Migration 0005 Down: Drop eval_reports table and approval resolution unique index
-- Reference: docs/adr/0009-phase3-fault-injection-gateway-and-eval-pipeline.md

BEGIN;

DROP TABLE IF EXISTS eval_reports;
DROP INDEX IF EXISTS uq_events_run_approval_resolved;

COMMIT;
