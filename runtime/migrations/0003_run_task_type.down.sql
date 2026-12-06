-- Migration 0003 Down: Remove task_type column and restore schedulable index
-- Reference: docs/adr/0007-isolated-pg-tests-incremental-migrations-and-concurrency-fixes.md

BEGIN;

DROP INDEX IF EXISTS idx_runs_schedulable;

ALTER TABLE IF EXISTS runs
    DROP COLUMN IF EXISTS task_type;

CREATE INDEX IF NOT EXISTS idx_runs_schedulable
    ON runs (status, lease_expires_at, created_at)
    WHERE status IN ('queued', 'running');

COMMIT;
