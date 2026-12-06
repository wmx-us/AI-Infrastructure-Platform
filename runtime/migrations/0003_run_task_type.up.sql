-- Migration 0003: Add task_type column for worker dispatch isolation
-- Reference: docs/adr/0007-isolated-pg-tests-incremental-migrations-and-concurrency-fixes.md

BEGIN;

ALTER TABLE runs
    ADD COLUMN IF NOT EXISTS task_type TEXT NOT NULL DEFAULT 'default';

DROP INDEX IF EXISTS idx_runs_schedulable;

CREATE INDEX idx_runs_schedulable
    ON runs (task_type, status, lease_expires_at, created_at)
    WHERE status IN ('queued', 'running');

COMMIT;
