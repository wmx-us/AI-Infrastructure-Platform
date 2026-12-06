-- Migration 0001 Down: Revert core Phase 1 durable runtime tables
-- Reference: docs/adr/0003-phase1-postgres-schema-and-lease-state-machine.md

BEGIN;

ALTER TABLE IF EXISTS runs DROP CONSTRAINT IF EXISTS fk_runs_forked_checkpoint;

DROP TABLE IF EXISTS checkpoints;
DROP TABLE IF EXISTS events;
DROP TABLE IF EXISTS runs;

COMMIT;
