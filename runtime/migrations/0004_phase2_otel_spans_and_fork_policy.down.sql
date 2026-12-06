-- Migration 0004 Down: Remove Phase 2 OTel spans table and Fork policy columns
-- Reference: docs/adr/0008-phase2-observability-rbac-and-time-travel-fork.md

BEGIN;

DROP TABLE IF EXISTS spans;

ALTER TABLE IF EXISTS runs
    DROP COLUMN IF EXISTS fork_overrides,
    DROP COLUMN IF EXISTS fork_side_effect_mode;

COMMIT;
