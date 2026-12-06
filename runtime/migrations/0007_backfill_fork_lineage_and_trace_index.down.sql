-- Migration 0007 Down: Drop trace lookup index
-- Reference: docs/adr/0011-phase-1-to-3-functional-review-remediation.md

DROP INDEX IF EXISTS idx_runs_tenant_trace;
