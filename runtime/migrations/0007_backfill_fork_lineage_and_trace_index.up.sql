-- Migration 0007: Backfill pre-0006 fork source steps, inherited tool keys, and trace lookup index
-- Reference: docs/adr/0011-phase-1-to-3-functional-review-remediation.md

UPDATE runs r
SET fork_source_step_name = c.step_name
FROM checkpoints c
WHERE r.forked_from_checkpoint_id = c.id
  AND (r.fork_source_step_name IS NULL OR r.fork_source_step_name = '');

-- Backfill _inherited_tool_keys for legacy continue_same_operation forks missing inherited metadata.
WITH RECURSIVE fork_chain AS (
    SELECT
        r.id,
        r.parent_run_id,
        r.fork_side_effect_mode,
        r.fork_overrides,
        CASE
            WHEN r.parent_run_id IS NULL OR r.fork_side_effect_mode = 'new_operation'
                THEN r.id::text || ':tool_step'
            ELSE COALESCE(
                (SELECT e.idempotency_key
                 FROM events e
                 WHERE e.run_id = r.parent_run_id
                   AND e.event_type = 'tool_call_started'
                   AND e.step_name = 'tool_step'
                   AND e.idempotency_key IS NOT NULL
                 ORDER BY e.seq ASC
                 LIMIT 1),
                r.parent_run_id::text || ':tool_step'
            )
        END AS effective_tool_key
    FROM runs r
    WHERE r.parent_run_id IS NULL OR r.fork_side_effect_mode = 'new_operation'
       OR NOT EXISTS (SELECT 1 FROM runs p WHERE p.id = r.parent_run_id AND p.parent_run_id IS NOT NULL)
    UNION ALL
    SELECT
        c.id,
        c.parent_run_id,
        c.fork_side_effect_mode,
        c.fork_overrides,
        CASE
            WHEN c.fork_side_effect_mode = 'new_operation' THEN c.id::text || ':tool_step'
            ELSE fc.effective_tool_key
        END AS effective_tool_key
    FROM runs c
    JOIN fork_chain fc ON c.parent_run_id = fc.id
)
UPDATE runs r
SET fork_overrides = jsonb_set(
    COALESCE(r.fork_overrides, '{}'::jsonb),
    '{_inherited_tool_keys}',
    jsonb_build_object('tool_step', fc.effective_tool_key),
    true
)
FROM fork_chain fc
WHERE r.id = fc.id
  AND r.parent_run_id IS NOT NULL
  AND r.fork_side_effect_mode = 'continue_same_operation'
  AND NOT (COALESCE(r.fork_overrides, '{}'::jsonb) ? '_inherited_tool_keys');

CREATE INDEX IF NOT EXISTS idx_runs_tenant_trace
    ON runs (tenant_id, trace_id, created_at DESC);
