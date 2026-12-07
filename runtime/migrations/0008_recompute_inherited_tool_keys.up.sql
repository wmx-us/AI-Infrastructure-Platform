-- Migration 0008: Recompute _inherited_tool_keys across legacy 0005/0006 multi-generation forks
-- Reference: docs/adr/0012-recheck-fixes-in-flight-keys-provenance-concurrency-and-parity.md

-- Remove any stale inherited map from root or new_operation runs so they establish their own lineage root.
UPDATE runs
SET fork_overrides = COALESCE(fork_overrides, '{}'::jsonb) - '_inherited_tool_keys'
WHERE (parent_run_id IS NULL OR fork_side_effect_mode = 'new_operation')
  AND COALESCE(fork_overrides, '{}'::jsonb) ? '_inherited_tool_keys';

-- Recompute true effective_tool_key for every run, honoring already-started tool_call_started events
-- and isolating new_operation branches from ancestor keys.
WITH RECURSIVE fork_chain AS (
    SELECT
        r.id,
        r.parent_run_id,
        r.fork_side_effect_mode,
        COALESCE(
            (SELECT e.idempotency_key
             FROM events e
             WHERE e.run_id = r.id
               AND e.event_type = 'tool_call_started'
               AND e.step_name = 'tool_step'
               AND e.idempotency_key IS NOT NULL
             ORDER BY e.seq ASC
             LIMIT 1),
            r.id::text || ':tool_step'
        ) AS effective_tool_key
    FROM runs r
    WHERE r.parent_run_id IS NULL OR r.fork_side_effect_mode = 'new_operation'
    UNION ALL
    SELECT
        c.id,
        c.parent_run_id,
        c.fork_side_effect_mode,
        COALESCE(
            (SELECT e.idempotency_key
             FROM events e
             WHERE e.run_id = c.id
               AND e.event_type = 'tool_call_started'
               AND e.step_name = 'tool_step'
               AND e.idempotency_key IS NOT NULL
             ORDER BY e.seq ASC
             LIMIT 1),
            fc.effective_tool_key
        ) AS effective_tool_key
    FROM runs c
    JOIN fork_chain fc ON c.parent_run_id = fc.id
    WHERE c.fork_side_effect_mode = 'continue_same_operation'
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
  AND r.fork_side_effect_mode = 'continue_same_operation';
