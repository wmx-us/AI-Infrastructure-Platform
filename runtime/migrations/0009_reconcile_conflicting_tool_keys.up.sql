-- Migration 0009: Align _inherited_tool_keys with confirmed tool_call_completed operations (ADR-0013)
-- Prioritizes confirmed tool_call_completed idempotency keys over conflicting earlier tool_call_started
-- intents, and requires unique unambiguous started intents before inheriting.

UPDATE runs
SET fork_overrides = COALESCE(fork_overrides, '{}'::jsonb) - '_inherited_tool_keys'
WHERE (parent_run_id IS NULL OR fork_side_effect_mode = 'new_operation')
  AND COALESCE(fork_overrides, '{}'::jsonb) ? '_inherited_tool_keys';

WITH RECURSIVE fork_chain AS (
    SELECT
        r.id,
        r.parent_run_id,
        r.fork_side_effect_mode,
        COALESCE(
            (SELECT e.idempotency_key
             FROM events e
             WHERE e.run_id = r.id
               AND e.event_type = 'tool_call_completed'
               AND e.step_name = 'tool_step'
               AND e.idempotency_key IS NOT NULL
               AND e.idempotency_key <> ''
             ORDER BY e.seq DESC
             LIMIT 1),
            (SELECT CASE WHEN COUNT(DISTINCT e.idempotency_key) = 1 THEN MIN(e.idempotency_key) ELSE NULL END
             FROM events e
             WHERE e.run_id = r.id
               AND e.event_type = 'tool_call_started'
               AND e.step_name = 'tool_step'
               AND e.idempotency_key IS NOT NULL
               AND e.idempotency_key <> ''),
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
               AND e.event_type = 'tool_call_completed'
               AND e.step_name = 'tool_step'
               AND e.idempotency_key IS NOT NULL
               AND e.idempotency_key <> ''
             ORDER BY e.seq DESC
             LIMIT 1),
            (SELECT CASE WHEN COUNT(DISTINCT e.idempotency_key) = 1 THEN MIN(e.idempotency_key) ELSE NULL END
             FROM events e
             WHERE e.run_id = c.id
               AND e.event_type = 'tool_call_started'
               AND e.step_name = 'tool_step'
               AND e.idempotency_key IS NOT NULL
               AND e.idempotency_key <> ''),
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
