-- Migration 0010: Clear _inherited_tool_keys when a run or any ancestor in its
-- continue_same_operation chain has ambiguous/conflicting tool_step keys (ADR-0015).

WITH RECURSIVE run_amb AS (
    SELECT
        r.id,
        r.parent_run_id,
        r.fork_side_effect_mode,
        (
            (SELECT COUNT(DISTINCT e.idempotency_key)
             FROM events e
             WHERE e.run_id = r.id
               AND e.event_type = 'tool_call_completed'
               AND e.step_name = 'tool_step'
               AND e.idempotency_key IS NOT NULL
               AND e.idempotency_key <> '') > 1
            OR (
                NOT EXISTS (
                    SELECT 1 FROM events e
                    WHERE e.run_id = r.id
                      AND e.event_type = 'tool_call_completed'
                      AND e.step_name = 'tool_step'
                      AND e.idempotency_key IS NOT NULL
                      AND e.idempotency_key <> ''
                )
                AND (SELECT COUNT(DISTINCT e.idempotency_key)
                     FROM events e
                     WHERE e.run_id = r.id
                       AND e.event_type = 'tool_call_started'
                       AND e.step_name = 'tool_step'
                       AND e.idempotency_key IS NOT NULL
                       AND e.idempotency_key <> '') > 1
            )
        ) AS is_ambiguous,
        COALESCE(
            (SELECT CASE WHEN COUNT(DISTINCT e.idempotency_key) = 1 THEN MIN(e.idempotency_key) ELSE NULL END
             FROM events e
             WHERE e.run_id = r.id
               AND e.event_type = 'tool_call_completed'
               AND e.step_name = 'tool_step'
               AND e.idempotency_key IS NOT NULL
               AND e.idempotency_key <> ''),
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
        (
            ra.is_ambiguous
            OR (SELECT COUNT(DISTINCT e.idempotency_key)
                FROM events e
                WHERE e.run_id = c.id
                  AND e.event_type = 'tool_call_completed'
                  AND e.step_name = 'tool_step'
                  AND e.idempotency_key IS NOT NULL
                  AND e.idempotency_key <> '') > 1
            OR (
                NOT EXISTS (
                    SELECT 1 FROM events e
                    WHERE e.run_id = c.id
                      AND e.event_type = 'tool_call_completed'
                      AND e.step_name = 'tool_step'
                      AND e.idempotency_key IS NOT NULL
                      AND e.idempotency_key <> ''
                )
                AND (SELECT COUNT(DISTINCT e.idempotency_key)
                     FROM events e
                     WHERE e.run_id = c.id
                       AND e.event_type = 'tool_call_started'
                       AND e.step_name = 'tool_step'
                       AND e.idempotency_key IS NOT NULL
                       AND e.idempotency_key <> '') > 1
            )
        ) AS is_ambiguous,
        COALESCE(
            (SELECT CASE WHEN COUNT(DISTINCT e.idempotency_key) = 1 THEN MIN(e.idempotency_key) ELSE NULL END
             FROM events e
             WHERE e.run_id = c.id
               AND e.event_type = 'tool_call_completed'
               AND e.step_name = 'tool_step'
               AND e.idempotency_key IS NOT NULL
               AND e.idempotency_key <> ''),
            (SELECT CASE WHEN COUNT(DISTINCT e.idempotency_key) = 1 THEN MIN(e.idempotency_key) ELSE NULL END
             FROM events e
             WHERE e.run_id = c.id
               AND e.event_type = 'tool_call_started'
               AND e.step_name = 'tool_step'
               AND e.idempotency_key IS NOT NULL
               AND e.idempotency_key <> ''),
            ra.effective_tool_key
        ) AS effective_tool_key
    FROM runs c
    JOIN run_amb ra ON c.parent_run_id = ra.id
    WHERE c.fork_side_effect_mode = 'continue_same_operation'
)
UPDATE runs r
SET fork_overrides = CASE
    WHEN ra.is_ambiguous THEN (COALESCE(r.fork_overrides, '{}'::jsonb) - '_inherited_tool_keys') || '{"_ambiguous_tool_keys":true}'::jsonb
    ELSE jsonb_set(COALESCE(r.fork_overrides, '{}'::jsonb) - '_ambiguous_tool_keys', '{_inherited_tool_keys}', jsonb_build_object('tool_step', ra.effective_tool_key), true)
END
FROM run_amb ra
WHERE r.id = ra.id
  AND (ra.is_ambiguous OR (r.parent_run_id IS NOT NULL AND r.fork_side_effect_mode = 'continue_same_operation'));
