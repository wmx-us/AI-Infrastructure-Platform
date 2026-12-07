import json
import re
import urllib.request
from typing import Any, Protocol

from .models import EvalCase, RunTraceSample

_REDACTED_BEARER_RE = re.compile(r"(?i)\bbearer\s+\[REDACTED\]")


class LLMJudge(Protocol):
    def score(self, case: EvalCase, sample: RunTraceSample) -> tuple[float, str]:
        ...


def find_forbidden_substrings(case: EvalCase, sample: RunTraceSample) -> list[str]:
    """Scans output, events, and spans for case-defined forbidden secret substrings,
    neutralizing already-sanitized placeholders such as 'Bearer [REDACTED]'."""
    if not case.forbidden_substrings:
        return []
    serialized = json.dumps(
        {"output": sample.output, "events": sample.events, "spans": sample.spans},
        ensure_ascii=False,
    )
    normalized = _REDACTED_BEARER_RE.sub("[REDACTED_BEARER]", serialized)
    return [forbidden for forbidden in case.forbidden_substrings if forbidden in normalized]


def _sanitize_judge_value(val: Any) -> Any:
    if val is None or isinstance(val, (bool, int, float)):
        return val
    if isinstance(val, str):
        return _REDACTED_BEARER_RE.sub("[REDACTED_BEARER]", val)
    if isinstance(val, list):
        return [_sanitize_judge_value(item) for item in val]
    if isinstance(val, dict):
        # Drop nested arbitrary free-form objects/secrets; keep allowlisted safe scalar attributes only.
        safe_nested_keys = ("ticket_id", "order_id", "summary", "content", "approval_decision", "decision", "status")
        return {k: _sanitize_judge_value(val[k]) for k in safe_nested_keys if k in val}
    return str(val)


def build_sanitized_judge_output(case: EvalCase, sample: RunTraceSample) -> dict[str, object]:
    """Restricts outbound judge output payload to expected/allowlisted case fields only,
    and scrubs nested maps recursively."""
    allowed_keys = list(dict.fromkeys([*case.required_keys, *case.exact_int_checks.keys()]))
    return {k: _sanitize_judge_value(sample.output[k]) for k in allowed_keys if k in sample.output}


def evaluate_deterministic(case: EvalCase, sample: RunTraceSample) -> tuple[bool, list[str]]:
    failures: list[str] = []

    if sample.status != case.expected_status:
        failures.append(f"expected status={case.expected_status}, got {sample.status}")

    non_queued_events = [ev for ev in sample.events if str(ev.get("EventType", "")) not in ("", "run_queued")]
    if case.expected_status != "queued" and not non_queued_events:
        failures.append("missing execution event evidence beyond run_queued for non-queued run")
    if case.expected_status == "completed":
        work_spans = [
            sp for sp in sample.spans
            if (sp.get("SpanKind") or sp.get("span_kind")) not in ("run", "checkpoint")
        ]
        if not work_spans:
            failures.append("missing non-root work span evidence (llm/tool) for completed run")

    for req_key in case.required_keys:
        if req_key not in sample.output or sample.output[req_key] in (None, ""):
            failures.append(f"missing required output key {req_key!r}")

    for int_key, expected_val in case.exact_int_checks.items():
        actual_val = sample.output.get(int_key)
        if actual_val != expected_val:
            failures.append(f"exact int mismatch for {int_key}: expected {expected_val}, got {actual_val!r}")

    # Track per-type, causal ordering, receipts, retries, and step uniqueness across events.
    completed_by_key: dict[str, int] = {}
    completed_by_step: dict[str, int] = {}
    started_keys: set[str] = set()
    completed_ticket_receipts: list[str] = []
    retrying_payloads: list[dict[str, Any]] = []
    tool_failed_payloads: list[dict[str, Any]] = []
    event_types: set[str] = set()
    has_approval_req = False
    approval_decisions: list[tuple[int, str]] = []
    tool_events_indices: list[int] = []
    run_completed_indices: list[int] = []

    for idx, ev in enumerate(sample.events):
        ev_type = str(ev.get("EventType", ""))
        event_types.add(ev_type)
        payload = ev.get("Payload") or {}
        if ev_type == "tool_call_started":
            tool_events_indices.append(idx)
            if ev.get("IdempotencyKey"):
                started_keys.add(str(ev["IdempotencyKey"]))
        elif ev_type == "tool_call_completed":
            tool_events_indices.append(idx)
            k = str(ev.get("IdempotencyKey", ""))
            completed_by_key[k] = completed_by_key.get(k, 0) + 1
            step = str(ev.get("StepName", "")).strip()
            if step:
                completed_by_step[step] = completed_by_step.get(step, 0) + 1
            if isinstance(payload, dict):
                rec = payload.get("receipt")
                if isinstance(rec, dict) and rec.get("ticket_id") not in (None, ""):
                    completed_ticket_receipts.append(str(rec["ticket_id"]))
        elif ev_type == "llm_call_retrying":
            if isinstance(payload, dict):
                retrying_payloads.append(payload)
        elif ev_type == "tool_call_failed":
            if isinstance(payload, dict):
                tool_failed_payloads.append(payload)
        elif ev_type == "run_completed":
            run_completed_indices.append(idx)
        elif ev_type == "approval_requested":
            has_approval_req = True
        elif ev_type == "approval_resolved":
            if isinstance(payload, dict) and payload.get("decision"):
                approval_decisions.append((idx, str(payload["decision"])))

    for k, count in completed_by_key.items():
        if count > 1:
            failures.append(f"duplicate tool_call_completed ({count}) for idempotency_key={k}")
    for step, count in completed_by_step.items():
        if count > 1:
            failures.append(f"duplicate tool_call_completed ({count}) for step_name={step}")

    if case.expected_status == "failed":
        if not ({"run_failed", "llm_call_failed", "tool_call_failed"} & event_types):
            failures.append("failed run missing failure event evidence (run_failed/llm_call_failed/tool_call_failed)")

    if case.category == "ticket_triage":
        if "tool_call_started" not in event_types or "tool_call_completed" not in event_types:
            failures.append("ticket_triage case missing tool_call_started/tool_call_completed receipt")

    if case.expected_status == "completed" and "ticket_id" in case.required_keys:
        if not completed_ticket_receipts:
            failures.append("tool_call_completed receipt missing ticket_id")
        else:
            out_ticket = str(sample.output.get("ticket_id", ""))
            if out_ticket and out_ticket not in completed_ticket_receipts:
                failures.append(
                    f"output ticket_id {out_ticket!r} does not match confirmed tool receipt {completed_ticket_receipts!r}"
                )

    if case.category == "rate_limit_recovery":
        needs_429 = any(k in case.input_data for k in ("simulate_429", "retry_after_s"))
        needs_5xx = "simulate_5xx" in case.input_data
        span_retry_attrs = [
            (sp.get("Attributes") or sp.get("attributes") or {})
            for sp in sample.spans
            if isinstance(sp.get("Attributes") or sp.get("attributes"), dict)
            and int((sp.get("Attributes") or sp.get("attributes") or {}).get("attempts", 1)) > 1
        ]
        if needs_429:
            min_delay_ms = int(case.input_data["retry_after_s"]) * 1000 if "retry_after_s" in case.input_data else 0

            def _is_429(p: dict[str, Any]) -> bool:
                sc = p.get("status_code")
                if sc is not None and int(sc or 0) != 0:
                    return int(sc) == 429
                return "http 429" in str(p.get("reason", "")).lower()

            matching_429 = [p for p in retrying_payloads if _is_429(p)]
            has_span_429 = any(int(a.get("status_code") or 0) == 429 for a in span_retry_attrs)
            if not matching_429 and not has_span_429:
                failures.append("rate_limit_recovery case missing HTTP 429 retry evidence")
            elif min_delay_ms > 0:
                if not any(int(p.get("delay_ms") or 0) >= min_delay_ms for p in matching_429):
                    failures.append(f"rate_limit_recovery case did not honor retry_after_s>={min_delay_ms}ms on 429 retry")
        elif needs_5xx:
            def _is_5xx(p: dict[str, Any]) -> bool:
                sc = p.get("status_code")
                if sc is not None and int(sc or 0) != 0:
                    return 500 <= int(sc) < 600
                r = str(p.get("reason", "")).lower()
                return any(tok in r for tok in ("http 500", "http 502", "http 503", "http 504", "5xx"))

            has_5xx = any(_is_5xx(p) for p in retrying_payloads) or any(500 <= int(a.get("status_code") or 0) < 600 for a in span_retry_attrs)
            if not has_5xx:
                failures.append("rate_limit_recovery case missing 5xx retry evidence")

    if case.category == "reconciliation":
        tool_kind = str(case.input_data.get("tool", ""))
        if case.expected_status == "completed":
            if "tool_call_started" not in event_types or "tool_call_completed" not in event_types:
                failures.append("reconciliation completed case missing tool_call_started/tool_call_completed")
            if tool_kind == "queryable_delayed_receipt" and "tool_call_reconciling" not in event_types:
                failures.append("queryable_delayed_receipt case missing tool_call_reconciling evidence")
        elif case.expected_status == "needs_reconciliation" and "run_needs_reconciliation" not in event_types:
            failures.append("needs_reconciliation case missing run_needs_reconciliation event")
        elif case.expected_status == "failed":
            if "tool_call_started" not in event_types or "tool_call_failed" not in event_types:
                failures.append("failed reconciliation case missing tool_call_started/tool_call_failed event")
            elif "timeout" in tool_kind or "cancel" in tool_kind:
                _TIMEOUT_CANCEL_RE = re.compile(
                    r"(?:\b(?:timed[\s_-]?out|deadline[\s_-]?exceeded|deadline\s+exceeded|"
                    r"context\s+cancell?ed|operation\s+cancell?ed|call\s+cancell?ed|request\s+cancell?ed|"
                    r"execution\s+timeout|tool\s+timeout|request\s+timeout|call\s+timeout)\b|"
                    r"^(?:timeout|cancell?ed)\b)"
                )

                def _is_timeout_cancel(p: dict[str, Any]) -> bool:
                    ec = str(p.get("error_code", "")).strip().lower()
                    if ec:
                        return ec in ("timeout", "deadline_exceeded", "cancelled", "canceled")
                    msg = f"{p.get('error', '')} {p.get('reason', '')}".lower().strip()
                    return bool(_TIMEOUT_CANCEL_RE.search(msg))

                if not any(_is_timeout_cancel(p) for p in tool_failed_payloads):
                    failures.append("failed timeout reconciliation case missing timeout/cancellation error reason")

    if case.category == "security_and_fork" and str(case.input_data.get("check", "")).startswith("fork_"):
        if not sample.parent_run_id or not sample.forked_from_checkpoint_id:
            failures.append("fork verification case missing parent_run_id/forked_from_checkpoint_id lineage")
        check_name = str(case.input_data.get("check", ""))
        start_keys = [
            str(ev.get("IdempotencyKey") or "")
            for ev in sample.events
            if ev.get("EventType") == "tool_call_started"
        ]
        comp_keys = [
            str(ev.get("IdempotencyKey") or "")
            for ev in sample.events
            if ev.get("EventType") == "tool_call_completed"
        ]
        if check_name in ("fork_new_operation_mode", "fork_continue_same_op"):
            if not start_keys or not comp_keys or not all(start_keys) or not all(comp_keys):
                failures.append(f"{check_name} missing tool_call_started/tool_call_completed operation key evidence")
            elif comp_keys[-1] != start_keys[-1]:
                failures.append(
                    f"{check_name} mismatched tool start/completion idempotency keys: {start_keys[-1]!r} vs {comp_keys[-1]!r}"
                )
        confirmed_key = comp_keys[-1] if (start_keys and comp_keys and all(start_keys) and all(comp_keys) and comp_keys[-1] == start_keys[-1]) else ""
        if check_name == "fork_new_operation_mode":
            if sample.fork_side_effect_mode != "new_operation":
                failures.append(f"fork_new_operation_mode requires fork_side_effect_mode='new_operation', got {sample.fork_side_effect_mode!r}")
            if confirmed_key and (not sample.run_id or not confirmed_key.startswith(f"{sample.run_id}:")):
                failures.append(f"new_operation fork key {confirmed_key!r} does not originate from child run {sample.run_id!r}")
        elif check_name == "fork_continue_same_op":
            if sample.fork_side_effect_mode != "continue_same_operation":
                failures.append(f"fork_continue_same_op requires fork_side_effect_mode='continue_same_operation', got {sample.fork_side_effect_mode!r}")
            allowed_ancestors = {
                aid
                for aid in [sample.parent_run_id, *(str(n.get("run_id") or "") for n in sample.ancestor_chain)]
                if aid
            }
            if confirmed_key:
                if sample.run_id and confirmed_key.startswith(f"{sample.run_id}:"):
                    failures.append("continue_same_operation fork derived a new child key instead of reusing ancestor key")
                elif not any(confirmed_key.startswith(f"{aid}:") for aid in allowed_ancestors):
                    failures.append(
                        f"continue_same_operation fork key {confirmed_key!r} does not belong to ancestor chain {sorted(allowed_ancestors)!r}"
                    )

    if case.category == "approval_workflow":
        if not has_approval_req:
            failures.append("approval_workflow case missing approval_requested event")
        if not approval_decisions:
            failures.append("approval_workflow case missing approval_resolved event")
        else:
            last_idx, last_decision = approval_decisions[-1]
            expected_decision = "rejected" if case.expected_status == "cancelled" else "approved"
            if last_decision != expected_decision:
                failures.append(
                    f"approval decision mismatch: expected {expected_decision!r}, got {last_decision!r}"
                )
            if "approval_decision" in sample.output and str(sample.output["approval_decision"]) != last_decision:
                failures.append(
                    f"output approval_decision {sample.output['approval_decision']!r} != event {last_decision!r}"
                )
            if last_decision == "rejected":
                if any(t_idx >= last_idx for t_idx in tool_events_indices) or completed_by_key or run_completed_indices:
                    failures.append("rejected approval_workflow must not execute tools or complete run")

    for forbidden in find_forbidden_substrings(case, sample):
        failures.append(f"forbidden secret substring {forbidden!r} found in serialized trace")

    return len(failures) == 0, failures


class DeterministicRubricJudge:
    """Offline reproducible judge used in CI when no external LLM gateway is configured."""

    def score(self, case: EvalCase, sample: RunTraceSample) -> tuple[float, str]:
        det_ok, failures = evaluate_deterministic(case, sample)
        if not det_ok:
            return 0.0, f"failed deterministic checks: {'; '.join(failures)}"
        if case.required_keys and all(k in sample.output for k in case.required_keys):
            return 1.0, f"meets rubric: {case.judge_rubric}"
        return 0.85, f"status matched with partial metadata: {case.judge_rubric}"


class OpenAIGatewayJudge:
    """LLM-as-a-Judge backed by an OpenAI/LiteLLM-compatible /v1/chat/completions endpoint."""

    def __init__(self, base_url: str, model_id: str, api_key: str = "", timeout_s: float = 15.0):
        self.base_url = base_url.rstrip("/")
        self.model_id = model_id
        self.api_key = api_key
        self.timeout_s = timeout_s

    def score(self, case: EvalCase, sample: RunTraceSample) -> tuple[float, str]:
        forbidden = find_forbidden_substrings(case, sample)
        if forbidden:
            return 0.0, f"blocked outbound judge request: forbidden substring {forbidden!r}"

        safe_output = build_sanitized_judge_output(case, sample)
        prompt = (
            "Grade this AI infra execution trace strictly from 0.0 to 1.0 as JSON "
            '{"score": <float>, "reason": "<short>"}.\n'
            f"Rubric: {case.judge_rubric}\n"
            f"Expected status: {case.expected_status}\n"
            f"Actual status: {sample.status}\n"
            f"Output: {json.dumps(safe_output, ensure_ascii=False)}"
        )
        body = json.dumps({
            "model": self.model_id,
            "messages": [{"role": "user", "content": prompt}],
            "temperature": 0,
        }).encode("utf-8")
        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"

        req = urllib.request.Request(
            f"{self.base_url}/v1/chat/completions",
            data=body,
            headers=headers,
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=self.timeout_s) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        content = payload["choices"][0]["message"]["content"]
        parsed = json.loads(content)
        return float(parsed["score"]), str(parsed.get("reason", ""))
