import json
import urllib.request
from typing import Protocol

from .models import EvalCase, RunTraceSample


class LLMJudge(Protocol):
    def score(self, case: EvalCase, sample: RunTraceSample) -> tuple[float, str]:
        ...


def find_forbidden_substrings(case: EvalCase, sample: RunTraceSample) -> list[str]:
    """Scans output, events, and spans for case-defined forbidden secret substrings."""
    if not case.forbidden_substrings:
        return []
    serialized = json.dumps(
        {"output": sample.output, "events": sample.events, "spans": sample.spans},
        ensure_ascii=False,
    )
    return [forbidden for forbidden in case.forbidden_substrings if forbidden in serialized]


def build_sanitized_judge_output(case: EvalCase, sample: RunTraceSample) -> dict[str, object]:
    """Restricts outbound judge output payload to expected/allowlisted case fields only."""
    allowed_keys = list(dict.fromkeys([*case.required_keys, *case.exact_int_checks.keys()]))
    return {k: sample.output[k] for k in allowed_keys if k in sample.output}


def evaluate_deterministic(case: EvalCase, sample: RunTraceSample) -> tuple[bool, list[str]]:
    failures: list[str] = []

    if sample.status != case.expected_status:
        failures.append(f"expected status={case.expected_status}, got {sample.status}")

    for req_key in case.required_keys:
        if req_key not in sample.output or sample.output[req_key] in (None, ""):
            failures.append(f"missing required output key {req_key!r}")

    for int_key, expected_val in case.exact_int_checks.items():
        actual_val = sample.output.get(int_key)
        if actual_val != expected_val:
            failures.append(f"exact int mismatch for {int_key}: expected {expected_val}, got {actual_val!r}")

    # Verify at most 1 tool_call_completed per idempotency_key.
    completed_by_key: dict[str, int] = {}
    for ev in sample.events:
        if ev.get("EventType") == "tool_call_completed":
            k = str(ev.get("IdempotencyKey", ""))
            completed_by_key[k] = completed_by_key.get(k, 0) + 1
    for k, count in completed_by_key.items():
        if count > 1:
            failures.append(f"duplicate tool_call_completed ({count}) for idempotency_key={k}")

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
