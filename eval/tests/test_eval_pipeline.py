import io
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ai_infra_eval.judges import OpenAIGatewayJudge, evaluate_deterministic
from ai_infra_eval.models import RunTraceSample
from ai_infra_eval.runner import load_dataset, run_comparison


def _make_sample_for_case(case, *, model_id="gpt-4.1-mini", prompt_ver="v1", cost=1000, dur=200, fail_output=False):
    out = {}
    for k in case.required_keys:
        out[k] = "ok-val"
    for k, v in case.exact_int_checks.items():
        out[k] = v
    if fail_output:
        out.pop(case.required_keys[0], None) if case.required_keys else None
        if case.exact_int_checks:
            first_int_key = next(iter(case.exact_int_checks))
            out[first_int_key] = case.exact_int_checks[first_int_key] - 1

    return RunTraceSample(
        case_id=case.case_id,
        dataset_version=case.dataset_version,
        run_id=f"run-{case.case_id}-{prompt_ver}",
        status=case.expected_status,
        model_id=model_id,
        prompt_version=prompt_ver,
        pricing_version="2026-12",
        output=out,
        events=[{"EventType": "tool_call_completed", "IdempotencyKey": f"k-{case.case_id}"}],
        spans=[{"SpanKind": "llm", "DurationMs": dur, "InputTokens": 200, "OutputTokens": 100, "CostMicros": cost}],
    )


class EvalPipelineTests(unittest.TestCase):
    def test_business_dataset_has_35_valid_cases(self):
        version, cases = load_dataset(ROOT / "dataset" / "business_cases.json")
        self.assertEqual(version, "2026-12-v1")
        self.assertGreaterEqual(len(cases), 30)
        self.assertEqual(len(cases), 35)
        ids = {c.case_id for c in cases}
        self.assertEqual(len(ids), 35)

    def test_deterministic_assertions_catch_secret_duplicate_and_int_rounding(self):
        _, cases = load_dataset(ROOT / "dataset" / "business_cases.json")
        c0 = cases[0]
        bad_sample = RunTraceSample(
            case_id=c0.case_id,
            dataset_version=c0.dataset_version,
            run_id="r-bad",
            status="completed",
            model_id="gpt-4.1-mini",
            prompt_version="v1",
            pricing_version="2026-12",
            output={"ticket_id": "T1", "order_id": 9007199254740992, "note": "Bearer leaked-jwt"},
            events=[
                {"EventType": "tool_call_completed", "IdempotencyKey": "op1"},
                {"EventType": "tool_call_completed", "IdempotencyKey": "op1"},
            ],
            spans=[],
        )
        ok, failures = evaluate_deterministic(c0, bad_sample)
        self.assertFalse(ok)
        joined = " | ".join(failures)
        self.assertIn("exact int mismatch", joined)
        self.assertIn("duplicate tool_call_completed", joined)
        self.assertIn("forbidden secret substring", joined)

    def test_full_run_paired_comparison_across_all_35_cases(self):
        version, cases = load_dataset(ROOT / "dataset" / "business_cases.json")
        base_samples = [_make_sample_for_case(c, model_id="gpt-4.1-mini", prompt_ver="v1", cost=1000, dur=300, fail_output=(i < 5)) for i, c in enumerate(cases)]
        cmp_samples = [_make_sample_for_case(c, model_id="gpt-4.1", prompt_ver="v2", cost=800, dur=200, fail_output=False) for c in cases]

        report = run_comparison(
            dataset_version=version,
            cases=cases,
            base_samples=base_samples,
            compare_samples=cmp_samples,
            base_label="v1-mini",
            compare_label="v2-gpt41",
            comparison_mode="full_run_paired",
        )
        self.assertEqual(report.comparison_mode, "full_run_paired")
        self.assertEqual(report.base_metrics.total_cases, 35)
        self.assertEqual(report.compare_metrics.passed_cases, 35)
        self.assertGreater(report.delta_accuracy, 0.0)
        self.assertEqual(report.delta_total_cost_micros, (800 - 1000) * 35)

        payload = report.to_api_payload()
        self.assertEqual(payload["case_count"], 35)
        self.assertEqual(payload["base_model_id"], "gpt-4.1-mini")
        self.assertEqual(payload["compare_model_id"], "gpt-4.1")

    def test_fork_aligned_comparison_separates_prefix_and_post_fork_delta(self):
        version, cases = load_dataset(ROOT / "dataset" / "business_cases.json")
        subset = cases[:3]
        base_samples = []
        cmp_samples = []
        for c in subset:
            b = _make_sample_for_case(c, model_id="gpt-4.1-mini", prompt_ver="v1", cost=1200, dur=500)
            b.prefix_cost_micros = 400  # pre-fork cost=400, so base post-fork cost=800
            base_samples.append(b)

            cmp_s = _make_sample_for_case(c, model_id="gpt-4.1", prompt_ver="v2", cost=500, dur=250)
            cmp_s.forked_from_checkpoint_id = "ckpt-1"
            cmp_s.parent_run_id = b.run_id
            cmp_samples.append(cmp_s)

        report = run_comparison(
            dataset_version=version,
            cases=subset,
            base_samples=base_samples,
            compare_samples=cmp_samples,
            comparison_mode="fork_aligned",
        )
        self.assertEqual(report.comparison_mode, "fork_aligned")
        # Compare post-fork=500 per case vs Base post-fork=800 -> delta = -300 * 3 = -900
        self.assertEqual(report.delta_total_cost_micros, -900)
        # Effective total = (prefix 400 + compare post-fork 500) * 3 = 2700
        self.assertEqual(report.effective_total_cost_micros, 2700)

    def test_openai_gateway_judge_parses_structured_score(self):
        _, cases = load_dataset(ROOT / "dataset" / "business_cases.json")
        sample = _make_sample_for_case(cases[0])

        class _FakeResp(io.BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

        body = json.dumps({
            "choices": [{"message": {"content": '{"score": 0.95, "reason": "exact ticket and order_id"}'}}]
        }).encode("utf-8")

        with patch("urllib.request.urlopen", return_value=_FakeResp(body)):
            judge = OpenAIGatewayJudge("http://gateway.local", "gpt-4.1")
            score, reason = judge.score(cases[0], sample)
        self.assertAlmostEqual(score, 0.95)
        self.assertIn("exact ticket", reason)


if __name__ == "__main__":
    unittest.main()
