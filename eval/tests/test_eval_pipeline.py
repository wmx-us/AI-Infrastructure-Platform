import io
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ai_infra_eval.cli import sample_from_record
from ai_infra_eval.judges import OpenAIGatewayJudge, evaluate_deterministic
from ai_infra_eval.models import RunTraceSample
from ai_infra_eval.runner import load_dataset, run_comparison


def _make_sample_for_case(case, *, model_id="gpt-4.1-mini", prompt_ver="v1", cost=1000, dur=200, fail_output=False):
    out = {}
    for k in case.required_keys:
        out[k] = "ok-val"
    for k, v in case.exact_int_checks.items():
        out[k] = v

    events = [{"EventType": "tool_call_completed", "StepName": "tool_step", "IdempotencyKey": f"k-{case.case_id}"}]
    if case.category == "approval_workflow":
        decision = "rejected" if case.expected_status == "cancelled" else "approved"
        out["approval_decision"] = decision
        events = [
            {"EventType": "approval_requested", "StepName": "approval_gate", "Payload": {"approver_role": "admin"}},
            {"EventType": "approval_resolved", "StepName": "", "Payload": {"decision": decision}},
            *events,
        ]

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
        events=events,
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

    def test_pre_judge_gate_blocks_forbidden_content_with_zero_external_calls_and_allowlists_fields(self):
        version, cases = load_dataset(ROOT / "dataset" / "business_cases.json")
        c0 = cases[0]
        base_ok = _make_sample_for_case(c0, model_id="gpt-4.1-mini", prompt_ver="v1")
        leaked_cmp = _make_sample_for_case(c0, model_id="gpt-4.1", prompt_ver="v2")
        leaked_cmp.events.append({"EventType": "debug", "Payload": {"auth": "Bearer top-secret-token"}})

        class _SpyJudge:
            def __init__(self):
                self.calls = 0

            def score(self, case, sample):
                self.calls += 1
                return 1.0, "ok"

        spy = _SpyJudge()
        report = run_comparison(
            dataset_version=version,
            cases=[c0],
            base_samples=[base_ok],
            compare_samples=[leaked_cmp],
            judge=spy,
        )
        # base_ok triggers 1 judge call; leaked_cmp MUST be blocked before calling judge -> total 1 call, not 2.
        self.assertEqual(spy.calls, 1)
        self.assertFalse(report.case_results[0]["compare_passed"])
        self.assertEqual(report.case_results[0]["compare_judge_score"], 0.0)

        # Direct OpenAIGatewayJudge call also blocks forbidden strings AND strips unallowlisted fields.
        extra_field_sample = _make_sample_for_case(c0, model_id="gpt-4.1", prompt_ver="v2")
        extra_field_sample.output["unexpected_debug_dump"] = "should-never-leave-allowlist"
        captured_requests = []

        class _FakeResp(io.BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

        def _fake_urlopen(req, timeout=15.0):
            captured_requests.append(req.data.decode("utf-8"))
            return _FakeResp(b'{"choices":[{"message":{"content":"{\\"score\\":1.0,\\"reason\\":\\"ok\\"}"}}]}')

        with patch("urllib.request.urlopen", side_effect=_fake_urlopen):
            gw_judge = OpenAIGatewayJudge("http://gateway.local", "gpt-4.1")
            s_bad, _ = gw_judge.score(c0, leaked_cmp)
            self.assertEqual(s_bad, 0.0)
            self.assertEqual(len(captured_requests), 0)

            s_ok, _ = gw_judge.score(c0, extra_field_sample)
            self.assertEqual(s_ok, 1.0)
            self.assertEqual(len(captured_requests), 1)
            self.assertNotIn("unexpected_debug_dump", captured_requests[0])

    def test_fork_aligned_subtracts_duration_tokens_cost_and_supports_sibling_lineage(self):
        version, cases = load_dataset(ROOT / "dataset" / "business_cases.json")
        c0 = cases[0]

        # 1. Parent vs Fork: parent work = (dur=500, in=200, out=100, cost=1200), prefix = (200, 100, 50, 400)
        # So parent post-fork = (300, 150 tokens, 800). Fork post-fork = (250, 120 tokens, 500).
        parent = _make_sample_for_case(c0, model_id="gpt-4.1-mini", prompt_ver="v1", cost=1200, dur=500)
        parent.prefix_duration_ms = 200
        parent.prefix_input_tokens = 100
        parent.prefix_output_tokens = 50
        parent.prefix_cost_micros = 400

        fork_child = _make_sample_for_case(c0, model_id="gpt-4.1", prompt_ver="v2", cost=500, dur=250)
        fork_child.spans = [{"SpanKind": "llm", "DurationMs": 250, "InputTokens": 80, "OutputTokens": 40, "CostMicros": 500}]
        fork_child.forked_from_checkpoint_id = "ckpt-plan"
        fork_child.parent_run_id = parent.run_id

        parent_report = run_comparison(
            dataset_version=version,
            cases=[c0],
            base_samples=[parent],
            compare_samples=[fork_child],
            comparison_mode="fork_aligned",
        )
        self.assertEqual(parent_report.delta_avg_duration_ms, -50.0)  # 250 - 300
        self.assertEqual(parent_report.delta_total_tokens, -30)       # 120 - 150
        self.assertEqual(parent_report.delta_total_cost_micros, -300) # 500 - 800
        self.assertEqual(parent_report.effective_total_tokens, 270)   # 150 + 120
        self.assertEqual(parent_report.effective_total_cost_micros, 900)

        # 2. Sibling vs Sibling from same parent & checkpoint.
        sib_a = _make_sample_for_case(c0, model_id="gpt-4.1-mini", prompt_ver="v2a", cost=600, dur=220)
        sib_a.run_id = "run-sib-a"
        sib_a.parent_run_id = "run-root"
        sib_a.forked_from_checkpoint_id = "ckpt-plan"
        sib_a.prefix_duration_ms = 200
        sib_a.prefix_input_tokens = 100
        sib_a.prefix_output_tokens = 50
        sib_a.prefix_cost_micros = 400

        sib_b = _make_sample_for_case(c0, model_id="gpt-4.1", prompt_ver="v2b", cost=450, dur=180)
        sib_b.run_id = "run-sib-b"
        sib_b.parent_run_id = "run-root"
        sib_b.forked_from_checkpoint_id = "ckpt-plan"
        sib_b.spans = [{"SpanKind": "llm", "DurationMs": 180, "InputTokens": 90, "OutputTokens": 60, "CostMicros": 450}]

        sib_report = run_comparison(
            dataset_version=version,
            cases=[c0],
            base_samples=[sib_a],
            compare_samples=[sib_b],
            comparison_mode="fork_aligned",
        )
        self.assertEqual(sib_report.delta_avg_duration_ms, -40.0)     # 180 - 220
        self.assertEqual(sib_report.delta_total_tokens, -150)         # 150 - 300
        self.assertEqual(sib_report.delta_total_cost_micros, -150)    # 450 - 600
        self.assertEqual(sib_report.effective_avg_duration_ms, 380.0) # 200 + 180
        self.assertEqual(sib_report.effective_total_tokens, 300)      # 150 + 150
        self.assertEqual(sib_report.effective_total_cost_micros, 850) # 400 + 450

        # 3. Unrelated lineage must fail loudly in fork_aligned mode.
        sib_b.parent_run_id = "different-parent"
        with self.assertRaises(ValueError):
            run_comparison(
                dataset_version=version,
                cases=[c0],
                base_samples=[sib_a],
                compare_samples=[sib_b],
                comparison_mode="fork_aligned",
            )

    def test_evidence_gates_duplicate_step_rejection_and_redacted_placeholder(self):
        version, cases = load_dataset(ROOT / "dataset" / "business_cases.json")
        c0 = cases[0]
        c_appr = next(c for c in cases if c.case_id == "case-015")
        c_dup = next(c for c in cases if c.case_id == "case-022")

        # 1. Empty events & spans cannot pass completed run.
        empty_ev = _make_sample_for_case(c0)
        empty_ev.events = []
        empty_ev.spans = []
        ok, failures = evaluate_deterministic(c0, empty_ev)
        self.assertFalse(ok)
        self.assertIn("missing execution event evidence", " | ".join(failures))

        # 2. Approval workflow with rejected decision / missing approval events fails even if status=='completed'.
        bad_appr = _make_sample_for_case(c0)
        bad_appr.case_id = c_appr.case_id
        bad_appr.output = {"approval_decision": "rejected"}
        ok, failures = evaluate_deterministic(c_appr, bad_appr)
        self.assertFalse(ok)
        self.assertIn("missing approval_requested", " | ".join(failures))

        # 3. Same step writing two distinct tickets under different keys fails.
        dup_step = _make_sample_for_case(c_dup)
        dup_step.events = [
            {"EventType": "tool_call_completed", "StepName": "tool_step", "IdempotencyKey": "k1"},
            {"EventType": "tool_call_completed", "StepName": "tool_step", "IdempotencyKey": "k2"},
        ]
        ok, failures = evaluate_deterministic(c_dup, dup_step)
        self.assertFalse(ok)
        self.assertIn("duplicate tool_call_completed (2) for step_name=tool_step", " | ".join(failures))

        # 4. 'Bearer [REDACTED]' sanitized placeholder does NOT false-fail forbidden 'Bearer ' rule.
        redacted_ok = _make_sample_for_case(c0)
        redacted_ok.events.append({"EventType": "run_failed", "Payload": {"error": "Bearer [REDACTED]"}})
        ok, failures = evaluate_deterministic(c0, redacted_ok)
        self.assertTrue(ok, failures)

        # 5. Duplicate samples or mixed versions raise ValueError instead of order-dependent scoring.
        s_a = _make_sample_for_case(c0, model_id="gpt-4.1-mini", prompt_ver="v1")
        s_b = _make_sample_for_case(c0, model_id="gpt-4.1-mini", prompt_ver="v1", fail_output=True)
        with self.assertRaises(ValueError):
            run_comparison(version, [c0], [s_a], [s_a, s_b])

        c1 = cases[1]
        m1 = _make_sample_for_case(c0, model_id="gpt-4.1-mini", prompt_ver="v1")
        m2 = _make_sample_for_case(c1, model_id="gpt-4.1", prompt_ver="v2")
        with self.assertRaises(ValueError):
            run_comparison(version, [c0, c1], [m1, m2], [m1, _make_sample_for_case(c1, model_id="gpt-4.1-mini", prompt_ver="v1")])

    def test_raw_eval_export_and_grandchild_ancestor_prefix_parity(self):
        version, cases = load_dataset(ROOT / "dataset" / "business_cases.json")
        c0 = cases[0]

        # Parent B (forked from A at tool_step, ancestor_prefix = 304/430, local = 266/270) -> Grandchild C (266/270).
        child_export = {
            "case_id": c0.case_id,
            "dataset_version": version,
            "run": {
                "ID": "run-B",
                "Status": "completed",
                "ModelID": "gpt-4.1-mini",
                "PromptVersion": "v1",
                "PricingVersion": "2026-12",
                "ParentRunID": "run-A",
                "ForkedFromCheckpointID": "ckpt-A-tool",
                "OutputPayload": {"ticket_id": "T-1", "order_id": 9007199254740993},
            },
            "events": [{"EventType": "tool_call_completed", "StepName": "tool_step", "IdempotencyKey": "k-1"}],
            "spans": [
                {"SpanKind": "tool", "DurationMs": 10, "InputTokens": 0, "OutputTokens": 0, "CostMicros": 50},
                {"SpanKind": "llm", "DurationMs": 20, "InputTokens": 180, "OutputTokens": 90, "CostMicros": 216, "Attributes": {"cost_status": "priced"}},
            ],
            "ancestor_prefix": {"duration_ms": 25, "input_tokens": 320, "output_tokens": 110, "cost_micros": 304},
            "checkpoint_prefixes": {"ckpt-B-tool": {"duration_ms": 0, "input_tokens": 0, "output_tokens": 0, "cost_micros": 0}},
        }
        grandchild_export = {
            "case_id": c0.case_id,
            "dataset_version": version,
            "run": {
                "ID": "run-C",
                "Status": "completed",
                "ModelID": "gpt-4.1-mini",
                "PromptVersion": "v1",
                "PricingVersion": "2026-12",
                "ParentRunID": "run-B",
                "ForkedFromCheckpointID": "ckpt-B-tool",
                "OutputPayload": {"ticket_id": "T-1", "order_id": 9007199254740993},
            },
            "events": [{"EventType": "tool_call_completed", "StepName": "tool_step", "IdempotencyKey": "k-1"}],
            "spans": [
                {"SpanKind": "tool", "DurationMs": 10, "InputTokens": 0, "OutputTokens": 0, "CostMicros": 50},
                {"SpanKind": "llm", "DurationMs": 20, "InputTokens": 180, "OutputTokens": 90, "CostMicros": 216, "Attributes": {"cost_status": "unknown_pricing"}},
            ],
        }
        b_sample = sample_from_record(child_export, version)
        c_sample = sample_from_record(grandchild_export, version)
        rep = run_comparison(version, [c0], [b_sample], [c_sample], comparison_mode="fork_aligned")
        self.assertEqual(rep.delta_total_cost_micros, 0)
        self.assertEqual(rep.delta_total_tokens, 0)
        self.assertEqual(rep.effective_total_cost_micros, 570)
        self.assertEqual(rep.effective_total_tokens, 700)
        self.assertEqual(rep.pricing_status, "partial_unknown_pricing")


if __name__ == "__main__":
    unittest.main()
