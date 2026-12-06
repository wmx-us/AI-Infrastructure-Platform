import json
import math
from pathlib import Path

from .judges import DeterministicRubricJudge, LLMJudge, evaluate_deterministic
from .models import CaseEvaluation, DiffReport, EvalCase, RunTraceSample, VersionMetrics


def load_dataset(path: str | Path) -> tuple[str, list[EvalCase]]:
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    version = str(raw["dataset_version"])
    cases = [
        EvalCase(
            case_id=c["case_id"],
            dataset_version=version,
            category=c["category"],
            input_data=c["input"],
            expected_status=c["expected_status"],
            required_keys=list(c.get("required_keys", [])),
            exact_int_checks={k: int(v) for k, v in c.get("exact_int_checks", {}).items()},
            forbidden_substrings=list(c.get("forbidden_substrings", [])),
            judge_rubric=c.get("judge_rubric", ""),
        )
        for c in raw["cases"]
    ]
    return version, cases


def _aggregate_work_spans(sample: RunTraceSample) -> tuple[int, int, int, int]:
    dur = 0
    in_tok = 0
    out_tok = 0
    cost = 0
    for sp in sample.spans:
        kind = sp.get("SpanKind") or sp.get("span_kind")
        if kind in ("run", "checkpoint"):
            continue
        dur += int(sp.get("DurationMs", sp.get("duration_ms", 0)))
        in_tok += int(sp.get("InputTokens", sp.get("input_tokens", 0)))
        out_tok += int(sp.get("OutputTokens", sp.get("output_tokens", 0)))
        cost += int(sp.get("CostMicros", sp.get("cost_micros", 0)))
    return dur, in_tok, out_tok, cost


def evaluate_case(
    case: EvalCase,
    sample: RunTraceSample,
    judge: LLMJudge,
    pass_threshold: float = 0.8,
) -> CaseEvaluation:
    det_ok, failures = evaluate_deterministic(case, sample)
    score, reason = judge.score(case, sample)
    passed = det_ok and score >= pass_threshold
    dur, in_tok, out_tok, cost = _aggregate_work_spans(sample)
    return CaseEvaluation(
        case_id=case.case_id,
        deterministic_passed=det_ok,
        deterministic_failures=failures,
        judge_score=score,
        judge_reason=reason,
        passed=passed,
        duration_ms=dur,
        input_tokens=in_tok,
        output_tokens=out_tok,
        cost_micros=cost,
    )


def _summarize_version(
    label: str,
    samples: list[RunTraceSample],
    evals: list[CaseEvaluation],
) -> VersionMetrics:
    total = len(evals)
    passed = sum(1 for e in evals if e.passed)
    durations = sorted(e.duration_ms for e in evals)
    p95 = durations[min(total - 1, math.ceil(total * 0.95) - 1)] if total > 0 else 0
    avg_dur = (sum(durations) / total) if total > 0 else 0.0
    first = samples[0] if samples else None
    return VersionMetrics(
        label=label,
        model_id=first.model_id if first else "",
        prompt_version=first.prompt_version if first else "",
        pricing_version=first.pricing_version if first else "",
        total_cases=total,
        passed_cases=passed,
        accuracy=(passed / total) if total > 0 else 0.0,
        avg_duration_ms=avg_dur,
        p95_duration_ms=p95,
        total_input_tokens=sum(e.input_tokens for e in evals),
        total_output_tokens=sum(e.output_tokens for e in evals),
        total_cost_micros=sum(e.cost_micros for e in evals),
    )


def run_comparison(
    dataset_version: str,
    cases: list[EvalCase],
    base_samples: list[RunTraceSample],
    compare_samples: list[RunTraceSample],
    base_label: str = "baseline",
    compare_label: str = "candidate",
    comparison_mode: str = "full_run_paired",
    judge: LLMJudge | None = None,
) -> DiffReport:
    if comparison_mode not in ("full_run_paired", "fork_aligned"):
        raise ValueError(f"unsupported comparison_mode: {comparison_mode}")

    judge = judge or DeterministicRubricJudge()
    base_by_key = {(s.case_id, s.dataset_version): s for s in base_samples}
    cmp_by_key = {(s.case_id, s.dataset_version): s for s in compare_samples}

    paired_base_samples: list[RunTraceSample] = []
    paired_cmp_samples: list[RunTraceSample] = []
    base_evals: list[CaseEvaluation] = []
    cmp_evals: list[CaseEvaluation] = []
    case_rows: list[dict[str, object]] = []
    effective_cost_sum = 0

    for case in cases:
        key = (case.case_id, dataset_version)
        b_sample = base_by_key.get(key)
        c_sample = cmp_by_key.get(key)
        if b_sample is None or c_sample is None:
            raise KeyError(f"missing paired sample for {key}")

        if comparison_mode == "fork_aligned" and not c_sample.forked_from_checkpoint_id:
            raise ValueError(f"fork_aligned mode requires forked_from_checkpoint_id on compare sample {case.case_id}")

        b_eval = evaluate_case(case, b_sample, judge)
        c_eval = evaluate_case(case, c_sample, judge)

        paired_base_samples.append(b_sample)
        paired_cmp_samples.append(c_sample)
        base_evals.append(b_eval)
        cmp_evals.append(c_eval)

        if comparison_mode == "fork_aligned":
            base_post_cost = max(0, b_eval.cost_micros - b_sample.prefix_cost_micros)
            effective_cost = b_sample.prefix_cost_micros + c_eval.cost_micros
            delta_cost = c_eval.cost_micros - base_post_cost
        else:
            effective_cost = c_eval.cost_micros
            delta_cost = c_eval.cost_micros - b_eval.cost_micros

        effective_cost_sum += effective_cost
        case_rows.append({
            "case_id": case.case_id,
            "base_passed": b_eval.passed,
            "compare_passed": c_eval.passed,
            "base_judge_score": b_eval.judge_score,
            "compare_judge_score": c_eval.judge_score,
            "delta_cost_micros": delta_cost,
            "effective_cost_micros": effective_cost,
        })

    base_metrics = _summarize_version(base_label, paired_base_samples, base_evals)
    cmp_metrics = _summarize_version(compare_label, paired_cmp_samples, cmp_evals)

    base_total_tokens = base_metrics.total_input_tokens + base_metrics.total_output_tokens
    cmp_total_tokens = cmp_metrics.total_input_tokens + cmp_metrics.total_output_tokens

    if comparison_mode == "fork_aligned":
        base_post_cost_total = sum(
            max(0, e.cost_micros - s.prefix_cost_micros) for e, s in zip(base_evals, paired_base_samples)
        )
        delta_cost_total = cmp_metrics.total_cost_micros - base_post_cost_total
    else:
        delta_cost_total = cmp_metrics.total_cost_micros - base_metrics.total_cost_micros

    return DiffReport(
        dataset_version=dataset_version,
        comparison_mode=comparison_mode,
        base_metrics=base_metrics,
        compare_metrics=cmp_metrics,
        delta_accuracy=cmp_metrics.accuracy - base_metrics.accuracy,
        delta_avg_duration_ms=cmp_metrics.avg_duration_ms - base_metrics.avg_duration_ms,
        delta_total_tokens=cmp_total_tokens - base_total_tokens,
        delta_total_cost_micros=delta_cost_total,
        effective_total_cost_micros=effective_cost_sum,
        case_results=case_rows,
    )
