import json
import math
from pathlib import Path

from .judges import DeterministicRubricJudge, LLMJudge, evaluate_deterministic, find_forbidden_substrings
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


def _aggregate_work_spans(sample: RunTraceSample) -> tuple[int, int, int, int, int]:
    dur = 0
    in_tok = 0
    out_tok = 0
    cost = 0
    unknown_pricing = 0
    for sp in sample.spans:
        kind = sp.get("SpanKind") or sp.get("span_kind")
        if kind in ("run", "checkpoint"):
            continue
        dur += int(sp.get("DurationMs", sp.get("duration_ms", 0)))
        in_tok += int(sp.get("InputTokens", sp.get("input_tokens", 0)))
        out_tok += int(sp.get("OutputTokens", sp.get("output_tokens", 0)))
        cost += int(sp.get("CostMicros", sp.get("cost_micros", 0)))
        attrs = sp.get("Attributes") or sp.get("attributes") or {}
        if isinstance(attrs, dict) and attrs.get("cost_status") in ("unknown_pricing", "unknown_usage"):
            unknown_pricing += 1
    return dur, in_tok, out_tok, cost, unknown_pricing


def evaluate_case(
    case: EvalCase,
    sample: RunTraceSample,
    judge: LLMJudge,
    pass_threshold: float = 0.8,
) -> CaseEvaluation:
    det_ok, failures = evaluate_deterministic(case, sample)
    forbidden = find_forbidden_substrings(case, sample)
    if forbidden:
        score = 0.0
        reason = f"blocked before external judge: forbidden substring {forbidden!r}"
        passed = False
    else:
        score, reason = judge.score(case, sample)
        passed = det_ok and score >= pass_threshold
    dur, in_tok, out_tok, cost, unknown_pricing = _aggregate_work_spans(sample)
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
        unknown_pricing_spans=unknown_pricing,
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
    models = {s.model_id for s in samples if s.model_id}
    prompts = {s.prompt_version for s in samples if s.prompt_version}
    pricings = {s.pricing_version for s in samples if s.pricing_version}
    if len(models) > 1 or len(prompts) > 1 or len(pricings) > 1:
        raise ValueError(
            f"version batch {label!r} mixes multiple model_id/prompt_version/pricing_version values: "
            f"models={sorted(models)}, prompts={sorted(prompts)}, pricings={sorted(pricings)}"
        )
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


def _validate_fork_lineage(
    case_id: str, b_sample: RunTraceSample, c_sample: RunTraceSample
) -> tuple[bool, bool]:
    is_parent_to_fork = (
        bool(c_sample.forked_from_checkpoint_id) and c_sample.parent_run_id == b_sample.run_id
    )
    is_sibling_pair = (
        bool(b_sample.forked_from_checkpoint_id)
        and bool(c_sample.forked_from_checkpoint_id)
        and bool(b_sample.parent_run_id)
        and b_sample.parent_run_id == c_sample.parent_run_id
    )
    if not (is_parent_to_fork or is_sibling_pair):
        raise ValueError(
            f"fork_aligned mode requires valid parent->fork or sibling lineage for case {case_id}: "
            f"base=({b_sample.run_id}, parent={b_sample.parent_run_id}, ckpt={b_sample.forked_from_checkpoint_id}), "
            f"compare=({c_sample.run_id}, parent={c_sample.parent_run_id}, ckpt={c_sample.forked_from_checkpoint_id})"
        )
    return is_parent_to_fork, is_sibling_pair


def _align_case_metrics(
    comparison_mode: str,
    case_id: str,
    b_sample: RunTraceSample,
    b_eval: CaseEvaluation,
    c_sample: RunTraceSample,
    c_eval: CaseEvaluation,
) -> dict[str, int]:
    """Computes aligned post-fork deltas and effective totals for duration, tokens, and cost."""
    b_tokens = b_eval.input_tokens + b_eval.output_tokens
    c_tokens = c_eval.input_tokens + c_eval.output_tokens

    if comparison_mode == "full_run_paired":
        return {
            "delta_duration_ms": c_eval.duration_ms - b_eval.duration_ms,
            "delta_tokens": c_tokens - b_tokens,
            "delta_cost_micros": c_eval.cost_micros - b_eval.cost_micros,
            "effective_duration_ms": c_eval.duration_ms,
            "effective_tokens": c_tokens,
            "effective_cost_micros": c_eval.cost_micros,
        }

    is_parent_to_fork, _ = _validate_fork_lineage(case_id, b_sample, c_sample)

    if is_parent_to_fork:
        ckpt_id = c_sample.forked_from_checkpoint_id
        ckpt_pref = b_sample.checkpoint_prefixes.get(ckpt_id) if b_sample.checkpoint_prefixes else None
        if ckpt_pref is not None:
            local_dur = int(ckpt_pref.get("duration_ms", 0))
            local_tokens = int(ckpt_pref.get("input_tokens", 0)) + int(ckpt_pref.get("output_tokens", 0))
            local_cost = int(ckpt_pref.get("cost_micros", 0))
        else:
            local_dur = b_sample.prefix_duration_ms
            local_tokens = b_sample.prefix_input_tokens + b_sample.prefix_output_tokens
            local_cost = b_sample.prefix_cost_micros

        anc_dur = b_sample.ancestor_prefix_duration_ms
        anc_tokens = b_sample.ancestor_prefix_input_tokens + b_sample.ancestor_prefix_output_tokens
        anc_cost = b_sample.ancestor_prefix_cost_micros

        shared_dur = anc_dur + local_dur
        shared_tokens = anc_tokens + local_tokens
        shared_cost = anc_cost + local_cost

        base_post_dur = max(0, b_eval.duration_ms - local_dur)
        base_post_tokens = max(0, b_tokens - local_tokens)
        base_post_cost = max(0, b_eval.cost_micros - local_cost)
        cmp_post_dur = c_eval.duration_ms
        cmp_post_tokens = c_tokens
        cmp_post_cost = c_eval.cost_micros
    else:
        b_anc_dur = b_sample.ancestor_prefix_duration_ms or b_sample.prefix_duration_ms
        c_anc_dur = c_sample.ancestor_prefix_duration_ms or c_sample.prefix_duration_ms
        b_anc_tok = (
            (b_sample.ancestor_prefix_input_tokens + b_sample.ancestor_prefix_output_tokens)
            or (b_sample.prefix_input_tokens + b_sample.prefix_output_tokens)
        )
        c_anc_tok = (
            (c_sample.ancestor_prefix_input_tokens + c_sample.ancestor_prefix_output_tokens)
            or (c_sample.prefix_input_tokens + c_sample.prefix_output_tokens)
        )
        b_anc_cost = b_sample.ancestor_prefix_cost_micros or b_sample.prefix_cost_micros
        c_anc_cost = c_sample.ancestor_prefix_cost_micros or c_sample.prefix_cost_micros

        if b_sample.forked_from_checkpoint_id == c_sample.forked_from_checkpoint_id:
            shared_dur = b_anc_dur or c_anc_dur
            shared_tokens = b_anc_tok or c_anc_tok
            shared_cost = b_anc_cost or c_anc_cost
        else:
            shared_dur = min(b_anc_dur, c_anc_dur)
            shared_tokens = min(b_anc_tok, c_anc_tok)
            shared_cost = min(b_anc_cost, c_anc_cost)

        base_post_dur = max(0, b_anc_dur - shared_dur) + b_eval.duration_ms
        base_post_tokens = max(0, b_anc_tok - shared_tokens) + b_tokens
        base_post_cost = max(0, b_anc_cost - shared_cost) + b_eval.cost_micros
        cmp_post_dur = max(0, c_anc_dur - shared_dur) + c_eval.duration_ms
        cmp_post_tokens = max(0, c_anc_tok - shared_tokens) + c_tokens
        cmp_post_cost = max(0, c_anc_cost - shared_cost) + c_eval.cost_micros

    return {
        "delta_duration_ms": cmp_post_dur - base_post_dur,
        "delta_tokens": cmp_post_tokens - base_post_tokens,
        "delta_cost_micros": cmp_post_cost - base_post_cost,
        "effective_duration_ms": shared_dur + cmp_post_dur,
        "effective_tokens": shared_tokens + cmp_post_tokens,
        "effective_cost_micros": shared_cost + cmp_post_cost,
    }


def _index_samples_strict(samples: list[RunTraceSample], role_label: str) -> dict[tuple[str, str], RunTraceSample]:
    by_key: dict[tuple[str, str], RunTraceSample] = {}
    for s in samples:
        key = (s.case_id, s.dataset_version)
        if key in by_key:
            raise ValueError(f"duplicate {role_label} sample for {key}")
        by_key[key] = s
    return by_key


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
    base_by_key = _index_samples_strict(base_samples, "base")
    cmp_by_key = _index_samples_strict(compare_samples, "compare")

    paired_base_samples: list[RunTraceSample] = []
    paired_cmp_samples: list[RunTraceSample] = []
    base_evals: list[CaseEvaluation] = []
    cmp_evals: list[CaseEvaluation] = []
    case_rows: list[dict[str, object]] = []
    delta_dur_sum = 0
    delta_tokens_sum = 0
    delta_cost_sum = 0
    effective_dur_sum = 0
    effective_tokens_sum = 0
    effective_cost_sum = 0
    unknown_pricing_total = 0

    for case in cases:
        key = (case.case_id, dataset_version)
        b_sample = base_by_key.get(key)
        c_sample = cmp_by_key.get(key)
        if b_sample is None or c_sample is None:
            raise KeyError(f"missing paired sample for {key}")
        if comparison_mode == "fork_aligned":
            _validate_fork_lineage(case.case_id, b_sample, c_sample)

        b_eval = evaluate_case(case, b_sample, judge)
        c_eval = evaluate_case(case, c_sample, judge)
        unknown_pricing_total += (
            b_eval.unknown_pricing_spans
            + c_eval.unknown_pricing_spans
            + b_sample.ancestor_unknown_pricing_spans
            + c_sample.ancestor_unknown_pricing_spans
        )
        aligned = _align_case_metrics(comparison_mode, case.case_id, b_sample, b_eval, c_sample, c_eval)

        paired_base_samples.append(b_sample)
        paired_cmp_samples.append(c_sample)
        base_evals.append(b_eval)
        cmp_evals.append(c_eval)

        delta_dur_sum += aligned["delta_duration_ms"]
        delta_tokens_sum += aligned["delta_tokens"]
        delta_cost_sum += aligned["delta_cost_micros"]
        effective_dur_sum += aligned["effective_duration_ms"]
        effective_tokens_sum += aligned["effective_tokens"]
        effective_cost_sum += aligned["effective_cost_micros"]

        case_rows.append({
            "case_id": case.case_id,
            "base_passed": b_eval.passed,
            "compare_passed": c_eval.passed,
            "base_judge_score": b_eval.judge_score,
            "compare_judge_score": c_eval.judge_score,
            **aligned,
        })

    base_metrics = _summarize_version(base_label, paired_base_samples, base_evals)
    cmp_metrics = _summarize_version(compare_label, paired_cmp_samples, cmp_evals)
    total_cases = len(cases)
    pricing_status = "partial_unknown_pricing" if unknown_pricing_total > 0 else "complete"

    return DiffReport(
        dataset_version=dataset_version,
        comparison_mode=comparison_mode,
        base_metrics=base_metrics,
        compare_metrics=cmp_metrics,
        delta_accuracy=cmp_metrics.accuracy - base_metrics.accuracy,
        delta_avg_duration_ms=(delta_dur_sum / total_cases) if total_cases > 0 else 0.0,
        delta_total_tokens=delta_tokens_sum,
        delta_total_cost_micros=delta_cost_sum,
        effective_total_cost_micros=effective_cost_sum,
        effective_avg_duration_ms=(effective_dur_sum / total_cases) if total_cases > 0 else 0.0,
        effective_total_tokens=effective_tokens_sum,
        pricing_status=pricing_status,
        case_results=case_rows,
    )
