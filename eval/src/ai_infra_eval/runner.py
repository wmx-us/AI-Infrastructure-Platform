import math
from pathlib import Path

from .judges import DeterministicRubricJudge, LLMJudge, evaluate_deterministic, find_forbidden_substrings
from .models import CaseEvaluation, DiffReport, EvalCase, RunTraceSample, VersionMetrics, loads_lossless


def load_dataset(path: str | Path) -> tuple[str, list[EvalCase]]:
    raw = loads_lossless(Path(path).read_text(encoding="utf-8"))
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
    pricings = {s.pricing_version for s in samples} if samples else set()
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


def _has_incomplete_spans(sample: RunTraceSample) -> bool:
    if sample.ancestor_pricing_status == "incomplete_spans":
        return True
    llm_comp_events = [ev for ev in sample.events if ev.get("EventType") == "llm_call_completed"]
    ok_llm_spans = [
        sp
        for sp in sample.spans
        if (sp.get("SpanKind") or sp.get("span_kind")) == "llm"
        and str(sp.get("Status") or sp.get("status") or "ok") != "error"
    ]
    if len(llm_comp_events) > len(ok_llm_spans):
        return True
    ok_llm_by_step: dict[str, int] = {}
    ok_llm_span_ids: set[str] = set()
    ok_llm_work_keys: set[str] = set()
    for sp in ok_llm_spans:
        step = str(sp.get("StepName") or sp.get("step_name") or "").strip()
        if step:
            ok_llm_by_step[step] = ok_llm_by_step.get(step, 0) + 1
        sid = str(sp.get("SpanID") or sp.get("span_id") or "").strip()
        if sid:
            ok_llm_span_ids.add(sid)
        attrs = sp.get("Attributes") or sp.get("attributes")
        if isinstance(attrs, dict):
            wk = str(attrs.get("work_key") or "").strip()
            if wk:
                ok_llm_work_keys.add(wk)

    llm_comp_by_step: dict[str, int] = {}
    for ev in llm_comp_events:
        step = str(ev.get("StepName") or "").strip()
        if step:
            llm_comp_by_step[step] = llm_comp_by_step.get(step, 0) + 1
        pay = ev.get("Payload")
        if isinstance(pay, dict):
            ev_wk = str(pay.get("work_key") or "").strip()
            ev_sid = str(pay.get("span_id") or "").strip()
            if ev_wk and ev_wk not in ok_llm_work_keys:
                return True
            if ev_sid and ev_sid not in ok_llm_span_ids:
                return True

    if ok_llm_by_step:
        for step, cnt in llm_comp_by_step.items():
            if ok_llm_by_step.get(step, 0) < cnt:
                return True

    has_own_tool_start = any(ev.get("EventType") == "tool_call_started" for ev in sample.events)
    tool_comp_events = [ev for ev in sample.events if ev.get("EventType") == "tool_call_completed"]
    ok_tool_spans = [
        sp
        for sp in sample.spans
        if (sp.get("SpanKind") or sp.get("span_kind")) == "tool"
        and str(sp.get("Status") or sp.get("status") or "ok") != "error"
    ]
    if has_own_tool_start and tool_comp_events and len(ok_tool_spans) < len(tool_comp_events):
        return True
    return False


def _has_missing_fork_prefix(
    comparison_mode: str,
    b_sample: RunTraceSample,
    b_eval: CaseEvaluation,
    c_sample: RunTraceSample,
    c_eval: CaseEvaluation,
) -> bool:
    if comparison_mode == "fork_aligned":
        is_b_anc, is_c_anc, has_lca = _validate_fork_lineage(b_sample.case_id, b_sample, c_sample)
        if is_b_anc and not c_sample.ancestor_chain:
            ckpt_id = c_sample.forked_from_checkpoint_id
            if ckpt_id not in b_sample.checkpoint_prefixes and not b_sample.has_checkpoint_prefixes and b_sample.prefix_cost_micros == 0 and b_eval.cost_micros > 0:
                return True
        elif is_c_anc and not b_sample.ancestor_chain:
            ckpt_id = b_sample.forked_from_checkpoint_id
            if not b_sample.has_ancestor_prefix and (
                not c_sample.has_checkpoint_prefixes
                or ckpt_id not in c_sample.checkpoint_prefixes
                or (c_sample.checkpoint_prefixes.get(ckpt_id, {}).get("cost_micros", 0) == 0 and c_eval.cost_micros > 0 and c_sample.prefix_cost_micros == 0)
            ):
                return True
        elif has_lca and not (b_sample.ancestor_chain and c_sample.ancestor_chain):
            if not b_sample.has_ancestor_prefix or not c_sample.has_ancestor_prefix:
                return True
    else:
        for s in (b_sample, c_sample):
            if s.parent_run_id and not s.has_ancestor_prefix and not s.ancestor_chain and s.ancestor_prefix_cost_micros == 0:
                return True
    return False


def _sample_chain_nodes(sample: RunTraceSample) -> list[dict]:
    nodes = [dict(n) for n in sample.ancestor_chain]
    nodes.append({"run_id": sample.run_id, "child_checkpoint_id": "", "prefix_up_to_child": {}})
    return nodes


def _sum_chain_prefix(nodes: list[dict], end_idx: int) -> tuple[int, int, int]:
    dur = tok = cost = 0
    for i in range(end_idx):
        pref = nodes[i].get("prefix_up_to_child") or {}
        dur += int(pref.get("duration_ms", 0))
        tok += int(pref.get("input_tokens", 0)) + int(pref.get("output_tokens", 0))
        cost += int(pref.get("cost_micros", 0))
    return dur, tok, cost


def _step_rank(step: str) -> int:
    return {"plan_step": 1, "tool_step": 2, "synthesize_step": 3}.get(step, 0)


def _validate_fork_lineage(
    case_id: str, b_sample: RunTraceSample, c_sample: RunTraceSample
) -> tuple[bool, bool, bool]:
    b_ids = [n["run_id"] for n in b_sample.ancestor_chain]
    c_ids = [n["run_id"] for n in c_sample.ancestor_chain]
    is_direct_or_multihop_desc = bool(c_sample.forked_from_checkpoint_id) and (
        c_sample.parent_run_id == b_sample.run_id or b_sample.run_id in c_ids
    )
    is_reverse_ancestor = bool(b_sample.forked_from_checkpoint_id) and (
        b_sample.parent_run_id == c_sample.run_id or c_sample.run_id in b_ids
    )
    has_lca = bool(
        (b_sample.forked_from_checkpoint_id and c_sample.forked_from_checkpoint_id)
        and (
            (b_sample.parent_run_id and b_sample.parent_run_id == c_sample.parent_run_id)
            or bool(set(b_ids) & set(c_ids))
        )
    )
    if not (is_direct_or_multihop_desc or is_reverse_ancestor or has_lca):
        raise ValueError(
            f"fork_aligned mode requires valid parent->fork, multi-hop, or sibling/LCA lineage for case {case_id}: "
            f"base=({b_sample.run_id}, parent={b_sample.parent_run_id}, ckpt={b_sample.forked_from_checkpoint_id}), "
            f"compare=({c_sample.run_id}, parent={c_sample.parent_run_id}, ckpt={c_sample.forked_from_checkpoint_id})"
        )
    return is_direct_or_multihop_desc, is_reverse_ancestor, has_lca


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
    b_anc_dur = b_sample.ancestor_prefix_duration_ms
    b_anc_tok = b_sample.ancestor_prefix_input_tokens + b_sample.ancestor_prefix_output_tokens
    b_anc_cost = b_sample.ancestor_prefix_cost_micros
    c_anc_dur = c_sample.ancestor_prefix_duration_ms
    c_anc_tok = c_sample.ancestor_prefix_input_tokens + c_sample.ancestor_prefix_output_tokens
    c_anc_cost = c_sample.ancestor_prefix_cost_micros

    if comparison_mode == "full_run_paired":
        b_full_dur = b_anc_dur + b_eval.duration_ms
        b_full_tok = b_anc_tok + b_tokens
        b_full_cost = b_anc_cost + b_eval.cost_micros
        c_full_dur = c_anc_dur + c_eval.duration_ms
        c_full_tok = c_anc_tok + c_tokens
        c_full_cost = c_anc_cost + c_eval.cost_micros
        return {
            "delta_duration_ms": c_full_dur - b_full_dur,
            "delta_tokens": c_full_tok - b_full_tok,
            "delta_cost_micros": c_full_cost - b_full_cost,
            "effective_duration_ms": c_full_dur,
            "effective_tokens": c_full_tok,
            "effective_cost_micros": c_full_cost,
        }

    is_b_anc, is_c_anc, _ = _validate_fork_lineage(case_id, b_sample, c_sample)

    if is_b_anc and c_sample.ancestor_chain and b_sample.run_id in [n["run_id"] for n in c_sample.ancestor_chain]:
        c_nodes = _sample_chain_nodes(c_sample)
        b_idx = next(i for i, n in enumerate(c_nodes[:-1]) if n["run_id"] == b_sample.run_id)
        shared_dur, shared_tokens, shared_cost = _sum_chain_prefix(c_nodes, b_idx + 1)
        b_up_to_b_dur, b_up_to_b_tok, b_up_to_b_cost = _sum_chain_prefix(c_nodes, b_idx)
        b_local_dur = max(0, shared_dur - b_up_to_b_dur)
        b_local_tok = max(0, shared_tokens - b_up_to_b_tok)
        b_local_cost = max(0, shared_cost - b_up_to_b_cost)
        mid_dur, mid_tok, mid_cost = _sum_chain_prefix(c_nodes[b_idx + 1 :], len(c_nodes[b_idx + 1 :]) - 1)
        base_post_dur = max(0, b_eval.duration_ms - b_local_dur)
        base_post_tokens = max(0, b_tokens - b_local_tok)
        base_post_cost = max(0, b_eval.cost_micros - b_local_cost)
        cmp_post_dur = mid_dur + c_eval.duration_ms
        cmp_post_tokens = mid_tok + c_tokens
        cmp_post_cost = mid_cost + c_eval.cost_micros
    elif is_c_anc and b_sample.ancestor_chain and c_sample.run_id in [n["run_id"] for n in b_sample.ancestor_chain]:
        b_nodes = _sample_chain_nodes(b_sample)
        c_idx = next(i for i, n in enumerate(b_nodes[:-1]) if n["run_id"] == c_sample.run_id)
        shared_dur, shared_tokens, shared_cost = _sum_chain_prefix(b_nodes, c_idx + 1)
        c_up_to_c_dur, c_up_to_c_tok, c_up_to_c_cost = _sum_chain_prefix(b_nodes, c_idx)
        c_local_dur = max(0, shared_dur - c_up_to_c_dur)
        c_local_tok = max(0, shared_tokens - c_up_to_c_tok)
        c_local_cost = max(0, shared_cost - c_up_to_c_cost)
        mid_dur, mid_tok, mid_cost = _sum_chain_prefix(b_nodes[c_idx + 1 :], len(b_nodes[c_idx + 1 :]) - 1)
        base_post_dur = mid_dur + b_eval.duration_ms
        base_post_tokens = mid_tok + b_tokens
        base_post_cost = mid_cost + b_eval.cost_micros
        cmp_post_dur = max(0, c_eval.duration_ms - c_local_dur)
        cmp_post_tokens = max(0, c_tokens - c_local_tok)
        cmp_post_cost = max(0, c_eval.cost_micros - c_local_cost)
    elif is_b_anc:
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

        shared_dur = b_anc_dur + local_dur
        shared_tokens = b_anc_tok + local_tokens
        shared_cost = b_anc_cost + local_cost

        base_post_dur = max(0, b_eval.duration_ms - local_dur)
        base_post_tokens = max(0, b_tokens - local_tokens)
        base_post_cost = max(0, b_eval.cost_micros - local_cost)
        cmp_post_dur = c_eval.duration_ms
        cmp_post_tokens = c_tokens
        cmp_post_cost = c_eval.cost_micros
    elif is_c_anc:
        ckpt_id = b_sample.forked_from_checkpoint_id
        ckpt_pref = c_sample.checkpoint_prefixes.get(ckpt_id) if c_sample.checkpoint_prefixes else None
        if ckpt_pref is not None:
            local_dur = int(ckpt_pref.get("duration_ms", 0))
            local_tokens = int(ckpt_pref.get("input_tokens", 0)) + int(ckpt_pref.get("output_tokens", 0))
            local_cost = int(ckpt_pref.get("cost_micros", 0))
        else:
            local_dur = c_sample.prefix_duration_ms
            local_tokens = c_sample.prefix_input_tokens + c_sample.prefix_output_tokens
            local_cost = c_sample.prefix_cost_micros

        shared_dur = c_anc_dur + local_dur
        shared_tokens = c_anc_tok + local_tokens
        shared_cost = c_anc_cost + local_cost

        base_post_dur = b_eval.duration_ms
        base_post_tokens = b_tokens
        base_post_cost = b_eval.cost_micros
        cmp_post_dur = max(0, c_eval.duration_ms - local_dur)
        cmp_post_tokens = max(0, c_tokens - local_tokens)
        cmp_post_cost = max(0, c_eval.cost_micros - local_cost)
    elif b_sample.ancestor_chain and c_sample.ancestor_chain:
        b_nodes = _sample_chain_nodes(b_sample)
        c_nodes = _sample_chain_nodes(c_sample)
        common = 0
        while common < len(b_nodes) - 1 and common < len(c_nodes) - 1 and b_nodes[common]["run_id"] == c_nodes[common]["run_id"]:
            common += 1
        lca_idx = common - 1
        lca_anc_dur, lca_anc_tok, lca_anc_cost = _sum_chain_prefix(b_nodes, lca_idx)
        b_lca_pref = b_nodes[lca_idx].get("prefix_up_to_child") or {}
        c_lca_pref = c_nodes[lca_idx].get("prefix_up_to_child") or {}
        b_ld = int(b_lca_pref.get("duration_ms", 0))
        b_lt = int(b_lca_pref.get("input_tokens", 0)) + int(b_lca_pref.get("output_tokens", 0))
        b_lc = int(b_lca_pref.get("cost_micros", 0))
        c_ld = int(c_lca_pref.get("duration_ms", 0))
        c_lt = int(c_lca_pref.get("input_tokens", 0)) + int(c_lca_pref.get("output_tokens", 0))
        c_lc = int(c_lca_pref.get("cost_micros", 0))
        b_step = str(b_nodes[lca_idx].get("child_checkpoint_step", ""))
        c_step = str(c_nodes[lca_idx].get("child_checkpoint_step", ""))
        if _step_rank(c_step) and _step_rank(b_step) and _step_rank(c_step) < _step_rank(b_step):
            s_ld, s_lt, s_lc = c_ld, c_lt, c_lc
        elif _step_rank(b_step) and _step_rank(c_step) and _step_rank(b_step) < _step_rank(c_step):
            s_ld, s_lt, s_lc = b_ld, b_lt, b_lc
        else:
            s_ld, s_lt, s_lc = min(b_ld, c_ld), min(b_lt, c_lt), min(b_lc, c_lc)
        shared_dur = lca_anc_dur + s_ld
        shared_tokens = lca_anc_tok + s_lt
        shared_cost = lca_anc_cost + s_lc
        b_mid_d, b_mid_t, b_mid_c = _sum_chain_prefix(b_nodes[common:], len(b_nodes[common:]) - 1)
        c_mid_d, c_mid_t, c_mid_c = _sum_chain_prefix(c_nodes[common:], len(c_nodes[common:]) - 1)
        base_post_dur = max(0, b_ld - s_ld) + b_mid_d + b_eval.duration_ms
        base_post_tokens = max(0, b_lt - s_lt) + b_mid_t + b_tokens
        base_post_cost = max(0, b_lc - s_lc) + b_mid_c + b_eval.cost_micros
        cmp_post_dur = max(0, c_ld - s_ld) + c_mid_d + c_eval.duration_ms
        cmp_post_tokens = max(0, c_lt - s_lt) + c_mid_t + c_tokens
        cmp_post_cost = max(0, c_lc - s_lc) + c_mid_c + c_eval.cost_micros
    else:
        b_anc_d = b_anc_dur or b_sample.prefix_duration_ms
        c_anc_d = c_anc_dur or c_sample.prefix_duration_ms
        b_anc_t = b_anc_tok or (b_sample.prefix_input_tokens + b_sample.prefix_output_tokens)
        c_anc_t = c_anc_tok or (c_sample.prefix_input_tokens + c_sample.prefix_output_tokens)
        b_anc_c = b_anc_cost or b_sample.prefix_cost_micros
        c_anc_c = c_anc_cost or c_sample.prefix_cost_micros

        if b_sample.forked_from_checkpoint_id == c_sample.forked_from_checkpoint_id:
            shared_dur = b_anc_d or c_anc_d
            shared_tokens = b_anc_t or c_anc_t
            shared_cost = b_anc_c or c_anc_c
        else:
            shared_dur = min(b_anc_d, c_anc_d)
            shared_tokens = min(b_anc_t, c_anc_t)
            shared_cost = min(b_anc_c, c_anc_c)

        base_post_dur = max(0, b_anc_d - shared_dur) + b_eval.duration_ms
        base_post_tokens = max(0, b_anc_t - shared_tokens) + b_tokens
        base_post_cost = max(0, b_anc_c - shared_cost) + b_eval.cost_micros
        cmp_post_dur = max(0, c_anc_d - shared_dur) + c_eval.duration_ms
        cmp_post_tokens = max(0, c_anc_t - shared_tokens) + c_tokens
        cmp_post_cost = max(0, c_anc_c - shared_cost) + c_eval.cost_micros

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
    incomplete_spans = False
    incomplete_prefix = False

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
        if _has_incomplete_spans(b_sample) or _has_incomplete_spans(c_sample):
            incomplete_spans = True
        if _has_missing_fork_prefix(comparison_mode, b_sample, b_eval, c_sample, c_eval):
            if comparison_mode == "fork_aligned":
                raise ValueError(
                    f"missing checkpoint_prefixes metadata for legacy fork_aligned comparison on case {case.case_id}"
                )
            incomplete_prefix = True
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
    pricing_status = (
        "incomplete_spans"
        if incomplete_spans
        else ("incomplete_prefix" if incomplete_prefix else ("partial_unknown_pricing" if unknown_pricing_total > 0 else "complete"))
    )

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
