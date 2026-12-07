import argparse
from decimal import Decimal, InvalidOperation
import json
from pathlib import Path

from .client import ControlPlaneClient
from .models import RunTraceSample
from .runner import load_dataset, run_comparison

_MAX_SAFE_JS_INT = 9007199254740991


def _parse_lossless_float(raw: str) -> int | float:
    try:
        dec = Decimal(raw)
    except InvalidOperation:
        return float(raw)
    if dec.is_finite() and dec == dec.to_integral_value():
        iv = int(dec)
        if abs(iv) > _MAX_SAFE_JS_INT:
            return iv
    return float(raw)


def loads_lossless(raw_text: str) -> object:
    """Decodes JSON while preserving exact integers written as floats/scientific notation
    (e.g. 9007199254740993.0, 9.007199254740993e15, 90071992547409930e-1) beyond 53 bits."""
    return json.loads(raw_text, parse_float=_parse_lossless_float)


def sample_from_record(item: dict, dataset_version: str, fallback_case_id: str = "") -> RunTraceSample:
    """Converts either a flat sample dict or a raw /v1/runs/{id}/eval-export JSON payload into RunTraceSample."""
    if "run" in item and isinstance(item["run"], dict):
        run = item["run"]
        anc = item.get("ancestor_prefix") or {}
        in_pay = run.get("InputPayload") or {}
        raw_cid = item.get("case_id") or (in_pay.get("case_id") if isinstance(in_pay, dict) else "") or fallback_case_id
        return RunTraceSample(
            case_id=str(raw_cid or ""),
            dataset_version=str(item.get("dataset_version", dataset_version)),
            run_id=str(run["ID"]),
            status=str(run["Status"]),
            model_id=str(run.get("ModelID", "")),
            prompt_version=str(run.get("PromptVersion", "")),
            pricing_version=str(run.get("PricingVersion", "")),
            output=run.get("OutputPayload") or {},
            events=item.get("events") or [],
            spans=item.get("spans") or [],
            forked_from_checkpoint_id=str(run.get("ForkedFromCheckpointID", "")),
            parent_run_id=str(run.get("ParentRunID", "")),
            ancestor_prefix_duration_ms=int(anc.get("duration_ms", 0)),
            ancestor_prefix_input_tokens=int(anc.get("input_tokens", 0)),
            ancestor_prefix_output_tokens=int(anc.get("output_tokens", 0)),
            ancestor_prefix_cost_micros=int(anc.get("cost_micros", 0)),
            ancestor_unknown_pricing_spans=int(anc.get("unknown_pricing_spans", 0)),
            ancestor_pricing_status=str(anc.get("pricing_status", "")),
            fork_side_effect_mode=str(run.get("ForkSideEffectMode", "")),
            ancestor_chain=list(item.get("ancestor_chain") or []),
            checkpoint_prefixes=item.get("checkpoint_prefixes") or {},
        )

    anc = item.get("ancestor_prefix") or {}
    return RunTraceSample(
        case_id=str(item.get("case_id") or fallback_case_id),
        dataset_version=str(item.get("dataset_version", dataset_version)),
        run_id=str(item["run_id"]),
        status=str(item["status"]),
        model_id=str(item.get("model_id", "")),
        prompt_version=str(item.get("prompt_version", "")),
        pricing_version=str(item.get("pricing_version", "")),
        output=item.get("output") or {},
        events=item.get("events") or [],
        spans=item.get("spans") or [],
        forked_from_checkpoint_id=str(item.get("forked_from_checkpoint_id", "")),
        parent_run_id=str(item.get("parent_run_id", "")),
        prefix_duration_ms=int(item.get("prefix_duration_ms", 0)),
        prefix_input_tokens=int(item.get("prefix_input_tokens", 0)),
        prefix_output_tokens=int(item.get("prefix_output_tokens", 0)),
        prefix_cost_micros=int(item.get("prefix_cost_micros", 0)),
        ancestor_prefix_duration_ms=int(item.get("ancestor_prefix_duration_ms", anc.get("duration_ms", 0))),
        ancestor_prefix_input_tokens=int(item.get("ancestor_prefix_input_tokens", anc.get("input_tokens", 0))),
        ancestor_prefix_output_tokens=int(item.get("ancestor_prefix_output_tokens", anc.get("output_tokens", 0))),
        ancestor_prefix_cost_micros=int(item.get("ancestor_prefix_cost_micros", anc.get("cost_micros", 0))),
        ancestor_unknown_pricing_spans=int(item.get("ancestor_unknown_pricing_spans", anc.get("unknown_pricing_spans", 0))),
        ancestor_pricing_status=str(item.get("ancestor_pricing_status", anc.get("pricing_status", ""))),
        fork_side_effect_mode=str(item.get("fork_side_effect_mode", "")),
        ancestor_chain=list(item.get("ancestor_chain") or []),
        checkpoint_prefixes=item.get("checkpoint_prefixes") or {},
    )


def _load_samples(path: str, dataset_version: str, default_case_id: str = "") -> list[RunTraceSample]:
    raw = loads_lossless(Path(path).read_text(encoding="utf-8"))
    items = [raw] if isinstance(raw, dict) else raw
    samples = [sample_from_record(item, dataset_version, default_case_id) for item in items]
    if len(samples) > 1 and any(not s.case_id for s in samples):
        raise ValueError(f"batch samples file {path!r} contains record(s) without case_id")
    return samples


def main() -> None:
    parser = argparse.ArgumentParser(description="Run AI Infra evaluation and version diff")
    parser.add_argument("--dataset", required=True, help="Path to business_cases.json")
    parser.add_argument("--base-samples", required=True, help="Path to base run samples JSON")
    parser.add_argument("--compare-samples", required=True, help="Path to compare run samples JSON")
    parser.add_argument("--mode", default="full_run_paired", choices=["full_run_paired", "fork_aligned"])
    parser.add_argument("--base-label", default="baseline")
    parser.add_argument("--compare-label", default="candidate")
    parser.add_argument("--publish-url", default="", help="Optional runtime control plane URL to publish report")
    parser.add_argument("--tenant-id", default="default-tenant")
    parser.add_argument("--bearer-token", default="", help="Optional signed Bearer token when hmac_bearer is enabled")
    args = parser.parse_args()

    dataset_version, cases = load_dataset(args.dataset)
    default_cid = cases[0].case_id if len(cases) == 1 else ""
    base_samples = _load_samples(args.base_samples, dataset_version, default_cid)
    cmp_samples = _load_samples(args.compare_samples, dataset_version, default_cid)

    report = run_comparison(
        dataset_version=dataset_version,
        cases=cases,
        base_samples=base_samples,
        compare_samples=cmp_samples,
        base_label=args.base_label,
        compare_label=args.compare_label,
        comparison_mode=args.mode,
    )
    payload = report.to_api_payload()
    if args.publish_url:
        client = ControlPlaneClient(
            args.publish_url,
            tenant_id=args.tenant_id,
            role="eval_exporter",
            bearer_token=args.bearer_token,
        )
        published = client.publish_report(payload)
        print(json.dumps({"published": published, "report": payload}, indent=2, ensure_ascii=False))
        return

    print(json.dumps(payload, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
