import argparse
import json
from pathlib import Path

from .client import ControlPlaneClient
from .models import RunTraceSample
from .runner import load_dataset, run_comparison


def _load_samples(path: str, dataset_version: str) -> list[RunTraceSample]:
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    return [
        RunTraceSample(
            case_id=item["case_id"],
            dataset_version=item.get("dataset_version", dataset_version),
            run_id=item["run_id"],
            status=item["status"],
            model_id=item.get("model_id", ""),
            prompt_version=item.get("prompt_version", ""),
            pricing_version=item.get("pricing_version", ""),
            output=item.get("output", {}),
            events=item.get("events", []),
            spans=item.get("spans", []),
            forked_from_checkpoint_id=item.get("forked_from_checkpoint_id", ""),
            parent_run_id=item.get("parent_run_id", ""),
            prefix_duration_ms=int(item.get("prefix_duration_ms", 0)),
            prefix_input_tokens=int(item.get("prefix_input_tokens", 0)),
            prefix_output_tokens=int(item.get("prefix_output_tokens", 0)),
            prefix_cost_micros=int(item.get("prefix_cost_micros", 0)),
        )
        for item in raw
    ]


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
    base_samples = _load_samples(args.base_samples, dataset_version)
    cmp_samples = _load_samples(args.compare_samples, dataset_version)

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
