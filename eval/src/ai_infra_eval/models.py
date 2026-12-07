from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
import json
from typing import Any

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


@dataclass(frozen=True)
class EvalCase:
    case_id: str
    dataset_version: str
    category: str
    input_data: dict[str, Any]
    expected_status: str
    required_keys: list[str]
    exact_int_checks: dict[str, int]
    forbidden_substrings: list[str]
    judge_rubric: str


@dataclass
class RunTraceSample:
    case_id: str
    dataset_version: str
    run_id: str
    status: str
    model_id: str
    prompt_version: str
    pricing_version: str
    output: dict[str, Any]
    events: list[dict[str, Any]]
    spans: list[dict[str, Any]]
    forked_from_checkpoint_id: str = ""
    parent_run_id: str = ""
    prefix_duration_ms: int = 0
    prefix_input_tokens: int = 0
    prefix_output_tokens: int = 0
    prefix_cost_micros: int = 0
    ancestor_prefix_duration_ms: int = 0
    ancestor_prefix_input_tokens: int = 0
    ancestor_prefix_output_tokens: int = 0
    ancestor_prefix_cost_micros: int = 0
    ancestor_unknown_pricing_spans: int = 0
    ancestor_pricing_status: str = ""
    fork_side_effect_mode: str = ""
    ancestor_chain: list[dict[str, Any]] = field(default_factory=list)
    checkpoint_prefixes: dict[str, dict[str, int]] = field(default_factory=dict)
    has_checkpoint_prefixes: bool = True
    has_ancestor_prefix: bool = True


@dataclass
class CaseEvaluation:
    case_id: str
    deterministic_passed: bool
    deterministic_failures: list[str]
    judge_score: float
    judge_reason: str
    passed: bool
    duration_ms: int
    input_tokens: int
    output_tokens: int
    cost_micros: int
    unknown_pricing_spans: int = 0


@dataclass
class VersionMetrics:
    label: str
    model_id: str
    prompt_version: str
    pricing_version: str
    total_cases: int
    passed_cases: int
    accuracy: float
    avg_duration_ms: float
    p95_duration_ms: int
    total_input_tokens: int
    total_output_tokens: int
    total_cost_micros: int


@dataclass
class DiffReport:
    dataset_version: str
    comparison_mode: str  # "fork_aligned" or "full_run_paired"
    base_metrics: VersionMetrics
    compare_metrics: VersionMetrics
    delta_accuracy: float
    delta_avg_duration_ms: float
    delta_total_tokens: int
    delta_total_cost_micros: int
    effective_total_cost_micros: int
    effective_avg_duration_ms: float = 0.0
    effective_total_tokens: int = 0
    pricing_status: str = "complete"
    case_results: list[dict[str, Any]] = field(default_factory=list)

    def to_api_payload(self) -> dict[str, Any]:
        return {
            "dataset_version": self.dataset_version,
            "comparison_mode": self.comparison_mode,
            "base_label": self.base_metrics.label,
            "compare_label": self.compare_metrics.label,
            "base_model_id": self.base_metrics.model_id,
            "compare_model_id": self.compare_metrics.model_id,
            "base_prompt_ver": self.base_metrics.prompt_version,
            "compare_prompt_ver": self.compare_metrics.prompt_version,
            "pricing_version": self.compare_metrics.pricing_version or self.base_metrics.pricing_version,
            "case_count": self.base_metrics.total_cases,
            "base_accuracy": round(self.base_metrics.accuracy, 4),
            "compare_accuracy": round(self.compare_metrics.accuracy, 4),
            "summary_payload": {
                "delta_accuracy": round(self.delta_accuracy, 4),
                "delta_avg_duration_ms": round(self.delta_avg_duration_ms, 2),
                "delta_total_tokens": self.delta_total_tokens,
                "delta_total_cost_micros": self.delta_total_cost_micros,
                "effective_avg_duration_ms": round(self.effective_avg_duration_ms, 2),
                "effective_total_tokens": self.effective_total_tokens,
                "effective_total_cost_micros": self.effective_total_cost_micros,
                "pricing_status": self.pricing_status,
                "base": vars(self.base_metrics),
                "compare": vars(self.compare_metrics),
                "cases": self.case_results,
            },
        }
