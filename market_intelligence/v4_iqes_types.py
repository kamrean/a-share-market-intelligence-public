"""IQES V1.0 core immutable types, exact rational/decimal helpers, strict JSON & Unicode span validation."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from enum import Enum
from fractions import Fraction
import hashlib
import json
import math
from pathlib import Path
from typing import Any, Mapping, Sequence

from .models import Invalid


class Applicability(str, Enum):
    REQUIRED = "REQUIRED"
    OPTIONAL = "OPTIONAL"
    ABSENCE_VERIFIED = "ABSENCE_VERIFIED"
    UNKNOWN = "UNKNOWN"


class GoldStatus(str, Enum):
    GOLD_CONFIRMED = "GOLD_CONFIRMED"
    GOLD_DISPUTED = "GOLD_DISPUTED"
    GOLD_INSUFFICIENT = "GOLD_INSUFFICIENT"


class EntailmentGrade(str, Enum):
    E0 = "E0"
    E1 = "E1"
    E2 = "E2"
    E3 = "E3"
    E4 = "E4"
    EX = "EX"


class MaterialityLevel(str, Enum):
    M0 = "M0"
    M1 = "M1"
    M2 = "M2"
    M3 = "M3"
    M4 = "M4"


class MetricStatus(str, Enum):
    COMPUTED = "COMPUTED"
    NOT_APPLICABLE = "NOT_APPLICABLE"
    INSUFFICIENT_SAMPLE = "INSUFFICIENT_SAMPLE"
    INSUFFICIENT_EVIDENCE = "INSUFFICIENT_EVIDENCE"
    UNOBSERVABLE = "UNOBSERVABLE"
    INVALID_INPUT = "INVALID_INPUT"
    CONFLICT = "CONFLICT"


class CorpusSplit(str, Enum):
    REGRESSION = "regression"
    DEV = "dev"
    SEALED_HOLDOUT = "sealed_holdout"
    PROSPECTIVE = "prospective"


class JudgeMode(str, Enum):
    ABSOLUTE = "absolute"
    PAIRWISE = "pairwise"


class GateVerdict(str, Enum):
    PASS = "PASS"
    BLOCK = "BLOCK"
    INSUFFICIENT_POWER = "INSUFFICIENT_POWER"
    PENDING = "PENDING"
    INDETERMINATE = "INDETERMINATE"


ALLOWED_METRIC_STATUSES: frozenset[str] = frozenset(m.value for m in MetricStatus)
ALLOWED_CORPUS_SPLITS: frozenset[str] = frozenset(c.value for c in CorpusSplit)
ALLOWED_MATERIALITY_LEVELS: tuple[str, ...] = tuple(m.value for m in MaterialityLevel)
ALLOWED_ENTAILMENT_GRADES: frozenset[str] = frozenset(e.value for e in EntailmentGrade)
ALLOWED_GOLD_STATUSES: frozenset[str] = frozenset(g.value for g in GoldStatus)
ALLOWED_APPLICABILITY_STATES: frozenset[str] = frozenset(a.value for a in Applicability)


def _assert_json_finite(obj: Any, *, path: str = "$") -> None:
    """Recursively reject NaN, Infinity, non-string dict keys, and unsupported JSON types."""
    if obj is None or type(obj) is bool or type(obj) is int or type(obj) is str:
        return
    if type(obj) is float:
        if not math.isfinite(obj):
            raise Invalid(f"iqes_non_finite_float:{path}")
        return
    if isinstance(obj, (list, tuple)):
        for idx, item in enumerate(obj):
            _assert_json_finite(item, path=f"{path}[{idx}]")
        return
    if isinstance(obj, Mapping):
        for k, v in obj.items():
            if type(k) is not str:
                raise Invalid(f"iqes_non_string_json_key:{path}")
            _assert_json_finite(v, path=f"{path}.{k}")
        return
    raise Invalid(f"iqes_unsupported_json_type:{path}:{type(obj).__name__}")


def _reject_duplicate_json_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in pairs:
        if k in out:
            raise Invalid(f"iqes_duplicate_json_key:{k}")
        out[k] = v
    return out


def loads_strict_json(raw: str | bytes) -> Any:
    """Parse UTF-8 JSON rejecting duplicate keys, NaN, and Infinity."""
    if isinstance(raw, bytes):
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise Invalid(f"iqes_invalid_utf8_json:{exc}") from None
    elif type(raw) is str:
        text = raw
    else:
        raise Invalid("iqes_json_input_must_be_str_or_bytes")

    def _bad_constant(tok: str) -> Any:
        raise Invalid(f"iqes_invalid_json_constant:{tok}")

    try:
        parsed = json.loads(
            text,
            object_pairs_hook=_reject_duplicate_json_pairs,
            parse_constant=_bad_constant,
        )
    except Invalid:
        raise
    except (json.JSONDecodeError, RecursionError, ValueError) as exc:
        raise Invalid(f"iqes_malformed_json:{exc}") from None
    _assert_json_finite(parsed)
    return parsed


def canonical_json_str(obj: Any) -> str:
    """Deterministic UTF-8 Canonical JSON (sorted keys, compact separators, finite numbers only)."""
    _assert_json_finite(obj)
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def canonical_json_bytes(obj: Any) -> bytes:
    return canonical_json_str(obj).encode("utf-8")


def sha256_bytes(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def sha256_canonical_json(obj: Any) -> str:
    return sha256_bytes(canonical_json_bytes(obj))


def parse_exact_fraction(value: Any, *, field_name: str = "fraction") -> Fraction:
    """Parse strict exact rational value (Fraction, int, Decimal, or canonical string like '17/20' or '0.85').

    Explicitly rejects bool, float (binary rounding loss), NaN/Infinity, zero denominator, and whitespace padding.
    """
    if type(value) is bool:
        raise Invalid(f"iqes_bool_not_allowed_for_{field_name}")
    if isinstance(value, Fraction):
        return value
    if type(value) is int:
        return Fraction(value, 1)
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise Invalid(f"iqes_non_finite_decimal:{field_name}")
        return Fraction(value)
    if type(value) is str:
        if not value or value != value.strip():
            raise Invalid(f"iqes_untrimmed_or_empty_{field_name}")
        try:
            return Fraction(value)
        except (ValueError, ZeroDivisionError) as exc:
            raise Invalid(f"iqes_invalid_{field_name}:{value}:{exc}") from None
    raise Invalid(f"iqes_unsupported_exact_rational_type:{field_name}:{type(value).__name__}")


def format_exact_fraction(frac: Fraction) -> str:
    """Canonical reduced rational string: 'p/q' (always explicit denominator so '17/20', '0/1', '-7/5')."""
    if not isinstance(frac, Fraction):
        raise Invalid("iqes_format_exact_fraction_requires_fraction")
    return f"{frac.numerator}/{frac.denominator}"


def normalize_exact_fraction(value: Any, *, field_name: str = "fraction") -> str:
    return format_exact_fraction(parse_exact_fraction(value, field_name=field_name))


def parse_exact_decimal(value: Any, *, field_name: str = "decimal") -> Decimal:
    if type(value) is bool or type(value) is float:
        raise Invalid(f"iqes_invalid_decimal_type:{field_name}:{type(value).__name__}")
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise Invalid(f"iqes_non_finite_decimal:{field_name}")
        return value
    if type(value) is int:
        return Decimal(value)
    if type(value) is str:
        if not value or value != value.strip():
            raise Invalid(f"iqes_untrimmed_or_empty_{field_name}")
        try:
            d = Decimal(value)
        except InvalidOperation:
            raise Invalid(f"iqes_invalid_decimal:{field_name}:{value}") from None
        if not d.is_finite():
            raise Invalid(f"iqes_non_finite_decimal:{field_name}")
        return d
    raise Invalid(f"iqes_unsupported_decimal_type:{field_name}:{type(value).__name__}")


def validate_unicode_span(
    span: Mapping[str, Any],
    documents: Mapping[str, str],
    *,
    max_quote_chars: int = 240,
    allowed_relations: frozenset[str] = frozenset({"CLAIM", "SUPPORT", "CONTRADICTION", "CONTEXT"}),
) -> "IQSpan":
    """Strictly validate half-open Unicode code-point slice [start, end) against frozen document text."""
    if not isinstance(span, Mapping):
        raise Invalid("iqes_span_not_mapping")
    doc_id = span.get("doc_id")
    if type(doc_id) is not str or doc_id not in documents:
        raise Invalid(f"iqes_span_unknown_document:{doc_id}")
    text = documents[doc_id]
    if type(text) is not str:
        raise Invalid(f"iqes_document_text_not_str:{doc_id}")
    start = span.get("start")
    end = span.get("end")
    if type(start) is not int or type(end) is not int:
        raise Invalid("iqes_span_invalid_offset_type")
    if not (0 <= start < end <= len(text)):
        raise Invalid(f"iqes_span_out_of_range:{doc_id}:{start}:{end}:{len(text)}")
    quote = span.get("quote")
    if type(quote) is not str or not quote.strip():
        raise Invalid("iqes_span_empty_quote")
    if len(quote) > max_quote_chars:
        raise Invalid(f"iqes_span_quote_exceeds_max_chars:{len(quote)}>{max_quote_chars}")
    if text[start:end] != quote:
        raise Invalid("iqes_span_fabricated_or_mismatched_quote")
    relation = span.get("relation")
    if type(relation) is not str or relation not in allowed_relations:
        raise Invalid(f"iqes_span_invalid_relation:{relation}")
    span_id = sha256_canonical_json(
        {"doc_id": doc_id, "start": start, "end": end, "quote": quote, "relation": relation}
    )[:24]
    return IQSpan(
        span_id=f"sp_{span_id}",
        doc_id=doc_id,
        start=start,
        end=end,
        quote=quote,
        relation=relation,
        quote_sha256=sha256_bytes(quote.encode("utf-8")),
    )


@dataclass(frozen=True, slots=True)
class IQSpan:
    span_id: str
    doc_id: str
    start: int
    end: int
    quote: str
    relation: str
    quote_sha256: str


@dataclass(frozen=True, slots=True)
class IQAtom:
    atom_id: str
    subject_id: str
    predicate: str
    object_id: str | None
    value_exact: str | None
    unit: str | None
    period: str | None
    scope: str
    polarity: str
    modality: str
    time_window: str
    evidence_refs: tuple[str, ...]
    source_span_ids: tuple[str, ...]
    parent_claim_id: str | None

    def semantic_key(self) -> tuple[str, str, str | None, str | None, str | None, str, str]:
        """Canonical identity key K(a) = (subject, predicate, object, period, unit, scope, polarity)."""
        return (
            self.subject_id,
            self.predicate,
            self.object_id,
            self.period,
            self.unit,
            self.scope,
            self.polarity,
        )

    def semantic_key_digest(self) -> str:
        return sha256_canonical_json(list(self.semantic_key()))


@dataclass(frozen=True, slots=True)
class MetricSpec:
    metric_id: str
    metric_version: str
    stage: str
    domain: str
    unit_of_analysis: str
    population_definition: str
    eligibility_rule: str
    numerator_rule: str
    denominator_rule: str
    aggregation_rule: str
    missing_policy: str
    zero_denominator_policy: str
    minimum_sample_size: int
    direction: str
    decision_role: str
    anti_goodhart_guard: str
    evidence_requirements: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class MetricResult:
    eval_run_id: str
    metric_id: str
    metric_version: str
    slice_id: str
    numerator_exact: str | None
    denominator_exact: str | None
    value_exact: str | None
    n_eligible: int
    n_evaluated: int
    n_missing: int
    status: str
    population_digest: str
    evidence_manifest_digest: str
    calculation_digest: str
    created_at_utc: str


@dataclass(frozen=True, slots=True)
class FrozenPrediction:
    judgment_id: str
    origin_snapshot_id: str
    subject_id: str
    target_type: str
    observable_metric: str
    comparator: str
    threshold_exact: str | None
    direction: str
    baseline_ref: str | None
    start_at_utc: str
    deadline_utc: str
    invalidation_rule: str
    conflict_rule: str
    settlement_source_ids: tuple[str, ...]
    probability_exact: str | None


@dataclass(frozen=True, slots=True)
class SealEntry:
    sequence_no: int
    schema_version: int
    prev_seal_hash: str
    input_digest: str
    output_digest: str
    actor: str
    created_at_utc: str
    seal_hash: str
    supersedes_seal_hash: str | None = None
    target_table: str = ""
    target_pk: str = ""
