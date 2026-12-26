"""V3 Stage 5a 4D outbound policy gate, license provenance resolver, and sanitized Role 1/2 projections."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import json
from pathlib import Path
import re
from typing import Any, Iterator, Mapping, Sequence
import unicodedata

from .models import Invalid, canonical, digest, text
from .v2_contracts import V2Contract, V2Taxonomy, load_v2_contract, load_v2_taxonomy
from .v3_contracts import V3ExtensionContract, load_v3_extension_contract
from .v3_evaluation import FrozenV3EvalInputs
from .v3_event_resolution import (
    ALLOWED_V3_LLM_ROLES,
    ALLOWED_V3_OUTBOUND_FIELDS,
    POLICY_PURPOSE,
    V3LicenseRule,
    V3OutboundPolicy,
    _IMPACT_WEIGHT,
    _STRICT_V3_EVENT_ID_RE,
    _V3_LEAK_RE,
    _has_forbidden_control_or_bidi,
    compress_and_select_prompt_events,
    default_v3_outbound_policy_dict,
    load_v3_outbound_policy,
)
from .v3_event_store import V3EventStore, strip_stock_codes_for_sector_aggregation
from .v3_formulas import V3FormulaBundle, V3FormulaComponent
from .v3_market_store import V3MarketStore
from .v3_transport import _collect_text_variants, guard_secret_reflection, normalize_utc_key

_BENCHMARK_SYMBOLS = frozenset({"000001.SH", "399001.SZ", "399006.SZ"})
_UNTRACEABLE_LICENSE = "__untraceable_license__"
_LOCAL_EVAL_LICENSE = "personal_local_table"

_CORE_ROLE1_FIELDS = (
    "market_short_core",
    "sector_short_core",
    "sector_max_allowed_level",
)
_CORE_ROLE2_FIELDS = (
    "market_short_core",
    "sector_short_core",
    "sector_max_allowed_level",
    "sector_risk_flags",
    "role1_draft_projection",
)
_BENCHMARK_TOKEN_RE = re.compile(r"\b(?:000001\.SH|399001\.SZ|399006\.SZ)\b")
_SINGLE_DECIMAL_RE = re.compile(r"(?<![\d.])-?\d+\.\d+(?![\d.])")


@dataclass(frozen=True)
class V3OutboundGateBundle:
    """Result of V3 4D outbound intersection and sanitized projection construction."""

    allow_role1_llm: bool
    allow_role2_llm: bool
    overall_mode: str
    policy_digest: str
    recipient: str
    purpose: str
    field_decisions: dict[str, dict[str, Any]]
    core_denials: tuple[str, ...]
    optional_omitted_fields: dict[str, list[str]]
    stripped_event_ids: tuple[str, ...]
    stripped_licenses: tuple[str, ...]
    stripped_events_detail: tuple[dict[str, Any], ...]
    allowed_event_ids: tuple[str, ...]
    role1_projection: dict[str, Any] | None
    role2_base_projection: dict[str, Any] | None
    event_id_map: dict[str, dict[str, Any]]
    forbidden_tokens: tuple[str, ...]


@contextmanager
def _managed_market_ro(
    market_store: str | Path | V3MarketStore,
    *,
    taxonomy: V2Taxonomy,
    v3_contract: V3ExtensionContract,
) -> Iterator[V3MarketStore]:
    if isinstance(market_store, V3MarketStore):
        yield market_store
        return
    opened = V3MarketStore.open_readonly(market_store, taxonomy=taxonomy, contract=v3_contract)
    try:
        yield opened
    finally:
        opened.close()


@contextmanager
def _managed_event_ro(
    event_store: str | Path | V3EventStore,
    *,
    taxonomy: V2Taxonomy,
) -> Iterator[V3EventStore]:
    if isinstance(event_store, V3EventStore):
        yield event_store
        return
    opened = V3EventStore.open_readonly(event_store, taxonomy=taxonomy)
    try:
        yield opened
    finally:
        opened.close()


def _assert_v3_outbound_contract_invariants(v3_contract: V3ExtensionContract) -> dict[str, Any]:
    ob = v3_contract.outbound_policy_v3
    if ob.get("allow_empty_license_set") is not False:
        raise Invalid("v3_contract_violation_allow_empty_license_set")
    if ob.get("default_unknown_license") != "deny":
        raise Invalid("v3_contract_violation_default_unknown_license")
    if ob.get("single_noncore_event_source_denial_mode") != "strip_source_only":
        raise Invalid("v3_contract_violation_strip_source_only")
    return dict(ob)


def resolve_market_batch_licenses(
    market_store: str | Path | V3MarketStore,
    batch_ids: Sequence[str],
    *,
    taxonomy: V2Taxonomy | None = None,
    v3_contract: V3ExtensionContract | None = None,
) -> dict[str, str]:
    """Resolve `batch_id -> source_license` from V3MarketStore; missing/blank values map to untraceable sentinel."""
    clean_ids = sorted({str(b).strip() for b in batch_ids if b is not None and str(b).strip()})
    if not clean_ids:
        return {}
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    v3_con = v3_contract if v3_contract is not None else load_v3_extension_contract(v2_taxonomy=tax)
    out: dict[str, str] = {}
    with _managed_market_ro(market_store, taxonomy=tax, v3_contract=v3_con) as m_store:
        placeholders = ",".join("?" for _ in clean_ids)
        rows = m_store.db.execute(
            f"SELECT batch_id, source_license FROM v3_market_batches WHERE batch_id IN ({placeholders})",
            tuple(clean_ids),
        ).fetchall()
        found = {str(r["batch_id"]): str(r["source_license"] or "").strip() for r in rows}
    for bid in clean_ids:
        lic = found.get(bid, "")
        out[bid] = lic if lic else _UNTRACEABLE_LICENSE
    return out


def _licenses_from_input_refs(
    refs: Sequence[Mapping[str, Any]],
    batch_lic_map: Mapping[str, str],
) -> set[str]:
    lics: set[str] = set()
    for ref in refs:
        if not isinstance(ref, Mapping):
            lics.add(_UNTRACEABLE_LICENSE)
            continue
        explicit_lic = str(ref.get("source_license") or "").strip()
        bid = str(ref.get("batch_id") or "").strip()
        if bid:
            resolved = batch_lic_map.get(bid, _UNTRACEABLE_LICENSE)
            lics.add(resolved)
            if explicit_lic and explicit_lic != resolved:
                lics.add(explicit_lic)
        elif explicit_lic:
            lics.add(explicit_lic)
        else:
            lics.add(_UNTRACEABLE_LICENSE)
    return lics


def _check_4d_field_role_permission(
    *,
    policy: V3OutboundPolicy,
    field_name: str,
    role: str,
    licenses: Sequence[str],
    expected_recipient: str = "deepseek_api",
) -> tuple[bool, list[str]]:
    """Fail-closed 4D check: non-empty licenses required, unknown=deny, recipient/purpose/role/field must all match."""
    if field_name not in ALLOWED_V3_OUTBOUND_FIELDS:
        raise Invalid(f"unknown_v3_outbound_field:{field_name}")
    if role not in ALLOWED_V3_LLM_ROLES:
        raise Invalid(f"unknown_v3_outbound_role:{role}")
    denials: list[str] = []
    if policy.recipient != expected_recipient:
        denials.append(f"{role}:{field_name}:recipient_mismatch:{policy.recipient}")
    if policy.purpose != POLICY_PURPOSE:
        denials.append(f"{role}:{field_name}:purpose_mismatch:{policy.purpose}")
    clean_lics = [str(x).strip() for x in licenses]
    if not clean_lics:
        denials.append(f"{role}:{field_name}:empty_license_set_denied")
        return False, denials
    if any(not lic or lic == _UNTRACEABLE_LICENSE for lic in clean_lics):
        denials.append(f"{role}:{field_name}:untraceable_or_empty_license_denied")
        return False, denials

    for lic in sorted(set(clean_lics)):
        rule = policy.licenses.get(lic)
        if rule is None:
            denials.append(f"{role}:{field_name}:unknown_license_denied:{lic}")
            continue
        if rule.recipient != expected_recipient:
            denials.append(f"{role}:{field_name}:rule_recipient_mismatch:{lic}")
        if rule.purpose != POLICY_PURPOSE:
            denials.append(f"{role}:{field_name}:rule_purpose_mismatch:{lic}")
        if not rule.allow_external_model_input:
            denials.append(f"{role}:{field_name}:external_model_input_denied:{lic}")
        if role not in rule.allowed_roles:
            denials.append(f"{role}:{field_name}:role_denied:{lic}")
        if field_name not in rule.allowed_fields:
            denials.append(f"{role}:{field_name}:field_denied:{lic}")
    return len(denials) == 0, denials


def _parse_evidence_sectors(row: Mapping[str, Any]) -> list[str]:
    raw_secs = row.get("parsed_impact_sectors")
    if raw_secs is None and row.get("parsed_impact_sectors_json"):
        try:
            raw_secs = json.loads(str(row["parsed_impact_sectors_json"]))
        except Exception:
            raw_secs = ()
    return [str(s).strip() for s in (raw_secs or ()) if str(s).strip()]


def _extract_forbidden_snippets(raw_text: str) -> list[str]:
    cleaned = strip_stock_codes_for_sector_aggregation(str(raw_text or "")).strip()
    if len(cleaned) < 6:
        return []
    snips = [cleaned[:48]]
    if len(cleaned) > 48:
        snips.append(cleaned[-48:])
    return snips


def strip_and_rebuild_events_for_roles(
    *,
    raw_events: Sequence[Mapping[str, Any]],
    policy: V3OutboundPolicy,
    roles: Sequence[str] = ("role1_analyst_llm", "role2_risk_reviewer_llm"),
    field_name: str = "event_summary",
    expected_recipient: str = "deepseek_api",
    cluster_threshold: int = 6,
    max_events: int = 25,
) -> dict[str, Any]:
    """Defense 4: strip denied evidence per-row, rebuild mixed events from allowed rows ONLY, then cluster & cap."""
    allowed_rebuilt: list[dict[str, Any]] = []
    stripped_event_ids: list[str] = []
    stripped_licenses: set[str] = set()
    stripped_detail: list[dict[str, Any]] = []
    allowed_licenses: set[str] = set()
    forbidden_tokens: list[str] = []

    for ev in raw_events:
        eid = str(ev.get("event_id") or "").strip()
        ev_rows = list(ev.get("evidence") or ())
        if not ev_rows:
            stripped_event_ids.append(eid)
            stripped_detail.append({"event_id": eid, "mode": "full_strip", "reasons": ["empty_evidence_license_set"]})
            continue

        raw_lics = [str(r.get("source_license") or "").strip() for r in ev_rows]
        if any(not lic for lic in raw_lics):
            stripped_event_ids.append(eid)
            stripped_detail.append({"event_id": eid, "mode": "full_strip", "reasons": ["blank_evidence_license"]})
            continue

        permitted_rows: list[Mapping[str, Any]] = []
        denied_rows: list[Mapping[str, Any]] = []
        row_reasons: list[str] = []

        for r in ev_rows:
            lic = str(r.get("source_license") or "").strip()
            ok_all = True
            for role in roles:
                ok_r, den_r = _check_4d_field_role_permission(
                    policy=policy,
                    field_name=field_name,
                    role=role,
                    licenses=(lic,),
                    expected_recipient=expected_recipient,
                )
                if not ok_r:
                    ok_all = False
                    row_reasons.extend(den_r)
            if ok_all:
                permitted_rows.append(r)
            else:
                denied_rows.append(r)
                stripped_licenses.add(lic)
                for txt_field in ("title", "summary"):
                    forbidden_tokens.extend(_extract_forbidden_snippets(str(r.get(txt_field) or "")))

        if not permitted_rows:
            stripped_event_ids.append(eid)
            stripped_detail.append(
                {
                    "event_id": eid,
                    "mode": "full_strip",
                    "stripped_licenses": sorted({str(r.get("source_license") or "") for r in denied_rows}),
                    "reasons": sorted(set(row_reasons)),
                }
            )
            continue

        for pr in permitted_rows:
            allowed_licenses.add(str(pr.get("source_license") or "").strip())

        if not denied_rows:
            rebuilt = dict(ev)
            rebuilt["evidence"] = list(permitted_rows)
            rebuilt["permitted_licenses"] = sorted({str(r.get("source_license") or "").strip() for r in permitted_rows})
            rebuilt["was_partially_stripped"] = False
            allowed_rebuilt.append(rebuilt)
        else:
            # Rebuild every projected field strictly from permitted raw evidence rows BEFORE clustering/truncation
            perm_sectors: list[str] = []
            seen_sec: set[str] = set()
            for pr in permitted_rows:
                for sc in _parse_evidence_sectors(pr):
                    if sc not in seen_sec:
                        seen_sec.add(sc)
                        perm_sectors.append(sc)
            lead_perm = permitted_rows[-1]
            perm_impact = "unknown"
            best_w = -1
            for pr in permitted_rows:
                cand_imp = str(pr.get("parsed_impact_level") or "unknown")
                cand_w = _IMPACT_WEIGHT.get(cand_imp, 0)
                if cand_w > best_w:
                    best_w = cand_w
                    perm_impact = cand_imp if cand_imp in _IMPACT_WEIGHT else "unknown"
            perm_date = None
            perm_prec = "unknown"
            for pr in reversed(permitted_rows):
                if pr.get("parsed_event_date"):
                    perm_date = pr.get("parsed_event_date")
                    perm_prec = str(pr.get("parsed_date_precision") or "unknown")
                    break
            perm_dirs = {
                str(pr.get("parsed_direction"))
                for pr in permitted_rows
                if pr.get("parsed_direction") in ("positive", "negative", "neutral", "mixed")
            }
            if len(perm_dirs) == 1:
                perm_dir = next(iter(perm_dirs))
            elif len(perm_dirs) > 1:
                perm_dir = "mixed"
            else:
                perm_dir = "unknown"
            perm_tiers = {str(pr.get("source_tier") or "") for pr in permitted_rows}
            perm_tier = "tier_a_official" if "tier_a_official" in perm_tiers else "tier_b_fast_news"
            perm_dates = {str(pr.get("parsed_event_date")) for pr in permitted_rows if pr.get("parsed_event_date")}
            perm_conflict = (len(perm_dirs) > 1) or (len(perm_dates) > 1)
            perm_has_tier_a_occurrence = any(
                str(pr.get("source_tier") or "") == "tier_a_official"
                and bool(pr.get("has_occurrence_cue"))
                and not bool(pr.get("has_rumor_cue"))
                for pr in permitted_rows
            )
            orig_status = str(ev.get("effective_status") or "scheduled")
            if orig_status == "confirmed" and not perm_has_tier_a_occurrence:
                rebuilt_status = "needs_verification"
            else:
                rebuilt_status = orig_status

            rebuilt = dict(ev)
            rebuilt["evidence"] = list(permitted_rows)
            rebuilt["title"] = str(lead_perm.get("title") or "")
            rebuilt["summary"] = str(lead_perm.get("summary") or "")
            rebuilt["impact_sectors"] = perm_sectors
            rebuilt["impact_level"] = perm_impact
            rebuilt["effective_event_date"] = perm_date
            rebuilt["effective_date_precision"] = perm_prec
            rebuilt["direction"] = perm_dir
            rebuilt["effective_direction"] = perm_dir
            rebuilt["effective_status"] = rebuilt_status
            rebuilt["effective_conflict"] = perm_conflict
            rebuilt["source_tier"] = perm_tier
            rebuilt["permitted_licenses"] = sorted({str(r.get("source_license") or "").strip() for r in permitted_rows})
            rebuilt["was_partially_stripped"] = True
            allowed_rebuilt.append(rebuilt)
            stripped_detail.append(
                {
                    "event_id": eid,
                    "mode": "partial_strip_rebuilt",
                    "stripped_licenses": sorted({str(r.get("source_license") or "") for r in denied_rows}),
                    "kept_licenses": rebuilt["permitted_licenses"],
                    "reasons": sorted(set(row_reasons)),
                }
            )

    # Ensure forbidden_tokens never accidentally include text that legitimately belongs to a kept evidence row
    kept_text_corpus = "\n".join(
        f"{str(ev.get('title') or '')}\n{str(ev.get('summary') or '')}" for ev in allowed_rebuilt
    )
    safe_forbidden = tuple(
        sorted({tok for tok in forbidden_tokens if tok and tok not in kept_text_corpus})
    )

    compressed = compress_and_select_prompt_events(
        allowed_rebuilt,
        cluster_threshold=int(cluster_threshold),
        max_events=int(max_events),
    )
    return {
        "rebuilt_allowed_events": allowed_rebuilt,
        "selected_prompt_events": compressed,
        "allowed_event_ids": sorted(str(e["event_id"]) for e in allowed_rebuilt),
        "allowed_licenses": sorted(allowed_licenses),
        "stripped_event_ids": sorted(set(stripped_event_ids)),
        "stripped_licenses": sorted(stripped_licenses),
        "stripped_detail": stripped_detail,
        "forbidden_tokens": safe_forbidden,
    }


def sanitize_role2_hit_rates(
    raw_hit_rates: Mapping[str, Any] | None,
    *,
    min_bucket_samples: int = 15,
    expected_as_of_utc: str | None = None,
) -> dict[str, Any]:
    """Defense 9: enforce N>=15 bucket guardrail so Role 2 never receives small-sample percentages."""
    if type(min_bucket_samples) is not int or min_bucket_samples < 15:
        raise Invalid(f"role2_min_bucket_samples_too_low:{min_bucket_samples}")
    norm_expected = normalize_utc_key(expected_as_of_utc) if expected_as_of_utc is not None else None
    if raw_hit_rates is None:
        return {
            "status": "insufficient_sample",
            "label": "insufficient_sample(0)",
            "min_bucket_samples": min_bucket_samples,
            "record_kind_filter": "formal",
            "as_of_utc": norm_expected,
            "total_dedup_samples": 0,
            "by_level": {},
            "by_side": {},
        }
    rk = str(raw_hit_rates.get("record_kind_filter") or raw_hit_rates.get("record_kind") or "")
    if rk != "formal":
        raise Invalid(f"role2_hit_rates_must_be_formal:{rk}")
    if norm_expected is not None:
        got_cutoff = raw_hit_rates.get("as_of_utc")
        if got_cutoff is None or normalize_utc_key(str(got_cutoff)) != norm_expected:
            raise Invalid("role2_hit_rates_as_of_mismatch")

    def _sanitize_bucket_map(raw_map: Any) -> tuple[dict[str, dict[str, Any]], bool]:
        if not isinstance(raw_map, Mapping):
            return {}, False
        cleaned: dict[str, dict[str, Any]] = {}
        has_sufficient = False
        for b_key, b_val in sorted(raw_map.items()):
            if not isinstance(b_val, Mapping):
                continue
            raw_n = b_val.get("sample_count", 0)
            n = int(raw_n) if type(raw_n) is int and raw_n >= 0 else 0
            b_status = str(b_val.get("status") or "")
            if n < min_bucket_samples or b_status not in ("sufficient", "ok"):
                # Strictly withhold all percentages / hit rates / averages below N=15
                cleaned[str(b_key)] = {
                    "status": "insufficient_sample",
                    "label": f"insufficient_sample({n})",
                    "sample_count": n,
                }
            else:
                has_sufficient = True
                entry: dict[str, Any] = {
                    "status": "sufficient",
                    "sample_count": n,
                }
                for safe_k in (
                    "hit_count",
                    "hit_rate",
                    "precision",
                    "false_positive_rate",
                    "false_negative_rate",
                    "avg_excess_return",
                ):
                    if safe_k in b_val and b_val[safe_k] is not None:
                        entry[safe_k] = b_val[safe_k]
                cleaned[str(b_key)] = entry
        return cleaned, has_sufficient

    by_level, lvl_ok = _sanitize_bucket_map(raw_hit_rates.get("by_level"))
    by_side, side_ok = _sanitize_bucket_map(raw_hit_rates.get("by_side"))
    # Optional fallback if caller passed flat "buckets"
    if not by_level and not by_side and isinstance(raw_hit_rates.get("buckets"), Mapping):
        by_side, side_ok = _sanitize_bucket_map(raw_hit_rates.get("buckets"))

    total_dedup = raw_hit_rates.get("total_dedup_samples", 0)
    safe_total = int(total_dedup) if type(total_dedup) is int and total_dedup >= 0 else 0
    any_mature = lvl_ok or side_ok
    return {
        "status": "sufficient" if any_mature else "insufficient_sample",
        "label": None if any_mature else f"insufficient_sample({safe_total})",
        "min_bucket_samples": min_bucket_samples,
        "record_kind_filter": "formal",
        "as_of_utc": norm_expected if norm_expected is not None else raw_hit_rates.get("as_of_utc"),
        "total_dedup_samples": safe_total,
        "by_level": by_level,
        "by_side": by_side,
    }


def _collect_component_batch_ids(components: Sequence[V3FormulaComponent]) -> list[str]:
    bids: list[str] = []
    for comp in components:
        for ref in comp.input_refs:
            bid = str(ref.get("batch_id") or "").strip()
            if bid:
                bids.append(bid)
    return bids


def _extract_v3_field_payloads_and_licenses(
    *,
    frozen: FrozenV3EvalInputs,
    v3_bundle: V3FormulaBundle,
    market_store: str | Path | V3MarketStore,
    allowed_event_ids: set[str],
    allowed_event_licenses: set[str],
    role0_triage_summary: Mapping[str, Any] | None,
    sanitized_hit_rates: Mapping[str, Any] | None,
    taxonomy: V2Taxonomy,
    v3_contract: V3ExtensionContract,
) -> dict[str, tuple[Any, tuple[str, ...], bool]]:
    """Return mapping `field -> (sanitized_payload, resolved_licenses, has_data)` for all 9 optional fields."""
    all_v3_comps: list[V3FormulaComponent] = [
        *v3_bundle.f15_valuation.values(),
        v3_bundle.f16_macro_regime,
        *v3_bundle.f17_event_ar.values(),
        *v3_bundle.f18_event_car.values(),
        *v3_bundle.f19_tr_atr14.values(),
        *v3_bundle.f20_intraday_shadow.values(),
        v3_bundle.f21_market_breadth,
        *v3_bundle.f22_constituent_dispersion.values(),
        *v3_bundle.f23_flow_proxy.values(),
    ]
    all_bids = _collect_component_batch_ids(all_v3_comps)
    for d_meta in frozen.market_batch_lineage.values():
        if isinstance(d_meta, Mapping):
            for dom_info in d_meta.values():
                if isinstance(dom_info, Mapping) and dom_info.get("batch_id"):
                    all_bids.append(str(dom_info["batch_id"]))
    batch_lic_map = resolve_market_batch_licenses(
        market_store,
        all_bids,
        taxonomy=taxonomy,
        v3_contract=v3_contract,
    )

    out: dict[str, tuple[Any, tuple[str, ...], bool]] = {}

    # 1. long_window_aux (V2 F1_20d / F2_20d / F4 / F5 / F11)
    core_market_lics: set[str] = set()
    for sym_map in frozen.snapshot.benchmarks_by_symbol.values():
        for b_row in sym_map.values():
            lic = str(b_row.source_license or "").strip()
            core_market_lics.add(lic if lic else _UNTRACEABLE_LICENSE)
    for m_row in frozen.snapshot.market_by_date.values():
        lic = str(m_row.source_license or "").strip()
        core_market_lics.add(lic if lic else _UNTRACEABLE_LICENSE)
    for p_row in frozen.snapshot.sector_panels_by_date.values():
        lic = str(p_row.source_license or "").strip()
        core_market_lics.add(lic if lic else _UNTRACEABLE_LICENSE)
    mf = v3_bundle.v2_bundle.market_components
    long_aux_payload = {
        "f1_ret_20d": mf["f1_ret_20d"].value if "f1_ret_20d" in mf else None,
        "f2_ratio_20d": mf["f2_ratio_20d"].value if "f2_ratio_20d" in mf else None,
        "f4_bias_20d": mf["f4_bias_20d"].value if "f4_bias_20d" in mf else None,
        "f4_bias_60d": mf["f4_bias_60d"].value if "f4_bias_60d" in mf else None,
        "f4_ma_bullish_alignment": mf["f4_ma_bullish_alignment"].value if "f4_ma_bullish_alignment" in mf else None,
        "f5_log_vol_20d": mf["f5_log_vol_20d"].value if "f5_log_vol_20d" in mf else None,
        "f5_max_drawdown_20d": mf["f5_max_drawdown_20d"].value if "f5_max_drawdown_20d" in mf else None,
    }
    has_long = any(v is not None for v in long_aux_payload.values())
    out["long_window_aux"] = (long_aux_payload, tuple(sorted(core_market_lics)), has_long)

    # 2. macro_delta (F14)
    macro_lics: set[str] = set()
    for ms in frozen.snapshot.macro_series:
        lic = str(ms.source_license or "").strip()
        macro_lics.add(lic if lic else _UNTRACEABLE_LICENSE)
    macro_payload = {
        sid: {
            "status": comp.status,
            "value": comp.value,
            "unit": comp.unit,
            "reason_code": comp.reason_code,
        }
        for sid, comp in sorted(v3_bundle.f14_macro.items())
    }
    out["macro_delta"] = (macro_payload, tuple(sorted(macro_lics)), bool(macro_payload))

    # 3. v3_macro_regime (F16)
    f16 = v3_bundle.f16_macro_regime
    f16_lics = set(macro_lics) | _licenses_from_input_refs(f16.input_refs, batch_lic_map)
    f16_payload = {
        "status": f16.status,
        "regime": f16.value,
        "reason_code": f16.reason_code,
        "details": {
            k: v
            for k, v in f16.details.items()
            if k not in ("source_id", "source_license", "batch_id", "run_id", "batch_digest", "evidence_id")
        },
    }
    out["v3_macro_regime"] = (f16_payload, tuple(sorted(f16_lics)), f16.status == "ok")

    # 4. v3_ohlc_risk_flags (F19 + F20)
    f19_ok = {sc: c for sc, c in v3_bundle.f19_tr_atr14.items() if c.status == "ok"}
    f20_ok = {sc: c for sc, c in v3_bundle.f20_intraday_shadow.items() if c.status == "ok"}
    ohlc_comps = [*f19_ok.values(), *f20_ok.values()]
    ohlc_lics = _licenses_from_input_refs([r for c in ohlc_comps for r in c.input_refs], batch_lic_map)
    ohlc_payload = {
        "f19_tr_atr14": {
            sc: {
                "value": c.value,
                "unit": c.unit,
                "vol_expansion": c.details.get("tr_to_atr14") if c.details.get("tr_to_atr14") is not None else c.value,
            }
            for sc, c in sorted(f19_ok.items())
        },
        "f20_intraday_shadow": {
            sc: {
                "value": c.value,
                "amplitude_ratio": c.details.get("intraday_amplitude"),
                "upper_shadow_ratio": c.details.get("upper_shadow_ratio"),
                "distribution_trap_flag": bool(c.details.get("distribution_trap_warning")),
            }
            for sc, c in sorted(f20_ok.items())
        },
    }
    out["v3_ohlc_risk_flags"] = (ohlc_payload, tuple(sorted(ohlc_lics)), bool(ohlc_comps))

    # 5. v3_valuation_pct (F15)
    f15_ok = {sc: c for sc, c in v3_bundle.f15_valuation.items() if c.status == "ok"}
    val_lics = _licenses_from_input_refs([r for c in f15_ok.values() for r in c.input_refs], batch_lic_map)
    val_payload = {
        sc: {
            "pe_pct": c.details.get("pe_percentile"),
            "pb_pct": c.details.get("pb_percentile"),
            "valuation_flag": c.details.get("risk_flag"),
            "sample_count": c.sample_count,
        }
        for sc, c in sorted(f15_ok.items())
    }
    out["v3_valuation_pct"] = (val_payload, tuple(sorted(val_lics)), bool(f15_ok))

    # 6. v3_breadth_flow (F21 + F22 + F23)
    f21 = v3_bundle.f21_market_breadth
    f22_ok = {sc: c for sc, c in v3_bundle.f22_constituent_dispersion.items() if c.status == "ok"}
    f23_ok = {fk: c for fk, c in v3_bundle.f23_flow_proxy.items() if c.status == "ok"}
    bf_comps: list[V3FormulaComponent] = []
    if f21.status == "ok":
        bf_comps.append(f21)
    bf_comps.extend(f22_ok.values())
    bf_comps.extend(f23_ok.values())
    bf_lics = _licenses_from_input_refs([r for c in bf_comps for r in c.input_refs], batch_lic_map)
    bf_payload = {
        "f21_market_breadth": (
            {
                "value": f21.value,
                "advancing_sectors": f21.details.get("up_count"),
                "declining_sectors": f21.details.get("down_count"),
                "flat_sectors": f21.details.get("flat_count"),
                "top5_turnover_share": f21.details.get("top5_turnover_concentration"),
            }
            if f21.status == "ok"
            else None
        ),
        "f22_constituent_dispersion": {
            sc: {
                "advancing_ratio": c.details.get("constituent_up_ratio"),
                "return_dispersion": c.details.get("dispersion_p90_p10") if c.details.get("dispersion_p90_p10") is not None else c.value,
                "constituent_count": c.sample_count,
            }
            for sc, c in sorted(f22_ok.items())
        },
        "f23_flow_proxy": {
            fk: {
                "delta_cny": c.value,
                "disclosure_tag": c.details.get("disclosure_tag"),
                "curr_value_cny": c.details.get("curr_value_cny"),
            }
            for fk, c in sorted(f23_ok.items())
        },
    }
    out["v3_breadth_flow"] = (bf_payload, tuple(sorted(bf_lics)), bool(bf_comps))

    # 7. v3_event_study (F17 + F18, strictly filtered to allowed_event_ids!)
    f17_ok = {
        k: c
        for k, c in v3_bundle.f17_event_ar.items()
        if c.status == "ok" and str(c.details.get("event_id") or "") in allowed_event_ids
    }
    f18_ok = {
        k: c
        for k, c in v3_bundle.f18_event_car.items()
        if c.status == "ok" and str(c.details.get("event_id") or "") in allowed_event_ids
    }
    es_comps = [*f17_ok.values(), *f18_ok.values()]
    es_lics = _licenses_from_input_refs([r for c in es_comps for r in c.input_refs], batch_lic_map) | set(
        allowed_event_licenses if es_comps else ()
    )
    es_payload = {
        "f17_event_ar": {
            k: {
                "event_id": c.details.get("event_id"),
                "sector_code": c.details.get("sector_code"),
                "value": c.value,
                "window_end": c.window_end,
            }
            for k, c in sorted(f17_ok.items())
        },
        "f18_event_car": {
            k: {
                "event_id": c.details.get("event_id"),
                "sector_code": c.details.get("sector_code"),
                "car_3": c.details.get("car_3"),
                "car_5": c.details.get("car_5"),
                "car_5_status": c.details.get("car_5_status"),
                "value": c.value,
            }
            for k, c in sorted(f18_ok.items())
        },
    }
    out["v3_event_study"] = (es_payload, tuple(sorted(es_lics)), bool(es_comps))

    # 8. v3_mature_hit_rate (Role 2 only; local formal eval ledger license)
    has_hit_rates = sanitized_hit_rates is not None
    out["v3_mature_hit_rate"] = (
        dict(sanitized_hit_rates) if sanitized_hit_rates is not None else None,
        (_LOCAL_EVAL_LICENSE,) if has_hit_rates else (),
        has_hit_rates,
    )

    # 9. role0_triage_projection (strictly filtered to allowed_event_ids; NEVER marks confirmed)
    r0_items_clean: list[dict[str, Any]] = []
    if role0_triage_summary is not None:
        raw_items = role0_triage_summary.get("triage_items") or ()
        for it in raw_items:
            if not isinstance(it, Mapping):
                continue
            eid = str(it.get("event_id") or "").strip()
            if eid not in allowed_event_ids:
                continue
            r0_items_clean.append(
                {
                    "event_id": eid,
                    "proposed_impact_level": str(it.get("proposed_impact_level") or "unknown"),
                    "proposed_direction": str(it.get("proposed_direction") or "unknown"),
                    "proposed_sectors": list(it.get("proposed_sectors") or ()),
                    "rationale": strip_stock_codes_for_sector_aggregation(str(it.get("rationale") or ""))[:80],
                    "unconfirmed_pending_human": True,
                }
            )
    r0_lics = tuple(sorted(allowed_event_licenses)) if r0_items_clean else ()
    out["role0_triage_projection"] = (r0_items_clean, r0_lics, bool(r0_items_clean))

    return out


def scan_v3_outbound_payload(
    payload: Any,
    *,
    active_secrets: Sequence[str] = (),
    forbidden_tokens: Sequence[str] = (),
    allowed_event_ids: Sequence[str] = (),
) -> None:
    """Fail-closed scanner for outbound Role 1 / Role 2 JSON payloads (secrets, URLs, paths, sources, stock codes)."""
    guard_secret_reflection(payload, active_secrets)
    allowed_id_set = set(allowed_event_ids)

    def _strip_allowed_ids(node: Any) -> Any:
        if isinstance(node, Mapping):
            cleaned: dict[str, Any] = {}
            for k, v in node.items():
                if k == "event_id" and type(v) is str:
                    norm_id = unicodedata.normalize("NFKC", v.strip())
                    if not _STRICT_V3_EVENT_ID_RE.fullmatch(norm_id):
                        raise Invalid(f"outbound_invalid_event_id:{v!r}")
                    if allowed_id_set and norm_id not in allowed_id_set:
                        raise Invalid(f"outbound_unlisted_event_id:{norm_id}")
                    continue
                if k in (
                    "supporting_event_ids",
                    "qualified_bull_event_ids",
                    "qualified_bear_event_ids",
                    "clustered_event_ids",
                    "required_event_verdict_ids",
                ) and isinstance(v, list):
                    for ev_id in v:
                        if type(ev_id) is not str:
                            raise Invalid("outbound_invalid_event_id_list_item")
                        norm_id = unicodedata.normalize("NFKC", ev_id.strip())
                        if not _STRICT_V3_EVENT_ID_RE.fullmatch(norm_id):
                            raise Invalid(f"outbound_invalid_event_id:{ev_id!r}")
                        if allowed_id_set and norm_id not in allowed_id_set:
                            raise Invalid(f"outbound_unlisted_event_id:{norm_id}")
                    continue
                cleaned[k] = _strip_allowed_ids(v)
            return cleaned
        if isinstance(node, (list, tuple)):
            return [_strip_allowed_ids(x) for x in node]
        return node

    sanitized_tree = _strip_allowed_ids(payload)
    try:
        serialized = json.dumps(sanitized_tree, ensure_ascii=False, allow_nan=False)
        serialized.encode("utf-8", errors="strict")
    except Exception as exc:
        raise Invalid("outbound_payload_invalid_json_or_utf8") from exc
    if _has_forbidden_control_or_bidi(serialized):
        raise Invalid("outbound_payload_forbidden_control_or_bidi")

    # Mask the 3 official benchmark codes and pure decimal numbers (preserving IPv4 & 6-digit stock codes)
    masked_serialized = _SINGLE_DECIMAL_RE.sub("DEC_VAL", _BENCHMARK_TOKEN_RE.sub("BENCH_IDX", serialized))
    if _V3_LEAK_RE.search(masked_serialized):
        raise Invalid("outbound_payload_leak_pattern_detected")

    def _iter_leaves(node: Any):
        if type(node) is str:
            yield node
        elif isinstance(node, Mapping):
            for k, v in node.items():
                yield from _iter_leaves(k)
                yield from _iter_leaves(v)
        elif isinstance(node, (list, tuple)):
            for elem in node:
                yield from _iter_leaves(elem)

    clean_forbidden = [tok for tok in forbidden_tokens if type(tok) is str and tok.strip()]
    for leaf in _iter_leaves(sanitized_tree):
        variants: list[str] = []
        _collect_text_variants(leaf, variants)
        for cand in (leaf, *variants):
            masked = _SINGLE_DECIMAL_RE.sub("DEC_VAL", _BENCHMARK_TOKEN_RE.sub("BENCH_IDX", cand))
            if _V3_LEAK_RE.search(masked):
                raise Invalid("outbound_payload_leak_pattern_detected")
            for ftok in clean_forbidden:
                if ftok in cand:
                    raise Invalid("outbound_payload_stripped_source_leak_detected")


def project_role1_draft_for_role2(
    role1_data: Mapping[str, Any],
    *,
    allowed_event_ids: Sequence[str],
    stripped_event_ids: Sequence[str] = (),
    active_secrets: Sequence[str] = (),
    forbidden_tokens: Sequence[str] = (),
) -> dict[str, Any]:
    """Re-verify and sanitize Role 1 output before passing to Role 2 (prevents indirect stripped-source leak)."""
    allowed_set = set(allowed_event_ids)
    stripped_set = set(stripped_event_ids)

    projected_events: list[dict[str, Any]] = []
    for ev in role1_data.get("today_events", ()):
        eid = str(ev.get("event_id") or "").strip()
        if eid in stripped_set or (allowed_set and eid not in allowed_set):
            raise Invalid(f"role1_draft_references_disallowed_event:{eid}")
        projected_events.append(
            {
                "event_id": eid,
                "headline": str(ev["headline"]),
                "impact_summary": str(ev["impact_summary"]),
                "affected_sectors": list(ev["affected_sectors"]),
            }
        )

    projected_cands: list[dict[str, Any]] = []
    for cand in role1_data.get("sector_candidates", ()):
        supp_ids = [str(e).strip() for e in cand.get("supporting_event_ids", ())]
        for eid in supp_ids:
            if eid in stripped_set or (allowed_set and eid not in allowed_set):
                raise Invalid(f"role1_candidate_references_disallowed_event:{eid}")
        projected_cands.append(
            {
                "sector_code": str(cand["sector_code"]),
                "proposed_level": str(cand["proposed_level"]),
                "thesis": str(cand["thesis"]),
                "trigger_condition": str(cand["trigger_condition"]),
                "invalidation_condition": str(cand["invalidation_condition"]),
                "supporting_event_ids": supp_ids,
                "risk_note": str(cand["risk_note"]),
            }
        )

    draft = {"today_events": projected_events, "sector_candidates": projected_cands}
    scan_v3_outbound_payload(
        draft,
        active_secrets=active_secrets,
        forbidden_tokens=forbidden_tokens,
        allowed_event_ids=sorted(allowed_set),
    )
    return draft


def prepare_v3_outbound_projections(
    *,
    frozen: FrozenV3EvalInputs,
    v3_bundle: V3FormulaBundle,
    stage3_report: Mapping[str, Any],
    market_store: str | Path | V3MarketStore,
    event_store: str | Path | V3EventStore,
    policy: V3OutboundPolicy | str | Path | Mapping[str, Any],
    role0_triage_summary: Mapping[str, Any] | None = None,
    role2_hit_rates: Mapping[str, Any] | None = None,
    upcoming_translation_items: Sequence[Mapping[str, Any]] = (),
    expected_recipient: str = "deepseek_api",
    v2_contract: V2Contract | None = None,
    v2_taxonomy: V2Taxonomy | None = None,
    v3_contract: V3ExtensionContract | None = None,
) -> V3OutboundGateBundle:
    """Resolve full V3 license provenance, apply 4D intersection + strip_source_only, and build Role 1/2 projections."""
    tax = v2_taxonomy if v2_taxonomy is not None else load_v2_taxonomy()
    v2_con = v2_contract if v2_contract is not None else load_v2_contract()
    v3_con = v3_contract if v3_contract is not None else load_v3_extension_contract(
        v2_contract=v2_con,
        v2_taxonomy=tax,
    )
    ob_cfg = _assert_v3_outbound_contract_invariants(v3_con)
    pol = policy if isinstance(policy, V3OutboundPolicy) else load_v3_outbound_policy(policy)

    # 1. Load exact raw PIT events matching frozen.snapshot.events_as_of so every evidence row is audited
    frozen_ev_ids = {ev.event_id for ev in frozen.snapshot.events_as_of}
    with _managed_event_ro(event_store, taxonomy=tax) as e_store:
        all_raw_as_of = e_store.load_events_as_of(
            frozen.as_of_utc,
            record_kind=frozen.input_record_kind,
            active_only=False,
        )
    raw_matched = [ev for ev in all_raw_as_of if str(ev["event_id"]) in frozen_ev_ids]
    raw_matched.sort(key=lambda x: str(x["event_id"]))

    ev_gate = strip_and_rebuild_events_for_roles(
        raw_events=raw_matched,
        policy=pol,
        roles=("role1_analyst_llm", "role2_risk_reviewer_llm"),
        field_name="event_summary",
        expected_recipient=expected_recipient,
        cluster_threshold=int(v3_con.events_and_resolution["cluster_compress_threshold"]),
        max_events=int(ob_cfg["prompt_event_truncation_limit"]),
    )
    allowed_ev_ids = set(ev_gate["allowed_event_ids"])
    allowed_ev_lics = set(ev_gate["allowed_licenses"])
    stripped_ev_ids = set(ev_gate["stripped_event_ids"])

    # 2. Sanitize Role 2 mature hit rates under Defense 9 N>=15 guardrail
    min_n = int(v3_con.evaluation["role2_min_bucket_samples_for_hit_rate"])
    sanitized_hr = sanitize_role2_hit_rates(
        role2_hit_rates,
        min_bucket_samples=min_n,
        expected_as_of_utc=frozen.as_of_utc,
    )

    # 3. Resolve core market & sector licenses from frozen snapshot + market store lineage
    market_short_lics: set[str] = set()
    for sym_map in frozen.snapshot.benchmarks_by_symbol.values():
        for b_row in sym_map.values():
            market_short_lics.add(str(b_row.source_license or "").strip() or _UNTRACEABLE_LICENSE)
    for m_row in frozen.snapshot.market_by_date.values():
        market_short_lics.add(str(m_row.source_license or "").strip() or _UNTRACEABLE_LICENSE)

    sector_short_lics: set[str] = set()
    for p_row in frozen.snapshot.sector_panels_by_date.values():
        sector_short_lics.add(str(p_row.source_license or "").strip() or _UNTRACEABLE_LICENSE)

    derived_core_lics = set(market_short_lics) | set(sector_short_lics) | set(allowed_ev_lics)

    # 4. Resolve optional fields payloads & provenance licenses
    opt_info = _extract_v3_field_payloads_and_licenses(
        frozen=frozen,
        v3_bundle=v3_bundle,
        market_store=market_store,
        allowed_event_ids=allowed_ev_ids,
        allowed_event_licenses=allowed_ev_lics,
        role0_triage_summary=role0_triage_summary,
        sanitized_hit_rates=sanitized_hr,
        taxonomy=tax,
        v3_contract=v3_con,
    )

    field_decisions: dict[str, dict[str, Any]] = {}
    core_denials: list[str] = []
    optional_omitted: dict[str, list[str]] = {}

    # Check required core fields for Role 1 and Role 2
    core_field_lics = {
        "market_short_core": tuple(sorted(market_short_lics)),
        "sector_short_core": tuple(sorted(sector_short_lics)),
        "sector_max_allowed_level": tuple(sorted(derived_core_lics)),
        "sector_risk_flags": tuple(sorted(derived_core_lics)),
        "role1_draft_projection": tuple(sorted(derived_core_lics)),
    }
    role1_core_ok = True
    role2_core_ok = True
    for fname in _CORE_ROLE1_FIELDS:
        ok1, den1 = _check_4d_field_role_permission(
            policy=pol,
            field_name=fname,
            role="role1_analyst_llm",
            licenses=core_field_lics[fname],
            expected_recipient=expected_recipient,
        )
        if not ok1:
            role1_core_ok = False
            core_denials.extend(den1)
        field_decisions.setdefault(fname, {"licenses": list(core_field_lics[fname]), "roles": {}})["roles"][
            "role1_analyst_llm"
        ] = {"allowed": ok1, "denials": den1}

    for fname in _CORE_ROLE2_FIELDS:
        ok2, den2 = _check_4d_field_role_permission(
            policy=pol,
            field_name=fname,
            role="role2_risk_reviewer_llm",
            licenses=core_field_lics[fname],
            expected_recipient=expected_recipient,
        )
        if not ok2:
            role2_core_ok = False
            core_denials.extend(den2)
        field_decisions.setdefault(fname, {"licenses": list(core_field_lics[fname]), "roles": {}})["roles"][
            "role2_risk_reviewer_llm"
        ] = {"allowed": ok2, "denials": den2}

    field_decisions["event_summary"] = {
        "licenses": list(ev_gate["allowed_licenses"]),
        "stripped_licenses": list(ev_gate["stripped_licenses"]),
        "stripped_event_count": len(stripped_ev_ids),
        "allowed_event_count": len(allowed_ev_ids),
        "prompt_selected_count": len(ev_gate["selected_prompt_events"]),
        "mode": "strip_source_only" if ev_gate["stripped_licenses"] else "allowed",
    }

    # Check optional fields individually (omit without failing core run)
    included_for_r1: dict[str, Any] = {}
    included_for_r2: dict[str, Any] = {}
    for fname, (payload_val, lics, has_data) in opt_info.items():
        if not has_data:
            field_decisions[fname] = {"licenses": list(lics), "status": "omitted_no_data"}
            optional_omitted[fname] = ["no_data"]
            continue
        if fname == "v3_mature_hit_rate":
            ok2, den2 = _check_4d_field_role_permission(
                policy=pol,
                field_name=fname,
                role="role2_risk_reviewer_llm",
                licenses=lics,
                expected_recipient=expected_recipient,
            )
            field_decisions[fname] = {
                "licenses": list(lics),
                "roles": {"role2_risk_reviewer_llm": {"allowed": ok2, "denials": den2}},
            }
            if ok2:
                included_for_r2[fname] = payload_val
            else:
                optional_omitted[fname] = den2
            continue

        ok1, den1 = _check_4d_field_role_permission(
            policy=pol,
            field_name=fname,
            role="role1_analyst_llm",
            licenses=lics,
            expected_recipient=expected_recipient,
        )
        ok2, den2 = _check_4d_field_role_permission(
            policy=pol,
            field_name=fname,
            role="role2_risk_reviewer_llm",
            licenses=lics,
            expected_recipient=expected_recipient,
        )
        # If Role 1 receives an optional field, its license must also be permitted for Role 2's role1_draft_projection
        ok2_draft, den2_draft = _check_4d_field_role_permission(
            policy=pol,
            field_name="role1_draft_projection",
            role="role2_risk_reviewer_llm",
            licenses=lics,
            expected_recipient=expected_recipient,
        )
        field_decisions[fname] = {
            "licenses": list(lics),
            "roles": {
                "role1_analyst_llm": {"allowed": ok1 and ok2_draft, "denials": den1 + den2_draft},
                "role2_risk_reviewer_llm": {"allowed": ok2, "denials": den2},
            },
        }
        if ok1 and ok2_draft:
            included_for_r1[fname] = payload_val
        if ok2:
            included_for_r2[fname] = payload_val
        if not (ok1 and ok2_draft and ok2):
            optional_omitted[fname] = sorted(set(den1 + den2 + den2_draft))

    allow_r1 = role1_core_ok
    allow_r2 = role1_core_ok and role2_core_ok
    if not (allow_r1 and allow_r2):
        return V3OutboundGateBundle(
            allow_role1_llm=False,
            allow_role2_llm=False,
            overall_mode="local_observe_only",
            policy_digest=pol.policy_digest,
            recipient=pol.recipient,
            purpose=pol.purpose,
            field_decisions=field_decisions,
            core_denials=tuple(sorted(set(core_denials))),
            optional_omitted_fields=optional_omitted,
            stripped_event_ids=tuple(sorted(stripped_ev_ids)),
            stripped_licenses=tuple(ev_gate["stripped_licenses"]),
            stripped_events_detail=tuple(ev_gate["stripped_detail"]),
            allowed_event_ids=tuple(sorted(allowed_ev_ids)),
            role1_projection=None,
            role2_base_projection=None,
            event_id_map={},
            forbidden_tokens=ev_gate["forbidden_tokens"],
        )

    # 5. Build clean, zero-source projections for Role 1 and Role 2
    mf = stage3_report["market_formulas"]
    td = frozen.trade_date
    market_short = {
        "benchmarks": {
            sym: {
                "close": str(frozen.snapshot.benchmarks_by_symbol[sym][td].close)
                if td in frozen.snapshot.benchmarks_by_symbol.get(sym, {})
                else None,
                "pct_change": str(frozen.snapshot.benchmarks_by_symbol[sym][td].pct_change)
                if td in frozen.snapshot.benchmarks_by_symbol.get(sym, {})
                else None,
            }
            for sym in sorted(frozen.snapshot.benchmarks_by_symbol)
        },
        "market_total_turnover_cny": (
            str(frozen.snapshot.market_by_date[td].total_turnover_cny)
            if td in frozen.snapshot.market_by_date
            and frozen.snapshot.market_by_date[td].total_turnover_cny is not None
            else None
        ),
        "f1_ret_1d": mf["f1_ret_1d"]["value"],
        "f1_ret_5d": mf["f1_ret_5d"]["value"],
        "f2_ratio_5d": mf["f2_ratio_5d"]["value"],
        "f3_style_spread_1d_pct": mf["f3_style_spread_1d_pct"]["value"],
    }

    rebuilt_by_id = {str(e["event_id"]): e for e in ev_gate["rebuilt_allowed_events"]}
    event_id_map: dict[str, dict[str, Any]] = {}
    for eid, ev in sorted(rebuilt_by_id.items()):
        event_id_map[eid] = {
            "event_id": eid,
            "title": strip_stock_codes_for_sector_aggregation(str(ev.get("title") or "")),
            "impact_sectors": list(ev.get("impact_sectors") or ()),
            "impact_level": str(ev.get("impact_level") or "unknown"),
            "effective_status": str(ev.get("effective_status") or ""),
            "effective_direction": str(ev.get("effective_direction") or ev.get("direction") or "unknown"),
            "effective_conflict": bool(ev.get("effective_conflict", False)),
            "source_licenses": list(ev.get("permitted_licenses") or ()),
            "was_partially_stripped": bool(ev.get("was_partially_stripped", False)),
        }

    sanitized_events: list[dict[str, Any]] = []
    for ev in ev_gate["selected_prompt_events"]:
        eid = str(ev["event_id"])
        was_partial = bool(ev.get("was_partially_stripped", False))
        f12 = None if was_partial else v3_bundle.v2_bundle.event_components.get(eid)
        row_ev: dict[str, Any] = {
            "event_id": eid,
            "title": strip_stock_codes_for_sector_aggregation(str(ev.get("title") or ""))[:260],
            "summary": strip_stock_codes_for_sector_aggregation(str(ev.get("summary") or ""))[:240],
            "impact_sectors": list(ev.get("impact_sectors") or ()),
            "impact_level": str(ev.get("impact_level") or "unknown"),
            "effective_status": str(ev.get("effective_status") or ""),
            "effective_date_precision": str(ev.get("effective_date_precision") or "unknown"),
            "effective_event_date": ev.get("effective_event_date"),
            "effective_direction": str(ev.get("effective_direction") or ev.get("direction") or "unknown"),
            "effective_conflict": bool(ev.get("effective_conflict", False)),
            "clustered_count": int(ev.get("clustered_count", 1)),
            "f12_score": f12.value if (f12 is not None and f12.status == "ok") else None,
        }
        if ev.get("clustered_event_ids"):
            row_ev["clustered_event_ids"] = [str(x) for x in ev["clustered_event_ids"] if str(x) in allowed_ev_ids]
        sanitized_events.append(row_ev)

    def _event_supports_sector_side(eid: str, sector_code: str, expected_dirs: tuple[str, ...]) -> bool:
        meta = event_id_map.get(eid)
        if meta is None:
            return False
        if not meta.get("was_partially_stripped"):
            return True
        # Partially stripped mixed-source event MUST still qualify strictly from its permitted evidence alone
        return (
            meta.get("effective_status") == "confirmed"
            and not bool(meta.get("effective_conflict", False))
            and str(meta.get("impact_level") or "") in ("high", "medium")
            and sector_code in (meta.get("impact_sectors") or ())
            and str(meta.get("effective_direction") or "") in expected_dirs
        )

    include_long_r1 = "long_window_aux" in included_for_r1
    include_long_r2 = "long_window_aux" in included_for_r2
    sanitized_sectors_r1: list[dict[str, Any]] = []
    sanitized_sectors_r2: list[dict[str, Any]] = []
    for adj in stage3_report["sector_adjudications"]:
        sc_code = str(adj["sector_code"])
        pv_r1 = dict(adj["price_volume_dimension"])
        pv_r2 = dict(adj["price_volume_dimension"])
        if not include_long_r1:
            pv_r1["f11_vol_adjusted_momentum"] = None
        if not include_long_r2:
            pv_r2["f11_vol_adjusted_momentum"] = None

        q_bull = [
            e["event_id"]
            for e in adj["event_dimension"]["qualified_bull_events"]
            if e["event_id"] in allowed_ev_ids and _event_supports_sector_side(e["event_id"], sc_code, ("positive", "bullish"))
        ]
        q_bear = [
            e["event_id"]
            for e in adj["event_dimension"]["qualified_bear_events"]
            if e["event_id"] in allowed_ev_ids and _event_supports_sector_side(e["event_id"], sc_code, ("negative", "bearish"))
        ]
        # If stripping denied event sources eliminated all qualified catalysts on the sector's S3 side, reflect L3 cap
        eff_max_lvl = str(adj["max_allowed_level"])
        eff_side = str(adj["directional_side"])
        extra_locks: list[str] = []
        if eff_max_lvl in ("L1", "L2") and not q_bull:
            eff_max_lvl = "L3"
            eff_side = "observe"
            extra_locks.append("outbound_stripped_qualified_bull_events")
        elif eff_max_lvl in ("L4", "L5") and not q_bear:
            eff_max_lvl = "L3"
            eff_side = "observe"
            extra_locks.append("outbound_stripped_qualified_bear_events")

        base_r1 = {
            "sector_code": adj["sector_code"],
            "name_zh": adj["name_zh"],
            "max_allowed_level": eff_max_lvl,
            "directional_side": eff_side,
            "price_volume": pv_r1,
            "qualified_bull_event_ids": q_bull,
            "qualified_bear_event_ids": q_bear,
            "lock_reasons": list(adj["lock_reasons"]) + extra_locks,
            "tier_downgrade_reasons": list(adj["tier_downgrade_reasons"]),
        }
        sanitized_sectors_r1.append(base_r1)
        sanitized_sectors_r2.append(
            {
                **base_r1,
                "price_volume": pv_r2,
                "risk_flags": [
                    {
                        "code": rf["code"],
                        "severity": rf["severity"],
                        "detail": rf["detail"],
                    }
                    for rf in adj["risk_flags"]
                    if include_long_r2 or rf.get("code") != "long_window_unavailable"
                ],
                "excluded_events_summary": [
                    {"event_id": e["event_id"], "reason": e["reason"]}
                    for e in adj["event_dimension"]["excluded_events"]
                    if e["event_id"] in allowed_ev_ids
                ],
            }
        )

    sanitized_upcoming_tx: list[dict[str, Any]] = []
    seen_tx_ids: set[str] = set()
    for tx in upcoming_translation_items:
        if not isinstance(tx, Mapping):
            continue
        tx_eid = str(tx.get("event_id") or "").strip()
        if not tx_eid or tx_eid in seen_tx_ids or tx_eid not in allowed_ev_ids:
            continue
        tx_meta = event_id_map.get(tx_eid)
        tx_title_raw = str(tx_meta.get("title") or "") if tx_meta is not None else str(tx.get("title") or "")
        tx_title = strip_stock_codes_for_sector_aggregation(tx_title_raw).strip()[:220]
        if not tx_title:
            continue
        seen_tx_ids.add(tx_eid)
        # Never forward unstripped caller event_date for mixed-license events (P0); title alone is rebuilt from permitted evidence
        sanitized_upcoming_tx.append(
            {
                "event_id": tx_eid,
                "title": tx_title,
            }
        )

    common_header = {
        "trade_date": td,
        "as_of_utc": frozen.as_of_utc,
        "taxonomy_version": frozen.taxonomy_version,
        "coverage_summary": stage3_report["coverage_summary"],
        "market_short_core": market_short,
        "events": sanitized_events,
    }
    role1_proj = {**common_header, "sectors": sanitized_sectors_r1, **included_for_r1}
    if sanitized_upcoming_tx:
        role1_proj["upcoming_translation_items"] = sanitized_upcoming_tx
    role2_base = {**common_header, "sectors": sanitized_sectors_r2, **included_for_r2}

    return V3OutboundGateBundle(
        allow_role1_llm=True,
        allow_role2_llm=True,
        overall_mode="dual_llm_allowed",
        policy_digest=pol.policy_digest,
        recipient=pol.recipient,
        purpose=pol.purpose,
        field_decisions=field_decisions,
        core_denials=(),
        optional_omitted_fields=optional_omitted,
        stripped_event_ids=tuple(sorted(stripped_ev_ids)),
        stripped_licenses=tuple(ev_gate["stripped_licenses"]),
        stripped_events_detail=tuple(ev_gate["stripped_detail"]),
        allowed_event_ids=tuple(sorted(allowed_ev_ids)),
        role1_projection=role1_proj,
        role2_base_projection=role2_base,
        event_id_map=event_id_map,
        forbidden_tokens=ev_gate["forbidden_tokens"],
    )


__all__ = [
    "ALLOWED_V3_LLM_ROLES",
    "ALLOWED_V3_OUTBOUND_FIELDS",
    "POLICY_PURPOSE",
    "V3LicenseRule",
    "V3OutboundGateBundle",
    "V3OutboundPolicy",
    "default_v3_outbound_policy_dict",
    "load_v3_outbound_policy",
    "prepare_v3_outbound_projections",
    "project_role1_draft_for_role2",
    "resolve_market_batch_licenses",
    "sanitize_role2_hit_rates",
    "scan_v3_outbound_payload",
    "strip_and_rebuild_events_for_roles",
]
