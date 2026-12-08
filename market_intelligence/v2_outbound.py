"""Pre-run 4D outbound allowlist intersection and prompt sanitizer for V2 Stage 4."""

from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
import re
from typing import Any, Mapping
import unicodedata

from .models import Invalid, canonical, digest, text
from .v2_adjudicator import adjudicate_stage3
from .v2_contracts import V2Contract, V2Taxonomy, load_v2_contract, load_v2_taxonomy
from .v2_formulas import Stage3FormulaBundle
from .v2_stage3_snapshot import Stage3InputSnapshot

MAX_POLICY_BYTES = 4 * 1024 * 1024
MAX_JSON_DEPTH = 32
POLICY_PURPOSE = "personal_local_research"
ALLOWED_MODEL_ROLES = frozenset({"role1_analyst_llm", "role2_risk_reviewer_llm"})

ROLE1_REQUIRED_FIELDS = (
    "market_short_core",
    "sector_short_core",
    "sector_max_allowed_level",
    "event_summary",
)
ROLE2_REQUIRED_FIELDS = (
    "market_short_core",
    "sector_short_core",
    "sector_max_allowed_level",
    "event_summary",
    "sector_risk_flags",
    "role1_draft_projection",
)
OPTIONAL_OUTBOUND_FIELDS = ("long_window_aux", "macro_delta")
ALL_OUTBOUND_FIELDS = frozenset((*ROLE2_REQUIRED_FIELDS, *OPTIONAL_OUTBOUND_FIELDS))

_KEY_LEAK_RE = re.compile(
    r"(?i)(?:\b(?:DEEPSEEK_API_KEY|GEMINI_API_KEY|DATA369_API_KEY)\b|\bsk-[A-Za-z0-9]{10,}|\bAIza[A-Za-z0-9_-]{20,})"
)
_URL_LEAK_RE = re.compile(r"(?i)(?:https?://[^\s\"'<>]+)")
_PATH_LEAK_RE = re.compile(
    r"(?i)(?:[a-z]:[\\/]|\\\\|file://|~/|/(?:Users|home|etc|var|tmp)/[^\s\"']*)"
)
_META_LEAK_RE = re.compile(
    r"(?i)\b(?:source_license|batch_digest|canonical_key|private_audit|api\.deepseek\.com)\b"
)


@dataclass(frozen=True)
class LicenseRule:
    """Outbound permission entry for one upstream source_license."""

    source_license: str
    recipient: str
    purpose: str
    allow_external_model_input: bool
    allowed_roles: frozenset[str]
    allowed_fields: frozenset[str]


@dataclass(frozen=True)
class V2OutboundPolicy:
    """Validated 4D outbound policy: source_license x field_allowlist x purpose x recipient."""

    schema_version: int
    purpose: str
    recipient: str
    policy_digest: str
    licenses: dict[str, LicenseRule]


@dataclass(frozen=True)
class OutboundGateBundle:
    """Result of pre-run 4D intersection and sanitized projections for Roles 1 & 2."""

    allow_llm: bool
    outbound_status: str
    policy_digest: str
    frozen_projection_digest: str
    field_licenses: dict[str, tuple[str, ...]]
    role_permissions: dict[str, dict[str, Any]]
    stripped_optional_fields: tuple[str, ...]
    denied_reasons: tuple[str, ...]
    role1_projection: dict[str, Any] | None
    role2_base_projection: dict[str, Any] | None
    event_id_map: dict[str, dict[str, Any]]


def _unique_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in pairs:
        if k in out:
            raise Invalid(f"duplicate_json_key:{k}")
        out[k] = v
    return out


def _reject_nonfinite(token: str) -> Any:
    raise Invalid(f"nonfinite_json_constant:{token}")


def _check_json_depth(raw_text: str) -> None:
    depth = 0
    quoted = False
    escaped = False
    for ch in raw_text:
        if quoted:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                quoted = False
        elif ch == '"':
            quoted = True
        elif ch in "[{":
            depth += 1
            if depth > MAX_JSON_DEPTH:
                raise Invalid("excessive_json_depth")
        elif ch in "]}":
            depth -= 1
            if depth < 0:
                raise Invalid("malformed_json_brackets")


def load_outbound_policy(path_or_dict: str | Path | dict[str, Any]) -> V2OutboundPolicy:
    """Load and strictly validate a V2 4D outbound allowlist policy."""
    if isinstance(path_or_dict, dict):
        data = json.loads(canonical(path_or_dict))
    else:
        p = Path(path_or_dict)
        try:
            if not p.is_file():
                raise Invalid(f"outbound_policy_not_found:{p}")
            if p.stat().st_size > MAX_POLICY_BYTES:
                raise Invalid("outbound_policy_too_large")
            raw = p.read_bytes().decode("utf-8")
        except Invalid:
            raise
        except UnicodeDecodeError as exc:
            raise Invalid("invalid_utf8_outbound_policy") from exc
        except OSError as exc:
            raise Invalid(f"unreadable_outbound_policy:{p}") from exc
        if raw.startswith("\ufeff"):
            raw = raw[1:]
        _check_json_depth(raw)
        try:
            data = json.loads(raw, object_pairs_hook=_unique_pairs, parse_constant=_reject_nonfinite)
        except Invalid:
            raise
        except ValueError as exc:
            raise Invalid("malformed_outbound_policy_json") from exc

    if not isinstance(data, dict):
        raise Invalid("outbound_policy_must_be_object")
    if data.get("schema_version") != 1:
        raise Invalid("invalid_outbound_policy_schema_version")
    purpose = text(data.get("purpose"), "purpose", 64).strip()
    if purpose != POLICY_PURPOSE:
        raise Invalid(f"unsupported_outbound_purpose:{purpose}")
    recipient = text(data.get("recipient"), "recipient", 64).strip()

    raw_licenses = data.get("licenses")
    if not isinstance(raw_licenses, dict):
        raise Invalid("outbound_policy_missing_licenses")

    rules: dict[str, LicenseRule] = {}
    for lic_name, spec in raw_licenses.items():
        clean_lic = text(lic_name, "source_license", 120).strip()
        if not isinstance(spec, dict):
            raise Invalid(f"invalid_license_rule:{clean_lic}")
        allow_flag = spec.get("allow_external_model_input")
        if type(allow_flag) is not bool:
            raise Invalid(f"allow_external_model_input_must_be_bool:{clean_lic}")
        spec_recipient = spec.get("recipient", recipient)
        spec_purpose = spec.get("purpose", purpose)
        if spec_recipient != recipient:
            raise Invalid(f"license_recipient_mismatch:{clean_lic}")
        if spec_purpose != purpose:
            raise Invalid(f"license_purpose_mismatch:{clean_lic}")

        roles_raw = spec.get("allowed_roles", [])
        fields_raw = spec.get("allowed_fields", [])
        if type(roles_raw) is not list or type(fields_raw) is not list:
            raise Invalid(f"invalid_license_lists:{clean_lic}")
        clean_roles = frozenset(text(r, "role", 64).strip() for r in roles_raw)
        if not clean_roles.issubset(ALLOWED_MODEL_ROLES):
            raise Invalid(f"unknown_allowed_role:{clean_lic}")
        clean_fields = frozenset(text(f, "field", 64).strip() for f in fields_raw)
        if not clean_fields.issubset(ALL_OUTBOUND_FIELDS):
            raise Invalid(f"unknown_allowed_field:{clean_lic}")

        rules[clean_lic] = LicenseRule(
            source_license=clean_lic,
            recipient=recipient,
            purpose=purpose,
            allow_external_model_input=allow_flag,
            allowed_roles=clean_roles,
            allowed_fields=clean_fields,
        )

    return V2OutboundPolicy(
        schema_version=1,
        purpose=purpose,
        recipient=recipient,
        policy_digest=digest(data),
        licenses=rules,
    )


def _dates_in_span(
    aligned_dates: tuple[str, ...], start_date: str | None, end_date: str | None
) -> list[str]:
    if not start_date or not end_date:
        return []
    return [d for d in aligned_dates if start_date <= d <= end_date]


def _licenses_for_dates_sector(
    snapshot: Stage3InputSnapshot,
    dates: list[str],
    sector_codes: tuple[str, ...],
    overrides: Mapping[tuple[str, str], str],
) -> set[str]:
    out: set[str] = set()
    for d in dates:
        panel = snapshot.sector_panels_by_date.get(d)
        if panel is not None:
            out.add(panel.source_license)
            for sc in sector_codes:
                if (d, sc) in overrides:
                    out.add(overrides[(d, sc)])
    return out


def collect_full_upstream_licenses(
    snapshot: Stage3InputSnapshot,
    bundle: Stage3FormulaBundle,
    *,
    sector_license_overrides: Mapping[tuple[str, str], str] | None = None,
    taxonomy: V2Taxonomy | None = None,
) -> dict[str, tuple[str, ...]]:
    """Reconstruct complete upstream licenses per outbound field directly from S1/S2 snapshots."""
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    overrides = sector_license_overrides or {}
    aligned = snapshot.aligned_trading_dates
    all_sector_codes = tuple(s.sector_code for s in tax.sectors)

    field_lics: dict[str, set[str]] = {
        "market_short_core": set(),
        "sector_short_core": set(),
        "sector_max_allowed_level": set(),
        "sector_risk_flags": set(),
        "event_summary": set(),
        "role1_draft_projection": set(),
        "long_window_aux": set(),
        "macro_delta": set(),
    }

    # 1. Market short core (F1 ret_1d/5d, F2 ratio_5d, F3 style_spread)
    for key in ("f1_ret_1d", "f1_ret_5d", "f2_ratio_5d", "f3_style_spread_1d_pct"):
        comp = bundle.market_components[key]
        span = _dates_in_span(aligned, comp.window_start, comp.window_end)
        for d in span:
            m_row = snapshot.market_by_date.get(d)
            if m_row is not None and key == "f2_ratio_5d":
                field_lics["market_short_core"].add(m_row.source_license)
            syms = tax.style_spread_pair if key == "f3_style_spread_1d_pct" else (tax.default_market_code,)
            for sym in syms:
                b_row = snapshot.benchmarks_by_symbol.get(sym, {}).get(d)
                if b_row is not None:
                    field_lics["market_short_core"].add(b_row.source_license)

    # Fallback: if dates loaded for trade_date even on day 1 before F1_ret_1d unlocks
    if snapshot.trade_date in snapshot.market_by_date:
        field_lics["market_short_core"].add(snapshot.market_by_date[snapshot.trade_date].source_license)
    for sym in tax.required_benchmarks:
        b_td = snapshot.benchmarks_by_symbol.get(sym, {}).get(snapshot.trade_date)
        if b_td is not None:
            field_lics["market_short_core"].add(b_td.source_license)

    # 2. Long window aux (F1 ret_20d, F2 ratio_20d, F4, F5, and F11 per sector)
    for key in ("f1_ret_20d", "f2_ratio_20d", "f4_bias_20d", "f4_bias_60d", "f5_log_vol_20d", "f5_max_drawdown_20d"):
        comp = bundle.market_components[key]
        for d in _dates_in_span(aligned, comp.window_start, comp.window_end):
            m_row = snapshot.market_by_date.get(d)
            if m_row is not None and key == "f2_ratio_20d":
                field_lics["long_window_aux"].add(m_row.source_license)
            b_row = snapshot.benchmarks_by_symbol.get(tax.default_market_code, {}).get(d)
            if b_row is not None:
                field_lics["long_window_aux"].add(b_row.source_license)

    # 3. Sector short core (F6, F7, F8, F9, F10 full cross-section & full streak, F13 resonance)
    for sc in all_sector_codes:
        s_comps = bundle.sector_components[sc]
        for key in ("f6_rs_1d", "f6_rs_5d", "f7_turnover_share", "f7_turnover_share_delta_5d_pct", "f8_sector_turnover_ratio_5d", "f9_price_volume_state"):
            comp = s_comps[key]
            span = _dates_in_span(aligned, comp.window_start, comp.window_end)
            field_lics["sector_short_core"].update(
                _licenses_for_dates_sector(snapshot, span, (sc,), overrides)
            )
            if key in ("f6_rs_1d", "f6_rs_5d"):
                for d in span:
                    b_row = snapshot.benchmarks_by_symbol.get(tax.default_market_code, {}).get(d)
                    if b_row is not None:
                        field_lics["sector_short_core"].add(b_row.source_license)
            if key in ("f7_turnover_share", "f7_turnover_share_delta_5d_pct"):
                for d in span:
                    m_row = snapshot.market_by_date.get(d)
                    if m_row is not None:
                        field_lics["sector_short_core"].add(m_row.source_license)

        # F10 return_percentile MUST cover ALL sectors participating in (d_prev, d_curr) cross-section!
        f10_pct = s_comps["f10_return_percentile"]
        pct_span = _dates_in_span(aligned, f10_pct.window_start, f10_pct.window_end)
        if pct_span:
            field_lics["sector_short_core"].update(
                _licenses_for_dates_sector(snapshot, pct_span, all_sector_codes, overrides)
            )
        elif len(aligned) >= 2:
            # Even if percentile stopped due to coverage, check any panels on those two days if present.
            field_lics["sector_short_core"].update(
                _licenses_for_dates_sector(snapshot, list(aligned[-2:]), all_sector_codes, overrides)
            )

        # F10 return_streak MUST cover ALL days [window_start..window_end], ignoring S3 [:12] ref truncation!
        f10_streak = s_comps["f10_return_streak"]
        streak_span = _dates_in_span(aligned, f10_streak.window_start, f10_streak.window_end)
        field_lics["sector_short_core"].update(
            _licenses_for_dates_sector(snapshot, streak_span, (sc,), overrides)
        )

        # F11 long window aux
        f11 = s_comps["f11_vol_adjusted_momentum"]
        f11_span = _dates_in_span(aligned, f11.window_start, f11.window_end)
        field_lics["long_window_aux"].update(
            _licenses_for_dates_sector(snapshot, f11_span, (sc,), overrides)
        )
        for d in f11_span:
            b_row = snapshot.benchmarks_by_symbol.get(tax.default_market_code, {}).get(d)
            if b_row is not None:
                field_lics["long_window_aux"].add(b_row.source_license)

    # Current trade_date panel also contributes base sector coverage
    if snapshot.trade_date in snapshot.sector_panels_by_date:
        field_lics["sector_short_core"].update(
            _licenses_for_dates_sector(snapshot, [snapshot.trade_date], all_sector_codes, overrides)
        )

    # 4. Events & F13 resonance windows
    for ev in snapshot.events_as_of:
        for ref in ev.evidence_refs:
            field_lics["event_summary"].add(str(ref["source_license"]))

    for (ev_id, sc), f13 in bundle.resonance_components.items():
        if f13.status == "ok":
            obs_days = list(f13.intermediates.get("window_days", ()))
            for d in obs_days:
                if d in aligned:
                    idx = aligned.index(d)
                    span = list(aligned[max(0, idx - 5) : idx + 1])
                    field_lics["sector_short_core"].update(
                        _licenses_for_dates_sector(snapshot, span, (sc,), overrides)
                    )
                    b_row = snapshot.benchmarks_by_symbol.get(tax.default_market_code, {}).get(d)
                    if b_row is not None:
                        field_lics["sector_short_core"].add(b_row.source_license)
                    if idx > 0:
                        b_prev = snapshot.benchmarks_by_symbol.get(tax.default_market_code, {}).get(aligned[idx - 1])
                        if b_prev is not None:
                            field_lics["sector_short_core"].add(b_prev.source_license)
            for ev in snapshot.events_as_of:
                if ev.event_id == ev_id:
                    for ref in ev.evidence_refs:
                        field_lics["sector_short_core"].add(str(ref["source_license"]))

    # 5. Derived aggregates trace all upstream licenses
    derived_shared = (
        field_lics["market_short_core"]
        | field_lics["sector_short_core"]
        | field_lics["event_summary"]
    )
    field_lics["sector_max_allowed_level"] = set(derived_shared)
    field_lics["sector_risk_flags"] = set(derived_shared) | field_lics["long_window_aux"]
    field_lics["role1_draft_projection"] = set(derived_shared)

    # 6. Optional macro
    for m_series in snapshot.macro_series:
        field_lics["macro_delta"].add(m_series.source_license)

    return {k: tuple(sorted(v)) for k, v in field_lics.items()}


def _check_field_role_permission(
    policy: V2OutboundPolicy,
    field_name: str,
    role: str,
    licenses: tuple[str, ...],
) -> tuple[bool, list[str]]:
    if not licenses:
        # No upstream external sources used for this field (e.g., zero macro or zero events).
        return True, []
    denials: list[str] = []
    for lic in licenses:
        rule = policy.licenses.get(lic)
        if rule is None:
            denials.append(f"{role}:{field_name}:unknown_license:{lic}")
            continue
        if not rule.allow_external_model_input:
            denials.append(f"{role}:{field_name}:external_model_input_denied:{lic}")
        if role not in rule.allowed_roles:
            denials.append(f"{role}:{field_name}:role_denied:{lic}")
        if field_name not in rule.allowed_fields:
            denials.append(f"{role}:{field_name}:field_denied:{lic}")
    return len(denials) == 0, denials


def scan_outbound_prompt(
    prompt_text: str,
    *,
    api_key: str | None = None,
    forbidden_tokens: tuple[str, ...] = (),
) -> None:
    """Fail closed if any secret, URL, local path, private key name, or restricted string leaks into prompt."""
    if type(prompt_text) is not str:
        raise Invalid("invalid_outbound_prompt_type")
    if api_key and api_key in prompt_text:
        raise Invalid("outbound_prompt_api_key_leak")
    norm = unicodedata.normalize("NFKC", prompt_text)
    if _KEY_LEAK_RE.search(norm):
        raise Invalid("outbound_prompt_secret_leak")
    if _PATH_LEAK_RE.search(norm):
        raise Invalid("outbound_prompt_path_leak")
    if _URL_LEAK_RE.search(norm):
        raise Invalid("outbound_prompt_url_leak")
    if _META_LEAK_RE.search(norm):
        raise Invalid("outbound_prompt_private_metadata_leak")
    for token in forbidden_tokens:
        if token and token in norm:
            raise Invalid("outbound_prompt_forbidden_token_leak")


def _build_role_projections(
    *,
    snapshot: Stage3InputSnapshot,
    bundle: Stage3FormulaBundle,
    stage3_report: dict[str, Any],
    include_long_aux: bool,
    include_macro: bool,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, dict[str, Any]]]:
    """Construct source-free, license-free sanitized projections for Role 1 and Role 2."""
    mf = stage3_report["market_formulas"]
    market_short = {
        "benchmarks": {
            sym: {
                "close": str(snapshot.benchmarks_by_symbol[sym][snapshot.trade_date].close)
                if snapshot.trade_date in snapshot.benchmarks_by_symbol.get(sym, {})
                else None,
                "pct_change": str(snapshot.benchmarks_by_symbol[sym][snapshot.trade_date].pct_change)
                if snapshot.trade_date in snapshot.benchmarks_by_symbol.get(sym, {})
                else None,
            }
            for sym in sorted(snapshot.benchmarks_by_symbol)
        },
        "market_total_turnover_cny": (
            str(snapshot.market_by_date[snapshot.trade_date].total_turnover_cny)
            if snapshot.trade_date in snapshot.market_by_date
            and snapshot.market_by_date[snapshot.trade_date].total_turnover_cny is not None
            else None
        ),
        "f1_ret_1d": mf["f1_ret_1d"]["value"],
        "f1_ret_5d": mf["f1_ret_5d"]["value"],
        "f2_ratio_5d": mf["f2_ratio_5d"]["value"],
        "f3_style_spread_1d_pct": mf["f3_style_spread_1d_pct"]["value"],
    }

    event_id_map: dict[str, dict[str, Any]] = {}
    sanitized_events: list[dict[str, Any]] = []
    for ev in snapshot.events_as_of:
        f12 = bundle.event_components.get(ev.event_id)
        event_id_map[ev.event_id] = {
            "event_id": ev.event_id,
            "title": ev.title,
            "impact_sectors": list(ev.impact_sectors),
            "impact_level": ev.impact_level,
            "effective_status": ev.effective_status,
            "effective_direction": ev.effective_direction,
            "source_licenses": sorted({str(r["source_license"]) for r in ev.evidence_refs}),
            "source_ids": sorted({str(r["source_id"]) for r in ev.evidence_refs}),
        }
        sanitized_events.append(
            {
                "event_id": ev.event_id,
                "title": ev.title,
                "summary": ev.summary[:240],
                "impact_sectors": list(ev.impact_sectors),
                "impact_level": ev.impact_level,
                "effective_status": ev.effective_status,
                "effective_date_precision": ev.effective_date_precision,
                "effective_event_date": ev.effective_event_date,
                "effective_direction": ev.effective_direction,
                "effective_conflict": ev.effective_conflict,
                "f12_score": f12.value if (f12 is not None and f12.status == "ok") else None,
            }
        )

    sanitized_sectors_r1: list[dict[str, Any]] = []
    sanitized_sectors_r2: list[dict[str, Any]] = []
    for adj in stage3_report["sector_adjudications"]:
        pv = dict(adj["price_volume_dimension"])
        if not include_long_aux:
            pv["f11_vol_adjusted_momentum"] = None
        base_sec = {
            "sector_code": adj["sector_code"],
            "name_zh": adj["name_zh"],
            "max_allowed_level": adj["max_allowed_level"],
            "directional_side": adj["directional_side"],
            "price_volume": pv,
            "qualified_bull_event_ids": [e["event_id"] for e in adj["event_dimension"]["qualified_bull_events"]],
            "qualified_bear_event_ids": [e["event_id"] for e in adj["event_dimension"]["qualified_bear_events"]],
            "lock_reasons": list(adj["lock_reasons"]),
            "tier_downgrade_reasons": list(adj["tier_downgrade_reasons"]),
        }
        sanitized_sectors_r1.append(base_sec)
        sanitized_sectors_r2.append(
            {
                **base_sec,
                "risk_flags": [
                    {
                        "code": rf["code"],
                        "severity": rf["severity"],
                        "detail": rf["detail"],
                    }
                    for rf in adj["risk_flags"]
                    if include_long_aux or rf.get("code") != "long_window_unavailable"
                ],
                "excluded_events_summary": [
                    {"event_id": e["event_id"], "reason": e["reason"]}
                    for e in adj["event_dimension"]["excluded_events"]
                ],
            }
        )

    optional_payload: dict[str, Any] = {}
    if include_long_aux:
        optional_payload["long_window_aux"] = {
            "f1_ret_20d": mf["f1_ret_20d"]["value"],
            "f2_ratio_20d": mf["f2_ratio_20d"]["value"],
            "f4_bias_20d": mf["f4_bias_20d"]["value"],
            "f4_bias_60d": mf["f4_bias_60d"]["value"],
            "f4_ma_bullish_alignment": mf["f4_ma_bullish_alignment"]["value"],
            "f5_log_vol_20d": mf["f5_log_vol_20d"]["value"],
            "f5_max_drawdown_20d": mf["f5_max_drawdown_20d"]["value"],
        }
    if include_macro:
        optional_payload["macro_delta"] = {
            sid: {
                "status": comp["status"],
                "value": comp["value"],
                "unit": comp["unit"],
                "reason_code": comp["reason_code"],
            }
            for sid, comp in stage3_report["macro_formula"].items()
        }

    common_header = {
        "trade_date": snapshot.trade_date,
        "as_of_utc": snapshot.as_of_utc,
        "taxonomy_version": snapshot.taxonomy_version,
        "coverage_summary": stage3_report["coverage_summary"],
        "market_short_core": market_short,
        "events": sanitized_events,
        **optional_payload,
    }
    r1_proj = {**common_header, "sectors": sanitized_sectors_r1}
    r2_base = {**common_header, "sectors": sanitized_sectors_r2}
    return r1_proj, r2_base, event_id_map


def prepare_outbound_projections(
    *,
    snapshot: Stage3InputSnapshot,
    bundle: Stage3FormulaBundle,
    stage3_report: dict[str, Any] | None = None,
    policy: V2OutboundPolicy,
    sector_license_overrides: Mapping[tuple[str, str], str] | None = None,
    contract: V2Contract | None = None,
    taxonomy: V2Taxonomy | None = None,
) -> OutboundGateBundle:
    """Compute pre-run 4D intersection across both roles and produce zero-source projections."""
    con = contract if contract is not None else load_v2_contract()
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    report = stage3_report if stage3_report is not None else adjudicate_stage3(
        snapshot, bundle, contract=con, taxonomy=tax
    )

    field_lics = collect_full_upstream_licenses(
        snapshot,
        bundle,
        sector_license_overrides=sector_license_overrides,
        taxonomy=tax,
    )

    role_reqs = {
        "role1_analyst_llm": ROLE1_REQUIRED_FIELDS,
        "role2_risk_reviewer_llm": ROLE2_REQUIRED_FIELDS,
    }

    role_permissions: dict[str, dict[str, Any]] = {}
    all_denials: list[str] = []
    for role, req_fields in role_reqs.items():
        field_status: dict[str, dict[str, Any]] = {}
        role_ok = True
        for f_name in (*req_fields, *OPTIONAL_OUTBOUND_FIELDS):
            ok, denials = _check_field_role_permission(policy, f_name, role, field_lics[f_name])
            field_status[f_name] = {
                "permitted": ok,
                "required": f_name in req_fields,
                "upstream_licenses": list(field_lics[f_name]),
                "denials": denials,
            }
            if f_name in req_fields and not ok:
                role_ok = False
                all_denials.extend(denials)
        role_permissions[role] = {"permitted_for_required": role_ok, "fields": field_status}

    # Pre-run intersection across both roles for optional fields too
    stripped_optional: list[str] = []
    allow_long_aux = (
        role_permissions["role1_analyst_llm"]["fields"]["long_window_aux"]["permitted"]
        and role_permissions["role2_risk_reviewer_llm"]["fields"]["long_window_aux"]["permitted"]
    )
    if not allow_long_aux:
        stripped_optional.append("long_window_aux")

    allow_macro = (
        role_permissions["role1_analyst_llm"]["fields"]["macro_delta"]["permitted"]
        and role_permissions["role2_risk_reviewer_llm"]["fields"]["macro_delta"]["permitted"]
    )
    if not allow_macro:
        stripped_optional.append("macro_delta")

    allow_llm = (
        role_permissions["role1_analyst_llm"]["permitted_for_required"]
        and role_permissions["role2_risk_reviewer_llm"]["permitted_for_required"]
    )

    if not allow_llm:
        fallback_status = str(con.outbound_policy["fallback_on_missing_permission"]).upper()
        # Still emit empty event map for audit ledger completeness
        ev_map = {
            ev.event_id: {
                "event_id": ev.event_id,
                "title": ev.title,
                "impact_sectors": list(ev.impact_sectors),
                "source_licenses": sorted({str(r["source_license"]) for r in ev.evidence_refs}),
            }
            for ev in snapshot.events_as_of
        }
        return OutboundGateBundle(
            allow_llm=False,
            outbound_status=fallback_status,
            policy_digest=policy.policy_digest,
            frozen_projection_digest="",
            field_licenses=field_lics,
            role_permissions=role_permissions,
            stripped_optional_fields=tuple(stripped_optional),
            denied_reasons=tuple(sorted(set(all_denials))),
            role1_projection=None,
            role2_base_projection=None,
            event_id_map=ev_map,
        )

    r1_proj, r2_base, ev_map = _build_role_projections(
        snapshot=snapshot,
        bundle=bundle,
        stage3_report=report,
        include_long_aux=allow_long_aux,
        include_macro=allow_macro,
    )
    proj_digest = digest({"r1": r1_proj, "r2": r2_base})
    return OutboundGateBundle(
        allow_llm=True,
        outbound_status="APPROVED",
        policy_digest=policy.policy_digest,
        frozen_projection_digest=proj_digest,
        field_licenses=field_lics,
        role_permissions=role_permissions,
        stripped_optional_fields=tuple(stripped_optional),
        denied_reasons=(),
        role1_projection=r1_proj,
        role2_base_projection=r2_base,
        event_id_map=ev_map,
    )
