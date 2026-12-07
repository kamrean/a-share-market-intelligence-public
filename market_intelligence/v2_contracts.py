"""Strict Stage 0 contract loaders and validators for Market Intelligence V2."""

from dataclasses import dataclass
from pathlib import Path
import tomllib
from types import MappingProxyType
from typing import Any

from .models import Invalid

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_TAXONOMY_PATH = ROOT / "contracts" / "v2_sector_taxonomy.toml"
DEFAULT_CONTRACT_PATH = ROOT / "contracts" / "v2_global_contract.toml"

REQUIRED_BENCHMARKS = ("000001.SH", "399001.SZ", "399006.SZ")
REQUIRED_STYLE_SPREAD_PAIR = ("399006.SZ", "000001.SH")
EXCLUDED_FOREIGN_BENCHMARKS = frozenset({"KOSPI", "SP500"})
EXPECTED_SECTOR_COUNT = 31

EXPECTED_LEVELS = ("L1", "L2", "L3", "L4", "L5")
EXPECTED_BUY_LEVELS = ("L1", "L2")
EXPECTED_SELL_LEVELS = ("L4", "L5")
EXPECTED_RISK_DECISIONS = ("APPROVE", "DOWNGRADE_TO_OBSERVE", "REJECT")
EXPECTED_LONG_AUX_IDS = (4, 5, 11)
EXPECTED_OPTIONAL_IDS = (14,)
EXPECTED_FORMULA_IDS = tuple(range(1, 15))
EXPECTED_EXCLUDE_CURRENT_DAY_IDS = frozenset({2, 8})
ALLOWED_FORMULA_TIERS = frozenset(
    {"short_core", "long_aux", "event_aux", "event_resonance", "optional_macro"}
)

EXPECTED_DATE_PRECISIONS = ("exact_day", "date_range", "deadline")
EXPECTED_DEDUP_KEYS = ("subject", "action", "object", "report_period")
EXPECTED_EVENT_STATUSES = (
    "upcoming",
    "rescheduled",
    "awaiting_verification",
    "confirmed",
    "cancelled",
    "expired_unverified",
    "pruned",
)
EXPECTED_OUTBOUND_DIMENSIONS = ("source_license", "field_allowlist", "purpose", "recipient")
EXPECTED_ROLES = ("role1_analyst_llm", "role2_risk_reviewer_llm", "role3_deterministic_editor")
EXPECTED_LAYOUT_BLOCKS = (
    "block_1_market",
    "block_2_today_events",
    "block_3_sectors",
    "block_4_top3_signals",
    "block_5_upcoming_events",
)
FORBIDDEN_CAPABILITIES = (
    "broker_allowed",
    "order_execution_allowed",
    "portfolio_control_allowed",
    "vps_deployment_allowed",
    "telegram_delivery_allowed",
    "heavy_state_machine_allowed",
)


@dataclass(frozen=True)
class SectorEntry:
    """Single canonical industry sector entry with conflict-free aliases."""

    sector_code: str
    name_zh: str
    aliases: tuple[str, ...]


@dataclass(frozen=True)
class FormulaSpec:
    """Static Stage 0 definition of one deterministic V2 formula."""

    id: int
    code: str
    name_zh: str
    tier: str
    min_trading_days: int
    exclude_current_day: bool
    required_fields: tuple[str, ...]
    missing_reason_code: str
    optional: bool


@dataclass(frozen=True)
class V2Taxonomy:
    """Validated benchmark and 31-sector taxonomy snapshot."""

    schema_version: int
    taxonomy_version: str
    effective_from: str
    cross_version_backfill_forbidden: bool
    unmapped_sector_action: str
    canonical_amount_unit: str
    canonical_volume_unit: str
    forbid_volume_as_amount_fallback: bool
    required_benchmarks: tuple[str, ...]
    default_market_code: str
    style_spread_pair: tuple[str, str]
    excluded_foreign_benchmarks: tuple[str, ...]
    sectors: tuple[SectorEntry, ...]
    lookup_map: MappingProxyType


@dataclass(frozen=True)
class V2Contract:
    """Validated V2 global contract governing signals, formulas, events, and guardrails."""

    schema_version: int
    contract_version: str
    blueprint_path: str
    baseline_commit: str
    sector_taxonomy_path: str
    capabilities: MappingProxyType
    signals: MappingProxyType
    formulas_meta: MappingProxyType
    thresholds: MappingProxyType
    formula_definitions: tuple[FormulaSpec, ...]
    events_and_archive: MappingProxyType
    outbound_policy: MappingProxyType
    orchestration: MappingProxyType
    brief_layout: MappingProxyType
    stop_loss: MappingProxyType


def _load_toml_table(path: str | Path | None, default_path: Path) -> dict[str, Any]:
    target = Path(path) if path is not None else default_path
    try:
        raw = target.read_text(encoding="utf-8")
    except OSError as exc:
        raise Invalid(f"unreadable v2 contract file: {target}") from exc
    try:
        parsed = tomllib.loads(raw)
    except tomllib.TOMLDecodeError as exc:
        raise Invalid(f"invalid v2 TOML in {target}") from exc
    if not isinstance(parsed, dict):
        raise Invalid("v2 contract root must be a table")
    return parsed


def _require_non_empty_str(table: dict[str, Any], key: str) -> str:
    val = table.get(key)
    if type(val) is not str or not val.strip():
        raise Invalid(f"missing or invalid string for {key}")
    return val.strip()


def _require_bool(table: dict[str, Any], key: str, expected: bool) -> bool:
    val = table.get(key)
    if type(val) is not bool or val is not expected:
        raise Invalid(f"invariant violation on {key}: expected {expected}")
    return val


def _require_int(table: dict[str, Any], key: str, expected: int | None = None, minimum: int = 1) -> int:
    val = table.get(key)
    if type(val) is not int or val < minimum:
        raise Invalid(f"invalid integer for {key}")
    if expected is not None and val != expected:
        raise Invalid(f"invariant violation on {key}: expected {expected}")
    return val


def _require_str_tuple(table: dict[str, Any], key: str, *, non_empty: bool = True) -> tuple[str, ...]:
    val = table.get(key)
    if type(val) is not list:
        raise Invalid(f"expected list for {key}")
    cleaned = []
    for item in val:
        if type(item) is not str or not item.strip():
            raise Invalid(f"invalid string element in {key}")
        cleaned.append(item.strip())
    if non_empty and not cleaned:
        raise Invalid(f"empty list not allowed for {key}")
    return tuple(cleaned)


def _require_int_tuple(table: dict[str, Any], key: str) -> tuple[int, ...]:
    val = table.get(key)
    if type(val) is not list or not val:
        raise Invalid(f"expected non-empty integer list for {key}")
    out = []
    for item in val:
        if type(item) is not int:
            raise Invalid(f"non-integer element in {key}")
        out.append(item)
    return tuple(out)


def _require_table(parent: dict[str, Any], key: str) -> dict[str, Any]:
    val = parent.get(key)
    if not isinstance(val, dict):
        raise Invalid(f"missing table [{key}]")
    return val


def _freeze_value(val: Any) -> Any:
    if isinstance(val, dict):
        return MappingProxyType({k: _freeze_value(v) for k, v in val.items()})
    if isinstance(val, list):
        return tuple(_freeze_value(item) for item in val)
    return val


def _normalize_label(label: str) -> str:
    return label.strip().lower()


def load_v2_taxonomy(path: str | Path | None = None) -> V2Taxonomy:
    """Load and strictly validate contracts/v2_sector_taxonomy.toml."""
    data = _load_toml_table(path, DEFAULT_TAXONOMY_PATH)
    schema_version = _require_int(data, "schema_version", expected=1)
    taxonomy_version = _require_non_empty_str(data, "taxonomy_version")
    effective_from = _require_non_empty_str(data, "effective_from")
    cross_backfill = _require_bool(data, "cross_version_backfill_forbidden", True)
    unmapped_action = _require_non_empty_str(data, "unmapped_sector_action")
    if unmapped_action not in ("reject_or_unclassified", "reject"):
        raise Invalid("invalid unmapped_sector_action")
    amount_unit = _require_non_empty_str(data, "canonical_amount_unit")
    volume_unit = _require_non_empty_str(data, "canonical_volume_unit")
    if amount_unit != "CNY" or volume_unit != "SHARES":
        raise Invalid("canonical units must be CNY and SHARES")
    forbid_vol_fallback = _require_bool(data, "forbid_volume_as_amount_fallback", True)

    bench = _require_table(data, "benchmarks")
    req_bench = _require_str_tuple(bench, "required_codes")
    if req_bench != REQUIRED_BENCHMARKS:
        raise Invalid("required_codes must match fixed 3 A-share benchmarks")
    for excluded in EXCLUDED_FOREIGN_BENCHMARKS:
        if excluded in req_bench:
            raise Invalid(f"forbidden foreign benchmark in required_codes: {excluded}")

    default_market = _require_non_empty_str(bench, "default_market_code")
    if default_market != "000001.SH" or default_market not in req_bench:
        raise Invalid("default_market_code must be 000001.SH")

    spread_pair = _require_str_tuple(bench, "style_spread_pair")
    if spread_pair != REQUIRED_STYLE_SPREAD_PAIR:
        raise Invalid("style_spread_pair must be 399006.SZ vs 000001.SH")

    excluded_foreign = _require_str_tuple(bench, "excluded_foreign_benchmarks")
    if not EXCLUDED_FOREIGN_BENCHMARKS.issubset(set(excluded_foreign)):
        raise Invalid("excluded_foreign_benchmarks must exclude KOSPI and SP500")

    bench_defs = bench.get("definitions")
    if type(bench_defs) is not list or len(bench_defs) != len(REQUIRED_BENCHMARKS):
        raise Invalid("benchmark definitions must match fixed 3 benchmarks")
    def_codes = []
    for item in bench_defs:
        if not isinstance(item, dict):
            raise Invalid("invalid benchmark definition entry")
        code = _require_non_empty_str(item, "code")
        _require_non_empty_str(item, "name_zh")
        _require_non_empty_str(item, "exchange")
        tz = _require_non_empty_str(item, "timezone")
        if tz != "Asia/Shanghai":
            raise Invalid("benchmark timezone must be Asia/Shanghai")
        if type(item.get("market_default")) is not bool:
            raise Invalid("benchmark market_default must be boolean")
        def_codes.append(code)
    if tuple(def_codes) != REQUIRED_BENCHMARKS:
        raise Invalid("benchmark definitions mismatch required_codes")

    raw_sectors = data.get("sectors")
    if type(raw_sectors) is not list or len(raw_sectors) != EXPECTED_SECTOR_COUNT:
        raise Invalid(f"sectors must contain exactly {EXPECTED_SECTOR_COUNT} entries")

    seen_codes: set[str] = set()
    seen_names: set[str] = set()
    lookup: dict[str, str] = {}
    parsed_sectors: list[SectorEntry] = []

    for row in raw_sectors:
        if not isinstance(row, dict):
            raise Invalid("sector entry must be a table")
        code = _require_non_empty_str(row, "sector_code")
        name_zh = _require_non_empty_str(row, "name_zh")
        aliases = _require_str_tuple(row, "aliases")
        if code in seen_codes:
            raise Invalid(f"duplicate sector_code: {code}")
        if name_zh in seen_names:
            raise Invalid(f"duplicate sector name_zh: {name_zh}")
        seen_codes.add(code)
        seen_names.add(name_zh)

        for label in (code, name_zh, *aliases):
            norm = _normalize_label(label)
            existing = lookup.get(norm)
            if existing is not None and existing != code:
                raise Invalid(f"alias collision on '{label}': {existing} vs {code}")
            lookup[norm] = code

        parsed_sectors.append(SectorEntry(sector_code=code, name_zh=name_zh, aliases=aliases))

    return V2Taxonomy(
        schema_version=schema_version,
        taxonomy_version=taxonomy_version,
        effective_from=effective_from,
        cross_version_backfill_forbidden=cross_backfill,
        unmapped_sector_action=unmapped_action,
        canonical_amount_unit=amount_unit,
        canonical_volume_unit=volume_unit,
        forbid_volume_as_amount_fallback=forbid_vol_fallback,
        required_benchmarks=req_bench,
        default_market_code=default_market,
        style_spread_pair=spread_pair,
        excluded_foreign_benchmarks=excluded_foreign,
        sectors=tuple(parsed_sectors),
        lookup_map=MappingProxyType(lookup),
    )


def _validate_formula_definitions(
    formulas_tbl: dict[str, Any],
) -> tuple[tuple[FormulaSpec, ...], dict[str, Any]]:
    _require_bool(formulas_tbl, "cold_start_single_global_gate_forbidden", True)
    cov = formulas_tbl.get("min_cross_section_coverage")
    if type(cov) is not float or not 0.0 < cov <= 1.0:
        raise Invalid("min_cross_section_coverage must be a float in (0, 1]")

    l2_l4_req = _require_int_tuple(formulas_tbl, "l2_l4_required_formula_ids")
    l1_l5_req = _require_int_tuple(formulas_tbl, "l1_l5_required_formula_ids")
    long_aux = _require_int_tuple(formulas_tbl, "long_window_aux_formula_ids")
    opt_ids = _require_int_tuple(formulas_tbl, "optional_formula_ids")

    if long_aux != EXPECTED_LONG_AUX_IDS:
        raise Invalid("long_window_aux_formula_ids must be [4, 5, 11]")
    if opt_ids != EXPECTED_OPTIONAL_IDS:
        raise Invalid("optional_formula_ids must be [14]")

    blocked_from_required = set(long_aux) | set(opt_ids)
    if set(l2_l4_req) & blocked_from_required or set(l1_l5_req) & blocked_from_required:
        raise Invalid("long-window auxiliary or optional formulas cannot block short-window L1-L5 tiers")

    valid_ids = set(EXPECTED_FORMULA_IDS)
    if not set(l2_l4_req).issubset(valid_ids) or not set(l1_l5_req).issubset(valid_ids):
        raise Invalid("required formula IDs out of range")
    if not set(l2_l4_req).issubset(set(l1_l5_req)):
        raise Invalid("l1_l5_required_formula_ids must include l2_l4_required_formula_ids")

    thresholds = _require_table(formulas_tbl, "thresholds")
    for k, v in thresholds.items():
        if type(v) not in (int, float):
            raise Invalid(f"threshold {k} must be numeric")

    raw_defs = formulas_tbl.get("definitions")
    if type(raw_defs) is not list or len(raw_defs) != len(EXPECTED_FORMULA_IDS):
        raise Invalid("formulas.definitions must declare exactly 14 formulas")

    seen_ids: set[int] = set()
    seen_codes: set[str] = set()
    parsed: list[FormulaSpec] = []
    for item in raw_defs:
        if not isinstance(item, dict):
            raise Invalid("formula definition must be a table")
        fid = _require_int(item, "id", minimum=1)
        code = _require_non_empty_str(item, "code")
        name_zh = _require_non_empty_str(item, "name_zh")
        tier = _require_non_empty_str(item, "tier")
        if tier not in ALLOWED_FORMULA_TIERS:
            raise Invalid(f"invalid formula tier '{tier}' for formula {fid}")
        min_days = _require_int(item, "min_trading_days", minimum=1)
        excl = item.get("exclude_current_day")
        if type(excl) is not bool:
            raise Invalid(f"exclude_current_day must be bool for formula {fid}")
        req_fields = _require_str_tuple(item, "required_fields")
        missing_code = _require_non_empty_str(item, "missing_reason_code")
        optional = item.get("optional")
        if type(optional) is not bool:
            raise Invalid(f"optional must be bool for formula {fid}")

        if fid in seen_ids or fid not in valid_ids:
            raise Invalid(f"duplicate or invalid formula id: {fid}")
        if code in seen_codes:
            raise Invalid(f"duplicate formula code: {code}")
        seen_ids.add(fid)
        seen_codes.add(code)

        if fid in EXPECTED_EXCLUDE_CURRENT_DAY_IDS and excl is not True:
            raise Invalid(f"formula {fid} must exclude current day from baseline")
        if fid == 14 and optional is not True:
            raise Invalid("formula 14 must remain optional")
        if fid != 14 and optional is True:
            raise Invalid(f"formula {fid} must not be marked optional")
        if fid in EXPECTED_LONG_AUX_IDS and tier != "long_aux":
            raise Invalid(f"formula {fid} must have tier long_aux")

        parsed.append(
            FormulaSpec(
                id=fid,
                code=code,
                name_zh=name_zh,
                tier=tier,
                min_trading_days=min_days,
                exclude_current_day=excl,
                required_fields=req_fields,
                missing_reason_code=missing_code,
                optional=optional,
            )
        )

    if tuple(spec.id for spec in parsed) != EXPECTED_FORMULA_IDS:
        raise Invalid("formula definitions must be ordered 1..14")

    meta = {
        "cold_start_single_global_gate_forbidden": True,
        "min_cross_section_coverage": cov,
        "l2_l4_required_formula_ids": l2_l4_req,
        "l1_l5_required_formula_ids": l1_l5_req,
        "long_window_aux_formula_ids": long_aux,
        "optional_formula_ids": opt_ids,
    }
    return tuple(parsed), meta


def load_v2_contract(path: str | Path | None = None) -> V2Contract:
    """Load and strictly validate contracts/v2_global_contract.toml."""
    data = _load_toml_table(path, DEFAULT_CONTRACT_PATH)
    meta = _require_table(data, "meta")
    schema_version = _require_int(meta, "schema_version", expected=1)
    contract_version = _require_non_empty_str(meta, "contract_version")
    blueprint_path = _require_non_empty_str(meta, "blueprint_path")
    baseline_commit = _require_non_empty_str(meta, "baseline_commit")
    taxonomy_path = _require_non_empty_str(meta, "sector_taxonomy_path")
    if blueprint_path != "BLUEPRINT_V2.md":
        raise Invalid("blueprint_path must reference BLUEPRINT_V2.md")

    caps = _require_table(meta, "capabilities")
    _require_bool(caps, "personal_graded_signals_allowed", True)
    for cap in FORBIDDEN_CAPABILITIES:
        _require_bool(caps, cap, False)

    signals = _require_table(data, "signals")
    if _require_str_tuple(signals, "levels") != EXPECTED_LEVELS:
        raise Invalid("signals.levels must be L1..L5")
    if _require_non_empty_str(signals, "default_level") != "L3":
        raise Invalid("signals.default_level must be L3")
    if _require_str_tuple(signals, "buy_levels") != EXPECTED_BUY_LEVELS:
        raise Invalid("signals.buy_levels must be L1, L2")
    if _require_str_tuple(signals, "sell_levels") != EXPECTED_SELL_LEVELS:
        raise Invalid("signals.sell_levels must be L4, L5")
    _require_bool(signals, "dual_evidence_required_for_direction", True)
    _require_bool(signals, "allow_downgrade_direction_flip", False)
    _require_bool(signals, "forbid_constituent_auto_mapping", True)
    if _require_str_tuple(signals, "risk_decisions") != EXPECTED_RISK_DECISIONS:
        raise Invalid("invalid risk_decisions enumeration")
    _require_bool(signals, "forbid_direction_on_risk_absent", True)
    _require_int(signals, "max_sector_cards", expected=3)
    _require_bool(signals, "allow_fewer_than_max_cards", True)
    sell_semantics = _require_non_empty_str(signals, "sell_semantics_non_holder")
    if "减持" not in sell_semantics or "不抄底" not in sell_semantics:
        raise Invalid("sell_semantics_non_holder must clarify holder reduce and non-holder avoid")
    _require_non_empty_str(signals, "price_volume_single_dimension_group")
    _require_bool(signals, "future_reminder_not_realized_evidence", True)

    formulas_tbl = _require_table(data, "formulas")
    formula_defs, formulas_meta = _validate_formula_definitions(formulas_tbl)

    events = _require_table(data, "events_and_archive")
    if _require_non_empty_str(events, "timezone") != "Asia/Shanghai":
        raise Invalid("events timezone must be Asia/Shanghai")
    if _require_str_tuple(events, "date_precisions") != EXPECTED_DATE_PRECISIONS:
        raise Invalid("invalid date_precisions")
    if _require_str_tuple(events, "single_day_reminder_precisions") != ("exact_day",):
        raise Invalid("single_day_reminder_precisions must strictly be ['exact_day']")
    if _require_str_tuple(events, "statuses") != EXPECTED_EVENT_STATUSES:
        raise Invalid("invalid event statuses list")
    if _require_str_tuple(events, "dedup_keys") != EXPECTED_DEDUP_KEYS:
        raise Invalid("invalid event dedup_keys")
    if _require_non_empty_str(events, "reminder_mode") != "broadcast_cooldown":
        raise Invalid("reminder_mode must be broadcast_cooldown")
    _require_int(events, "cooldown_calendar_days", expected=3)
    _require_bool(events, "last_trading_day_fallback", True)
    _require_bool(events, "merge_overdue_on_catchup", True)
    _require_int(events, "awaiting_verification_max_trading_days", expected=5)
    _require_bool(events, "cold_archive_preserve_if_referenced", True)
    _require_bool(events, "resonance_window_strictly_after_received_at", True)

    outbound = _require_table(data, "outbound_policy")
    if _require_str_tuple(outbound, "dimensions") != EXPECTED_OUTBOUND_DIMENSIONS:
        raise Invalid("outbound_policy must enforce all 4 dimensions")
    _require_bool(outbound, "derived_traces_all_upstream_licenses", True)
    _require_bool(outbound, "pre_run_intersection_required", True)
    if _require_non_empty_str(outbound, "fallback_on_missing_permission") != "local_observe_only":
        raise Invalid("missing outbound permission must fall back to local_observe_only")

    orch = _require_table(data, "orchestration")
    if _require_str_tuple(orch, "roles") != EXPECTED_ROLES:
        raise Invalid("orchestration must define the 3 lightweight V2 roles")
    _require_bool(orch, "two_stage_adjudication", True)
    _require_bool(orch, "reserve_risk_budget_upfront", True)
    _require_int(orch, "max_retries_when_usage_known", expected=1)
    _require_bool(orch, "require_finish_reason_stop", True)
    _require_bool(orch, "preserve_legacy_safe_text", True)
    _require_bool(orch, "v2_free_text_guard_isolated", True)

    layout = _require_table(data, "brief_layout")
    if _require_str_tuple(layout, "blocks") != EXPECTED_LAYOUT_BLOCKS:
        raise Invalid("brief_layout.blocks must follow the 5-block sequence")
    _require_bool(layout, "unnumbered_headings", True)
    _require_bool(layout, "hide_empty_today_events", True)
    _require_int(layout, "max_today_events", expected=5)
    _require_int(layout, "max_upcoming_events", expected=5)
    _require_bool(layout, "deduplicate_landed_from_upcoming", True)
    hard_blocks = _require_str_tuple(layout, "zero_source_leak_hard_blocks")
    for required_block in ("url", "domain", "evidence_id", "footnote_tag", "secret"):
        if required_block not in hard_blocks:
            raise Invalid(f"zero_source_leak_hard_blocks missing {required_block}")
    _require_bool(layout, "context_aware_attribution_guard", True)
    _require_bool(layout, "shared_run_id_private_ledger", True)

    stop_loss = _require_table(data, "stop_loss")
    _require_int(stop_loss, "max_candidate_market_sources", expected=2)
    _require_int(stop_loss, "max_new_news_sources", expected=3)
    _require_bool(stop_loss, "local_daily_table_fallback_enabled", True)
    _require_bool(stop_loss, "forbid_current_constituent_backfill", True)
    _require_bool(stop_loss, "forbid_threshold_overfitting_for_quota", True)
    _require_bool(stop_loss, "forbid_multi_round_llm_debate", True)

    return V2Contract(
        schema_version=schema_version,
        contract_version=contract_version,
        blueprint_path=blueprint_path,
        baseline_commit=baseline_commit,
        sector_taxonomy_path=taxonomy_path,
        capabilities=_freeze_value(caps),
        signals=_freeze_value(signals),
        formulas_meta=_freeze_value(formulas_meta),
        thresholds=_freeze_value(formulas_tbl["thresholds"]),
        formula_definitions=formula_defs,
        events_and_archive=_freeze_value(events),
        outbound_policy=_freeze_value(outbound),
        orchestration=_freeze_value(orch),
        brief_layout=_freeze_value(layout),
        stop_loss=_freeze_value(stop_loss),
    )


def validate_v2_contracts(
    taxonomy_path: str | Path | None = None,
    contract_path: str | Path | None = None,
) -> dict[str, object]:
    """Validate both Stage 0 V2 contracts and return a deterministic summary."""
    taxonomy = load_v2_taxonomy(taxonomy_path)
    contract = load_v2_contract(contract_path)
    if taxonomy_path is None and contract.sector_taxonomy_path != "contracts/v2_sector_taxonomy.toml":
        raise Invalid("sector_taxonomy_path mismatch")
    return {
        "taxonomy_version": taxonomy.taxonomy_version,
        "sector_count": len(taxonomy.sectors),
        "benchmarks": taxonomy.required_benchmarks,
        "contract_version": contract.contract_version,
        "formula_count": len(contract.formula_definitions),
        "default_level": contract.signals["default_level"],
    }


def resolve_sector_code(
    name_or_alias: str,
    taxonomy: V2Taxonomy | None = None,
) -> str | None:
    """Resolve an industry sector name, code, or alias to its canonical sector_code."""
    if type(name_or_alias) is not str:
        return None
    norm = _normalize_label(name_or_alias)
    if not norm:
        return None
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    return tax.lookup_map.get(norm)
