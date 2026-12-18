"""Strict Stage 0 contract loader and cross-validator for Market Intelligence V3."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import date
import json
import math
from pathlib import Path
import sys
import tomllib
from types import MappingProxyType
from typing import Any, Sequence

from .models import Invalid, digest
from .v2_contracts import V2Contract, V2Taxonomy, load_v2_contract, load_v2_taxonomy

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_V3_CONTRACT_PATH = ROOT / "contracts" / "v3_extension.toml"

EXPECTED_BASELINE_COMMIT = "be968e3"
EXPECTED_V3_DB_BYTES = 268435456  # 256 MiB fixed cap
EXPECTED_V3_PAGE_COUNT = 65536
SQLITE_PAGE_SIZE = 4096
EXPECTED_TRUTH_BUY_EXCESS_MIN = 0.01
EXPECTED_TRUTH_SELL_EXCESS_MAX = -0.01
EXPECTED_PROMPT_EVENT_LIMIT = 25
EXPECTED_MAX_POSTS_PER_RUN = 5
EXPECTED_MAX_CALLS_PER_DAY = 8

EXPECTED_TOP_LEVEL_SECTIONS = frozenset(
    {
        "meta",
        "storage",
        "data_sources",
        "watchlist",
        "formulas",
        "events_and_resolution",
        "evaluation",
        "outbound_policy_v3",
        "orchestration_v3",
        "brief_layout_v3",
        "corrections_m3",
        "acceptance",
        "stop_loss",
    }
)
ALLOWED_META_KEYS = frozenset(
    {
        "schema_version",
        "contract_version",
        "blueprint_path",
        "v2_contract_path",
        "v2_taxonomy_path",
        "baseline_commit",
        "capabilities",
    }
)
ALLOWED_CAPABILITY_KEYS = frozenset(
    {
        "personal_graded_signals_allowed",
        "constituent_watchlist_observe_only_allowed",
        "constituent_individual_signals_allowed",
        "broker_allowed",
        "order_execution_allowed",
        "portfolio_control_allowed",
        "vps_deployment_allowed",
        "telegram_delivery_allowed",
        "kospi_sp500_allowed",
        "sec_edgar_allowed",
        "heavy_state_machine_allowed",
        "pdf_fulltext_scraping_allowed",
    }
)
FORBIDDEN_V3_CAPABILITIES = (
    "constituent_individual_signals_allowed",
    "broker_allowed",
    "order_execution_allowed",
    "portfolio_control_allowed",
    "vps_deployment_allowed",
    "telegram_delivery_allowed",
    "kospi_sp500_allowed",
    "sec_edgar_allowed",
    "heavy_state_machine_allowed",
    "pdf_fulltext_scraping_allowed",
)

EXPECTED_STORAGE_KEYS = frozenset(
    {
        "external_subdir",
        "max_db_bytes",
        "max_page_count",
        "v2_read_only_import_only",
        "record_kinds",
        "batch_origin_kinds",
        "require_received_at_le_as_of_utc",
        "exclude_backfill_from_forward_stats",
    }
)
EXPECTED_DATA_SOURCES_KEYS = frozenset(
    {
        "strategy",
        "primary_market_provider",
        "primary_env_var",
        "fallback_market_providers",
        "allowed_http_methods",
        "calendar_coverage_start",
        "calendar_coverage_end",
        "per_domain_max_candidates",
        "taxonomy_history_effective_from",
    }
)
EXPECTED_WATCHLIST_KEYS = frozenset(
    {
        "mode",
        "max_stocks_per_sector",
        "min_stocks_per_sector",
        "allow_llm_stock_invention",
        "exclude_st_and_suspended",
        "exclude_low_liquidity",
        "allowed_stock_code_block",
        "forbid_stock_price_targets_and_sizing",
    }
)
EXPECTED_FORMULAS_KEYS = frozenset(
    {
        "base_v2_formula_ids",
        "extension_formula_ids",
        "definitions",
    }
)
EXPECTED_EVENTS_KEYS = frozenset(
    {
        "tier_a_auto_confirm_requires_exact_4tuple",
        "require_non_empty_report_period_for_cross_period_merge",
        "tier_b_auto_confirm_forbidden",
        "require_actual_event_date_le_trade_date_for_confirm",
        "idempotency_key_fields",
        "strip_stock_codes_before_ingest_sources",
        "cluster_compress_threshold",
        "require_uniform_utc_cutoff_reconstruction",
    }
)
EXPECTED_EVALUATION_KEYS = frozenset(
    {
        "universe_size",
        "benchmark_symbol",
        "horizons",
        "shadow_default_llm_posts",
        "truth_buy_excess_min",
        "truth_sell_excess_max",
        "false_negative_attribution_buckets",
        "role2_min_bucket_samples_for_hit_rate",
        "role2_formal_only",
        "role2_below_min_samples_token",
        "require_settled_at_le_as_of_utc",
    }
)
EXPECTED_OUTBOUND_KEYS = frozenset(
    {
        "allow_empty_license_set",
        "default_unknown_license",
        "single_noncore_event_source_denial_mode",
        "prompt_event_truncation_limit",
        "extension_outbound_fields",
    }
)
EXPECTED_ORCHESTRATION_KEYS = frozenset(
    {
        "llm_roles",
        "max_total_posts_per_run",
        "default_max_calls_per_day",
        "upfront_reserve_all_roles",
        "role2_event_verdicts",
    }
)
EXPECTED_LAYOUT_KEYS = frozenset(
    {
        "block_count",
        "blocks",
        "omittable_blocks",
        "require_english_attribution_guard",
        "block_6_filter_before_top_n",
        "ack_only_rendered_upcoming",
    }
)
EXPECTED_CORRECTIONS_KEYS = frozenset(
    {
        "immutable_original_artifacts",
        "separate_correction_run_dir",
        "zero_source_addendum_required",
        "skip_reminder_ack",
        "separate_original_and_corrected_eval",
        "unique_supersedes_leaf_chain",
    }
)
EXPECTED_ACCEPTANCE_KEYS = frozenset(
    {
        "dual_track",
        "track1_min_consecutive_formal_dual_review_days",
        "track1_exclude_degraded_observe_days",
        "track1_min_controlled_m3_drills",
        "track2_min_live_days",
        "track2_min_dedup_matured_t5_direction_samples",
        "track2_dedup_key",
    }
)
EXPECTED_STOP_LOSS_KEYS = frozenset(
    {
        "max_candidate_sources_per_new_domain",
        "local_daily_table_fallback_enabled",
        "forbid_current_constituent_backfill",
        "forbid_threshold_overfitting_for_quota",
        "forbid_multi_round_llm_debate",
        "forbid_pdf_fulltext_scraping",
        "require_shadow_ablation_before_formula_promotion",
    }
)

EXPECTED_RECORD_KINDS = ("formal", "shadow", "replay", "drill")
EXPECTED_BATCH_ORIGIN_KINDS = ("live_capture", "historical_backfill", "revision")
EXPECTED_FALLBACK_PROVIDERS = (
    "akshare_isolated",
    "v2_public_sws_sse_szse_369",
    "local_daily_table",
)
EXPECTED_HTTP_METHODS = ("GET", "POST")
EXPECTED_V2_FORMULA_IDS = tuple(range(1, 15))
EXPECTED_V3_FORMULA_IDS = tuple(range(15, 25))

# Exact canonical specs pinned to BLUEPRINT_V3.md F15..F24 so swapping codes or weakening gates fails validation.
EXPECTED_V3_FORMULA_PIN: dict[int, dict[str, Any]] = {
    15: {
        "code": "sector_valuation_percentile",
        "tier": "valuation_aux",
        "min_trading_days": 720,
        "required_fields": ("sector_pe_ttm", "sector_pb", "taxonomy_version"),
        "missing_reason_code": "insufficient_valuation_history",
        "optional": True,
        "cannot_double_count_with_f13": False,
    },
    16: {
        "code": "macro_liquidity_regime",
        "tier": "macro_regime",
        "min_trading_days": 2,
        "required_fields": ("macro_series_value", "macro_release_cutoff"),
        "missing_reason_code": "insufficient_macro_regime",
        "optional": True,
        "cannot_double_count_with_f13": False,
    },
    17: {
        "code": "event_post_anchor_ar",
        "tier": "event_study",
        "min_trading_days": 2,
        "required_fields": ("confirmed_anchor_utc", "sector_return", "benchmark_return"),
        "missing_reason_code": "pending_event_study_window",
        "optional": True,
        "cannot_double_count_with_f13": True,
    },
    18: {
        "code": "event_multi_day_car",
        "tier": "event_study",
        "min_trading_days": 4,
        "required_fields": ("confirmed_anchor_utc", "sector_return", "benchmark_return"),
        "missing_reason_code": "pending_event_car_window",
        "optional": True,
        "cannot_double_count_with_f13": True,
    },
    19: {
        "code": "market_sector_tr_atr14",
        "tier": "optional_ohlc",
        "min_trading_days": 15,
        "required_fields": ("open", "high", "low", "close", "prev_close"),
        "missing_reason_code": "missing_ohlc",
        "optional": True,
        "cannot_double_count_with_f13": False,
    },
    20: {
        "code": "intraday_amplitude_upper_shadow",
        "tier": "optional_ohlc",
        "min_trading_days": 1,
        "required_fields": ("open", "high", "low", "close"),
        "missing_reason_code": "missing_ohlc",
        "optional": True,
        "cannot_double_count_with_f13": False,
    },
    21: {
        "code": "sector_breadth_top5_concentration",
        "tier": "market_breadth",
        "min_trading_days": 1,
        "required_fields": ("sector_return", "sector_turnover", "cross_section_coverage"),
        "missing_reason_code": "insufficient_coverage",
        "optional": False,
        "cannot_double_count_with_f13": False,
    },
    22: {
        "code": "constituent_breadth_dispersion",
        "tier": "optional_constituent",
        "min_trading_days": 1,
        "required_fields": ("point_in_time_constituents", "constituent_return"),
        "missing_reason_code": "missing_constituent_data",
        "optional": True,
        "cannot_double_count_with_f13": False,
    },
    23: {
        "code": "margin_and_connect_flow_proxy",
        "tier": "optional_flow",
        "min_trading_days": 2,
        "required_fields": ("margin_balance_or_net_buy", "flow_source_disclosure_tag"),
        "missing_reason_code": "missing_flow_data",
        "optional": True,
        "cannot_double_count_with_f13": False,
    },
    24: {
        "code": "sector_leader_watchlist_filter",
        "tier": "watchlist_observe",
        "min_trading_days": 5,
        "required_fields": (
            "point_in_time_constituents",
            "stock_turnover",
            "stock_float_mv",
            "stock_rs",
        ),
        "missing_reason_code": "missing_constituent_data",
        "optional": True,
        "cannot_double_count_with_f13": False,
    },
}

EXPECTED_EVAL_HORIZONS = (1, 3, 5)
EXPECTED_FN_BUCKETS = (
    "formula_not_met",
    "event_unconfirmed",
    "risk_downgraded_or_rejected",
    "top3_truncated",
)
EXPECTED_EXTENSION_OUTBOUND_FIELDS = (
    "v3_macro_regime",
    "v3_ohlc_risk_flags",
    "v3_valuation_pct",
    "v3_breadth_flow",
    "v3_event_study",
    "v3_mature_hit_rate",
    "role0_triage_projection",
)
EXPECTED_V3_LLM_ROLES = (
    "role0_event_triage_llm",
    "role1_analyst_llm",
    "role2_risk_reviewer_llm",
)
EXPECTED_ROLE2_EVENT_VERDICTS = ("KEEP", "DOWNGRADE", "DROP")
EXPECTED_V3_LAYOUT_BLOCKS = (
    "block_1_market",
    "block_2_macro_risk",
    "block_3_today_events",
    "block_4_sectors",
    "block_5_top3_signals",
    "block_6_upcoming_events",
    "block_7_tracking_corrections",
)


@dataclass(frozen=True)
class V3FormulaSpec:
    """Static Stage 0 definition of one deterministic V3 extension formula."""

    id: int
    code: str
    name_zh: str
    tier: str
    min_trading_days: int
    required_fields: tuple[str, ...]
    missing_reason_code: str
    optional: bool
    shadow_only_until_validated: bool
    cannot_double_count_with_f13: bool


@dataclass(frozen=True)
class V3ExtensionContract:
    """Validated V3 static extension contract extending V2 contracts."""

    schema_version: int
    contract_version: str
    blueprint_path: str
    v2_contract_path: str
    v2_taxonomy_path: str
    baseline_commit: str
    capabilities: MappingProxyType
    storage: MappingProxyType
    data_sources: MappingProxyType
    watchlist: MappingProxyType
    base_v2_formula_ids: tuple[int, ...]
    extension_formula_ids: tuple[int, ...]
    formula_definitions: tuple[V3FormulaSpec, ...]
    events_and_resolution: MappingProxyType
    evaluation: MappingProxyType
    outbound_policy_v3: MappingProxyType
    orchestration_v3: MappingProxyType
    brief_layout_v3: MappingProxyType
    corrections_m3: MappingProxyType
    acceptance: MappingProxyType
    stop_loss: MappingProxyType


def _load_toml_table(path: str | Path | None, default_path: Path) -> dict[str, Any]:
    target = Path(path) if path is not None else default_path
    try:
        raw = target.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise Invalid(f"unreadable or non-UTF8 v3 contract file: {target}") from exc
    try:
        parsed = tomllib.loads(raw)
    except tomllib.TOMLDecodeError as exc:
        raise Invalid(f"invalid v3 TOML in {target}") from exc
    if not isinstance(parsed, dict):
        raise Invalid("v3 contract root must be a table")
    return parsed


def _require_table(parent: dict[str, Any], key: str, expected_keys: frozenset[str] | None = None) -> dict[str, Any]:
    val = parent.get(key)
    if not isinstance(val, dict):
        raise Invalid(f"missing table [{key}]")
    if expected_keys is not None and set(val.keys()) != expected_keys:
        diff = sorted(set(val.keys()) ^ expected_keys)
        raise Invalid(f"unexpected or missing keys in [{key}]: {diff}")
    return val


def _require_exact_str(table: dict[str, Any], key: str) -> str:
    """Require non-empty string with zero leading/trailing padding whitespace."""
    val = table.get(key)
    if type(val) is not str or not val or val != val.strip():
        raise Invalid(f"missing or padded string for {key}")
    return val


def _require_bool(table: dict[str, Any], key: str, expected: bool) -> bool:
    val = table.get(key)
    if type(val) is not bool or val is not expected:
        raise Invalid(f"invariant violation on {key}: expected {expected}")
    return val


def _require_int(
    table: dict[str, Any],
    key: str,
    *,
    expected: int | None = None,
    minimum: int = 1,
    maximum: int | None = None,
) -> int:
    val = table.get(key)
    if type(val) is not int or val < minimum:
        raise Invalid(f"invalid integer for {key}")
    if maximum is not None and val > maximum:
        raise Invalid(f"integer out of range for {key}: {val} > {maximum}")
    if expected is not None and val != expected:
        raise Invalid(f"invariant violation on {key}: expected {expected}")
    return val


def _require_finite_float(
    table: dict[str, Any],
    key: str,
    *,
    expected: float | None = None,
) -> float:
    val = table.get(key)
    if type(val) is not float or not math.isfinite(val):
        raise Invalid(f"invalid finite float for {key}")
    if expected is not None and val != expected:
        raise Invalid(f"invariant violation on {key}: expected {expected!r}, got {val!r}")
    return val


def _require_iso_date(table: dict[str, Any], key: str) -> date:
    raw = _require_exact_str(table, key)
    try:
        return date.fromisoformat(raw)
    except ValueError as exc:
        raise Invalid(f"invalid ISO date for {key}: {raw}") from exc


def _require_str_tuple(
    table: dict[str, Any],
    key: str,
    *,
    non_empty: bool = True,
) -> tuple[str, ...]:
    val = table.get(key)
    if type(val) is not list:
        raise Invalid(f"expected list for {key}")
    cleaned: list[str] = []
    for item in val:
        if type(item) is not str or not item or item != item.strip():
            raise Invalid(f"invalid or padded string element in {key}")
        cleaned.append(item)
    if non_empty and not cleaned:
        raise Invalid(f"empty list not allowed for {key}")
    return tuple(cleaned)


def _require_int_tuple(table: dict[str, Any], key: str) -> tuple[int, ...]:
    val = table.get(key)
    if type(val) is not list or not val:
        raise Invalid(f"expected non-empty integer list for {key}")
    out: list[int] = []
    for item in val:
        if type(item) is not int:
            raise Invalid(f"non-integer element in {key}")
        out.append(item)
    return tuple(out)


def _freeze_value(val: Any) -> Any:
    if isinstance(val, dict):
        return MappingProxyType({k: _freeze_value(v) for k, v in val.items()})
    if isinstance(val, list):
        return tuple(_freeze_value(item) for item in val)
    return val


def _thaw_value(val: Any) -> Any:
    if isinstance(val, (MappingProxyType, dict)):
        return {k: _thaw_value(v) for k, v in val.items()}
    if isinstance(val, (tuple, list)):
        return [_thaw_value(item) for item in val]
    return val


def _validate_v3_formulas(
    formulas_tbl: dict[str, Any],
    v2_contract: V2Contract,
) -> tuple[tuple[int, ...], tuple[int, ...], tuple[V3FormulaSpec, ...]]:
    base_ids = _require_int_tuple(formulas_tbl, "base_v2_formula_ids")
    ext_ids = _require_int_tuple(formulas_tbl, "extension_formula_ids")
    v2_ids = tuple(spec.id for spec in v2_contract.formula_definitions)
    v2_codes = {spec.code for spec in v2_contract.formula_definitions}

    if base_ids != v2_ids or base_ids != EXPECTED_V2_FORMULA_IDS:
        raise Invalid("base_v2_formula_ids must preserve frozen V2 formulas 1..14")
    if ext_ids != EXPECTED_V3_FORMULA_IDS:
        raise Invalid("extension_formula_ids must strictly be [15..24]")
    if set(base_ids) & set(ext_ids):
        raise Invalid("V3 formula IDs must not overlap with V2 formula IDs")

    raw_defs = formulas_tbl.get("definitions")
    if type(raw_defs) is not list or len(raw_defs) != len(EXPECTED_V3_FORMULA_IDS):
        raise Invalid("V3 formulas.definitions must declare exactly 10 formulas (F15..F24)")

    expected_def_keys = {
        "id",
        "code",
        "name_zh",
        "tier",
        "min_trading_days",
        "required_fields",
        "missing_reason_code",
        "optional",
        "shadow_only_until_validated",
        "cannot_double_count_with_f13",
    }
    seen_ids: set[int] = set()
    seen_codes: set[str] = set()
    parsed: list[V3FormulaSpec] = []

    for row in raw_defs:
        if not isinstance(row, dict) or set(row.keys()) != expected_def_keys:
            raise Invalid("invalid V3 formula definition fields")
        fid = _require_int(row, "id", minimum=15, maximum=24)
        code = _require_exact_str(row, "code")
        name_zh = _require_exact_str(row, "name_zh")
        tier = _require_exact_str(row, "tier")
        min_days = _require_int(row, "min_trading_days", minimum=1)
        req_fields = _require_str_tuple(row, "required_fields")
        missing_code = _require_exact_str(row, "missing_reason_code")
        optional = row.get("optional")
        if type(optional) is not bool:
            raise Invalid(f"optional must be boolean for F{fid}")
        shadow_only = _require_bool(row, "shadow_only_until_validated", True)
        no_double_f13 = row.get("cannot_double_count_with_f13")
        if type(no_double_f13) is not bool:
            raise Invalid(f"cannot_double_count_with_f13 must be boolean for F{fid}")

        if fid in seen_ids or fid not in EXPECTED_V3_FORMULA_PIN:
            raise Invalid(f"duplicate or out-of-range V3 formula id: {fid}")
        if code in seen_codes or code in v2_codes:
            raise Invalid(f"duplicate or V2-colliding V3 formula code: {code}")
        seen_ids.add(fid)
        seen_codes.add(code)

        pin = EXPECTED_V3_FORMULA_PIN[fid]
        if code != pin["code"]:
            raise Invalid(f"F{fid} code mismatch: expected {pin['code']}, got {code}")
        if tier != pin["tier"]:
            raise Invalid(f"F{fid} tier mismatch: expected {pin['tier']}, got {tier}")
        if min_days != pin["min_trading_days"]:
            raise Invalid(f"F{fid} min_trading_days mismatch: expected {pin['min_trading_days']}, got {min_days}")
        if req_fields != pin["required_fields"]:
            raise Invalid(f"F{fid} required_fields mismatch")
        if missing_code != pin["missing_reason_code"]:
            raise Invalid(f"F{fid} missing_reason_code mismatch")
        if optional is not pin["optional"]:
            raise Invalid(f"F{fid} optional flag mismatch")
        if no_double_f13 is not pin["cannot_double_count_with_f13"]:
            raise Invalid(f"F{fid} cannot_double_count_with_f13 mismatch")

        parsed.append(
            V3FormulaSpec(
                id=fid,
                code=code,
                name_zh=name_zh,
                tier=tier,
                min_trading_days=min_days,
                required_fields=req_fields,
                missing_reason_code=missing_code,
                optional=optional,
                shadow_only_until_validated=shadow_only,
                cannot_double_count_with_f13=no_double_f13,
            )
        )

    if tuple(spec.id for spec in parsed) != EXPECTED_V3_FORMULA_IDS:
        raise Invalid("V3 formula definitions must be strictly ordered 15..24")
    return base_ids, ext_ids, tuple(parsed)


def load_v3_extension_contract(
    path: str | Path | None = None,
    *,
    v2_contract: V2Contract | None = None,
    v2_taxonomy: V2Taxonomy | None = None,
) -> V3ExtensionContract:
    """Load and strictly validate contracts/v3_extension.toml against frozen V2 invariants."""
    data = _load_toml_table(path, DEFAULT_V3_CONTRACT_PATH)
    if set(data.keys()) != EXPECTED_TOP_LEVEL_SECTIONS:
        raise Invalid(
            f"unexpected or missing V3 top-level sections: {sorted(set(data.keys()) ^ EXPECTED_TOP_LEVEL_SECTIONS)}"
        )

    v2_con = v2_contract if v2_contract is not None else load_v2_contract()
    v2_tax = v2_taxonomy if v2_taxonomy is not None else load_v2_taxonomy()

    meta = _require_table(data, "meta", ALLOWED_META_KEYS)
    schema_version = _require_int(meta, "schema_version", expected=1)
    contract_version = _require_exact_str(meta, "contract_version")
    if contract_version != "v3.0":
        raise Invalid("contract_version must be v3.0")
    blueprint_path = _require_exact_str(meta, "blueprint_path")
    if blueprint_path != "BLUEPRINT_V3.md":
        raise Invalid("blueprint_path must reference BLUEPRINT_V3.md")
    v2_contract_path = _require_exact_str(meta, "v2_contract_path")
    if v2_contract_path != "contracts/v2_global_contract.toml":
        raise Invalid("v2_contract_path mismatch")
    v2_taxonomy_path = _require_exact_str(meta, "v2_taxonomy_path")
    if v2_taxonomy_path != "contracts/v2_sector_taxonomy.toml":
        raise Invalid("v2_taxonomy_path mismatch")
    baseline_commit = _require_exact_str(meta, "baseline_commit")
    if baseline_commit != EXPECTED_BASELINE_COMMIT:
        raise Invalid(f"baseline_commit must equal frozen {EXPECTED_BASELINE_COMMIT}")

    caps = _require_table(meta, "capabilities", ALLOWED_CAPABILITY_KEYS)
    _require_bool(caps, "personal_graded_signals_allowed", True)
    _require_bool(caps, "constituent_watchlist_observe_only_allowed", True)
    for cap in FORBIDDEN_V3_CAPABILITIES:
        _require_bool(caps, cap, False)

    storage = _require_table(data, "storage", EXPECTED_STORAGE_KEYS)
    if _require_exact_str(storage, "external_subdir") != "v3":
        raise Invalid("storage.external_subdir must be v3")
    max_db_bytes = _require_int(storage, "max_db_bytes", expected=EXPECTED_V3_DB_BYTES)
    max_page_count = _require_int(storage, "max_page_count", expected=EXPECTED_V3_PAGE_COUNT)
    if max_page_count * SQLITE_PAGE_SIZE != max_db_bytes:
        raise Invalid("max_page_count * 4096 must equal max_db_bytes")
    _require_bool(storage, "v2_read_only_import_only", True)
    if _require_str_tuple(storage, "record_kinds") != EXPECTED_RECORD_KINDS:
        raise Invalid("storage.record_kinds must match V3 isolation categories")
    if _require_str_tuple(storage, "batch_origin_kinds") != EXPECTED_BATCH_ORIGIN_KINDS:
        raise Invalid("storage.batch_origin_kinds must match dual-layer provenance modes")
    _require_bool(storage, "require_received_at_le_as_of_utc", True)
    _require_bool(storage, "exclude_backfill_from_forward_stats", True)

    sources = _require_table(data, "data_sources", EXPECTED_DATA_SOURCES_KEYS)
    if _require_exact_str(sources, "strategy") != "tushare_primary_with_akshare_and_v2_public_fallback":
        raise Invalid("unexpected data_sources.strategy")
    if _require_exact_str(sources, "primary_market_provider") != "tushare_pro":
        raise Invalid("primary_market_provider must be tushare_pro")
    if _require_exact_str(sources, "primary_env_var") != "TUSHARE_TOKEN":
        raise Invalid("primary_env_var must be TUSHARE_TOKEN")
    if _require_str_tuple(sources, "fallback_market_providers") != EXPECTED_FALLBACK_PROVIDERS:
        raise Invalid("invalid fallback_market_providers sequence")
    if _require_str_tuple(sources, "allowed_http_methods") != EXPECTED_HTTP_METHODS:
        raise Invalid("allowed_http_methods must be ['GET', 'POST']")
    cal_start = _require_iso_date(sources, "calendar_coverage_start")
    cal_end = _require_iso_date(sources, "calendar_coverage_end")
    if cal_start > date(2026, 1, 1) or cal_end < date(2027, 12, 31) or cal_start >= cal_end:
        raise Invalid("calendar coverage must fully cover 2026-01-01..2027-12-31")
    _require_int(sources, "per_domain_max_candidates", expected=2)
    tax_hist_start = _require_iso_date(sources, "taxonomy_history_effective_from")
    if tax_hist_start > date(2021, 1, 1):
        raise Invalid("taxonomy_history_effective_from must cover >= 2021-01-01 SW revision")

    watchlist = _require_table(data, "watchlist", EXPECTED_WATCHLIST_KEYS)
    if _require_exact_str(watchlist, "mode") != "observe_only":
        raise Invalid("watchlist.mode must remain observe_only")
    min_stocks = _require_int(watchlist, "min_stocks_per_sector", expected=1)
    max_stocks = _require_int(watchlist, "max_stocks_per_sector", expected=3)
    if min_stocks > max_stocks:
        raise Invalid("watchlist min_stocks_per_sector > max_stocks_per_sector")
    _require_bool(watchlist, "allow_llm_stock_invention", False)
    _require_bool(watchlist, "exclude_st_and_suspended", True)
    _require_bool(watchlist, "exclude_low_liquidity", True)
    if _require_exact_str(watchlist, "allowed_stock_code_block") != "block_5_top3_signals_watchlist":
        raise Invalid("allowed_stock_code_block must target block_5_top3_signals_watchlist")
    _require_bool(watchlist, "forbid_stock_price_targets_and_sizing", True)

    formulas_tbl = _require_table(data, "formulas", EXPECTED_FORMULAS_KEYS)
    base_ids, ext_ids, formula_defs = _validate_v3_formulas(formulas_tbl, v2_con)

    events = _require_table(data, "events_and_resolution", EXPECTED_EVENTS_KEYS)
    _require_bool(events, "tier_a_auto_confirm_requires_exact_4tuple", True)
    _require_bool(events, "require_non_empty_report_period_for_cross_period_merge", True)
    _require_bool(events, "tier_b_auto_confirm_forbidden", True)
    _require_bool(events, "require_actual_event_date_le_trade_date_for_confirm", True)
    if _require_str_tuple(events, "idempotency_key_fields") != ("event_id", "evidence_digest", "rule_version"):
        raise Invalid("invalid events_and_resolution.idempotency_key_fields")
    if _require_str_tuple(events, "strip_stock_codes_before_ingest_sources") != ("cninfo_disclosure",):
        raise Invalid("strip_stock_codes_before_ingest_sources must cover cninfo_disclosure")
    _require_int(events, "cluster_compress_threshold", expected=6)
    _require_bool(events, "require_uniform_utc_cutoff_reconstruction", True)

    evaluation = _require_table(data, "evaluation", EXPECTED_EVALUATION_KEYS)
    _require_int(evaluation, "universe_size", expected=len(v2_tax.sectors))
    if _require_exact_str(evaluation, "benchmark_symbol") != v2_tax.default_market_code:
        raise Invalid("evaluation.benchmark_symbol must equal V2 default benchmark 000001.SH")
    if _require_int_tuple(evaluation, "horizons") != EXPECTED_EVAL_HORIZONS:
        raise Invalid("evaluation.horizons must be [1, 3, 5]")
    _require_int(evaluation, "shadow_default_llm_posts", expected=0, minimum=0)
    _require_finite_float(evaluation, "truth_buy_excess_min", expected=EXPECTED_TRUTH_BUY_EXCESS_MIN)
    _require_finite_float(evaluation, "truth_sell_excess_max", expected=EXPECTED_TRUTH_SELL_EXCESS_MAX)
    if _require_str_tuple(evaluation, "false_negative_attribution_buckets") != EXPECTED_FN_BUCKETS:
        raise Invalid("invalid false_negative_attribution_buckets")
    _require_int(evaluation, "role2_min_bucket_samples_for_hit_rate", minimum=15)
    _require_bool(evaluation, "role2_formal_only", True)
    if _require_exact_str(evaluation, "role2_below_min_samples_token") != "insufficient_sample(n)":
        raise Invalid("role2_below_min_samples_token must be insufficient_sample(n)")
    _require_bool(evaluation, "require_settled_at_le_as_of_utc", True)

    outbound = _require_table(data, "outbound_policy_v3", EXPECTED_OUTBOUND_KEYS)
    _require_bool(outbound, "allow_empty_license_set", False)
    if _require_exact_str(outbound, "default_unknown_license") != "deny":
        raise Invalid("default_unknown_license must be deny")
    if _require_exact_str(outbound, "single_noncore_event_source_denial_mode") != "strip_source_only":
        raise Invalid("single_noncore_event_source_denial_mode must be strip_source_only")
    _require_int(
        outbound,
        "prompt_event_truncation_limit",
        minimum=1,
        maximum=EXPECTED_PROMPT_EVENT_LIMIT,
    )
    if _require_str_tuple(outbound, "extension_outbound_fields") != EXPECTED_EXTENSION_OUTBOUND_FIELDS:
        raise Invalid("invalid outbound_policy_v3.extension_outbound_fields")

    orch = _require_table(data, "orchestration_v3", EXPECTED_ORCHESTRATION_KEYS)
    if _require_str_tuple(orch, "llm_roles") != EXPECTED_V3_LLM_ROLES:
        raise Invalid("orchestration_v3.llm_roles must declare Role 0, Role 1, and Role 2")
    max_run_posts = _require_int(orch, "max_total_posts_per_run", expected=EXPECTED_MAX_POSTS_PER_RUN)
    max_day_calls = _require_int(
        orch,
        "default_max_calls_per_day",
        minimum=max_run_posts,
        maximum=EXPECTED_MAX_CALLS_PER_DAY,
    )
    if max_day_calls < max_run_posts:
        raise Invalid("default_max_calls_per_day must be >= max_total_posts_per_run")
    _require_bool(orch, "upfront_reserve_all_roles", True)
    if _require_str_tuple(orch, "role2_event_verdicts") != EXPECTED_ROLE2_EVENT_VERDICTS:
        raise Invalid("invalid role2_event_verdicts enumeration")

    layout = _require_table(data, "brief_layout_v3", EXPECTED_LAYOUT_KEYS)
    block_count = _require_int(layout, "block_count", expected=7)
    blocks = _require_str_tuple(layout, "blocks")
    if len(blocks) != block_count or blocks != EXPECTED_V3_LAYOUT_BLOCKS:
        raise Invalid("brief_layout_v3.blocks must declare the exact 7 V3 blocks")
    omittable = _require_str_tuple(layout, "omittable_blocks")
    if omittable != ("block_3_today_events",) or not set(omittable).issubset(set(blocks)):
        raise Invalid("omittable_blocks must only list block_3_today_events")
    _require_bool(layout, "require_english_attribution_guard", True)
    _require_bool(layout, "block_6_filter_before_top_n", True)
    _require_bool(layout, "ack_only_rendered_upcoming", True)

    corr = _require_table(data, "corrections_m3", EXPECTED_CORRECTIONS_KEYS)
    _require_bool(corr, "immutable_original_artifacts", True)
    _require_bool(corr, "separate_correction_run_dir", True)
    _require_bool(corr, "zero_source_addendum_required", True)
    _require_bool(corr, "skip_reminder_ack", True)
    _require_bool(corr, "separate_original_and_corrected_eval", True)
    _require_bool(corr, "unique_supersedes_leaf_chain", True)

    acceptance = _require_table(data, "acceptance", EXPECTED_ACCEPTANCE_KEYS)
    _require_bool(acceptance, "dual_track", True)
    _require_int(acceptance, "track1_min_consecutive_formal_dual_review_days", minimum=5)
    _require_bool(acceptance, "track1_exclude_degraded_observe_days", True)
    _require_int(acceptance, "track1_min_controlled_m3_drills", minimum=1)
    _require_int(acceptance, "track2_min_live_days", minimum=20)
    _require_int(acceptance, "track2_min_dedup_matured_t5_direction_samples", minimum=30)
    if _require_str_tuple(acceptance, "track2_dedup_key") != ("trade_date", "sector_code"):
        raise Invalid("track2_dedup_key must be ['trade_date', 'sector_code']")

    stop_loss = _require_table(data, "stop_loss", EXPECTED_STOP_LOSS_KEYS)
    _require_int(stop_loss, "max_candidate_sources_per_new_domain", expected=2)
    _require_bool(stop_loss, "local_daily_table_fallback_enabled", True)
    _require_bool(stop_loss, "forbid_current_constituent_backfill", True)
    _require_bool(stop_loss, "forbid_threshold_overfitting_for_quota", True)
    _require_bool(stop_loss, "forbid_multi_round_llm_debate", True)
    _require_bool(stop_loss, "forbid_pdf_fulltext_scraping", True)
    _require_bool(stop_loss, "require_shadow_ablation_before_formula_promotion", True)

    return V3ExtensionContract(
        schema_version=schema_version,
        contract_version=contract_version,
        blueprint_path=blueprint_path,
        v2_contract_path=v2_contract_path,
        v2_taxonomy_path=v2_taxonomy_path,
        baseline_commit=baseline_commit,
        capabilities=_freeze_value(caps),
        storage=_freeze_value(storage),
        data_sources=_freeze_value(sources),
        watchlist=_freeze_value(watchlist),
        base_v2_formula_ids=base_ids,
        extension_formula_ids=ext_ids,
        formula_definitions=formula_defs,
        events_and_resolution=_freeze_value(events),
        evaluation=_freeze_value(evaluation),
        outbound_policy_v3=_freeze_value(outbound),
        orchestration_v3=_freeze_value(orch),
        brief_layout_v3=_freeze_value(layout),
        corrections_m3=_freeze_value(corr),
        acceptance=_freeze_value(acceptance),
        stop_loss=_freeze_value(stop_loss),
    )


def v3_contract_fingerprint(
    *,
    v3_contract: V3ExtensionContract | None = None,
    v2_contract: V2Contract | None = None,
    v2_taxonomy: V2Taxonomy | None = None,
) -> str:
    """Compute a deterministic SHA-256 fingerprint across full frozen V2 and V3 Stage 0 contracts."""
    tax = v2_taxonomy if v2_taxonomy is not None else load_v2_taxonomy()
    v2_con = v2_contract if v2_contract is not None else load_v2_contract()
    v3_con = (
        v3_contract
        if v3_contract is not None
        else load_v3_extension_contract(v2_contract=v2_con, v2_taxonomy=tax)
    )
    payload = {
        "v2_taxonomy": {
            "schema_version": tax.schema_version,
            "taxonomy_version": tax.taxonomy_version,
            "effective_from": tax.effective_from,
            "cross_version_backfill_forbidden": tax.cross_version_backfill_forbidden,
            "unmapped_sector_action": tax.unmapped_sector_action,
            "canonical_amount_unit": tax.canonical_amount_unit,
            "canonical_volume_unit": tax.canonical_volume_unit,
            "forbid_volume_as_amount_fallback": tax.forbid_volume_as_amount_fallback,
            "required_benchmarks": list(tax.required_benchmarks),
            "default_market_code": tax.default_market_code,
            "style_spread_pair": list(tax.style_spread_pair),
            "excluded_foreign_benchmarks": list(tax.excluded_foreign_benchmarks),
            "sectors": [
                {"sector_code": s.sector_code, "name_zh": s.name_zh, "aliases": list(s.aliases)}
                for s in tax.sectors
            ],
            "lookup_map": dict(sorted(tax.lookup_map.items())),
        },
        "v2_contract": {
            "schema_version": v2_con.schema_version,
            "contract_version": v2_con.contract_version,
            "blueprint_path": v2_con.blueprint_path,
            "baseline_commit": v2_con.baseline_commit,
            "sector_taxonomy_path": v2_con.sector_taxonomy_path,
            "capabilities": _thaw_value(v2_con.capabilities),
            "signals": _thaw_value(v2_con.signals),
            "formulas_meta": _thaw_value(v2_con.formulas_meta),
            "thresholds": _thaw_value(v2_con.thresholds),
            "formula_definitions": [
                {
                    "id": f.id,
                    "code": f.code,
                    "name_zh": f.name_zh,
                    "tier": f.tier,
                    "min_trading_days": f.min_trading_days,
                    "exclude_current_day": f.exclude_current_day,
                    "required_fields": list(f.required_fields),
                    "missing_reason_code": f.missing_reason_code,
                    "optional": f.optional,
                }
                for f in v2_con.formula_definitions
            ],
            "events_and_archive": _thaw_value(v2_con.events_and_archive),
            "outbound_policy": _thaw_value(v2_con.outbound_policy),
            "orchestration": _thaw_value(v2_con.orchestration),
            "brief_layout": _thaw_value(v2_con.brief_layout),
            "stop_loss": _thaw_value(v2_con.stop_loss),
        },
        "v3_extension": {
            "schema_version": v3_con.schema_version,
            "contract_version": v3_con.contract_version,
            "blueprint_path": v3_con.blueprint_path,
            "v2_contract_path": v3_con.v2_contract_path,
            "v2_taxonomy_path": v3_con.v2_taxonomy_path,
            "baseline_commit": v3_con.baseline_commit,
            "capabilities": _thaw_value(v3_con.capabilities),
            "storage": _thaw_value(v3_con.storage),
            "data_sources": _thaw_value(v3_con.data_sources),
            "watchlist": _thaw_value(v3_con.watchlist),
            "base_v2_formula_ids": list(v3_con.base_v2_formula_ids),
            "extension_formula_ids": list(v3_con.extension_formula_ids),
            "formulas": [
                {
                    "id": f.id,
                    "code": f.code,
                    "name_zh": f.name_zh,
                    "tier": f.tier,
                    "min_trading_days": f.min_trading_days,
                    "required_fields": list(f.required_fields),
                    "missing_reason_code": f.missing_reason_code,
                    "optional": f.optional,
                    "shadow_only_until_validated": f.shadow_only_until_validated,
                    "cannot_double_count_with_f13": f.cannot_double_count_with_f13,
                }
                for f in v3_con.formula_definitions
            ],
            "events_and_resolution": _thaw_value(v3_con.events_and_resolution),
            "evaluation": _thaw_value(v3_con.evaluation),
            "outbound_policy_v3": _thaw_value(v3_con.outbound_policy_v3),
            "orchestration_v3": _thaw_value(v3_con.orchestration_v3),
            "brief_layout_v3": _thaw_value(v3_con.brief_layout_v3),
            "corrections_m3": _thaw_value(v3_con.corrections_m3),
            "acceptance": _thaw_value(v3_con.acceptance),
            "stop_loss": _thaw_value(v3_con.stop_loss),
        },
    }
    return digest(payload)


def validate_v3_contracts(
    *,
    v3_contract_path: str | Path | None = None,
    v2_taxonomy_path: str | Path | None = None,
    v2_contract_path: str | Path | None = None,
) -> dict[str, object]:
    """Validate V3 extension contract jointly with V2 contracts and return deterministic metadata."""
    tax = load_v2_taxonomy(v2_taxonomy_path)
    v2_con = load_v2_contract(v2_contract_path)
    v3_con = load_v3_extension_contract(
        v3_contract_path,
        v2_contract=v2_con,
        v2_taxonomy=tax,
    )
    fp = v3_contract_fingerprint(v3_contract=v3_con, v2_contract=v2_con, v2_taxonomy=tax)
    return {
        "schema_version": v3_con.schema_version,
        "contract_version": v3_con.contract_version,
        "v2_contract_version": v2_con.contract_version,
        "taxonomy_version": tax.taxonomy_version,
        "sector_count": len(tax.sectors),
        "v2_formula_count": len(v2_con.formula_definitions),
        "v3_extension_formula_count": len(v3_con.formula_definitions),
        "total_formula_count": len(v2_con.formula_definitions) + len(v3_con.formula_definitions),
        "max_db_bytes": v3_con.storage["max_db_bytes"],
        "brief_block_count": v3_con.brief_layout_v3["block_count"],
        "watchlist_observe_only": v3_con.capabilities["constituent_watchlist_observe_only_allowed"],
        "fingerprint": fp,
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Validate Market Intelligence V3 Stage 0 contracts.")
    sub = parser.add_subparsers(dest="command", required=True)
    val = sub.add_parser("validate", help="Validate V3 extension contract against V2 frozen invariants.")
    val.add_argument("--contract", default=None, help="Optional path to custom v3_extension.toml.")
    val.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON output.")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.command == "validate":
        try:
            summary = validate_v3_contracts(v3_contract_path=args.contract)
        except Invalid as exc:
            if args.as_json:
                print(json.dumps({"status": "ERROR", "error": str(exc)}, ensure_ascii=False, sort_keys=True))
            else:
                print(f"V3 契约校验失败：{exc}")
            return 1
        if args.as_json:
            print(json.dumps({"status": "OK", **summary}, ensure_ascii=False, sort_keys=True))
        else:
            print(
                f"V3 契约校验通过｜版本：{summary['contract_version']}｜公式总数：{summary['total_formula_count']}｜"
                f"指纹：{summary['fingerprint']}"
            )
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
