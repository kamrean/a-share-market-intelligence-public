"""Strict Stage 0 contract loader and cross-validator for Market Intelligence V4."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
import json
import math
from pathlib import Path
import sys
import tomllib
from types import MappingProxyType
from typing import Any, Mapping, Sequence

from .models import Invalid, digest
from .v2_contracts import V2Contract, V2Taxonomy, load_v2_contract, load_v2_taxonomy
from .v3_contracts import (
    V3ExtensionContract,
    load_v3_extension_contract,
    v3_contract_fingerprint,
)

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_V4_CONTRACT_PATH = ROOT / "contracts" / "v4_contract.toml"

EXPECTED_BASELINE_COMMIT = "9036f76"
EXPECTED_BASELINE_COMMIT_FULL = "9036f76e7a2a8fc82a1843429356beb956e723fb"

EXPECTED_TOP_LEVEL_SECTIONS = frozenset(
    {
        "meta",
        "architecture_layers",
        "snapshot_delta_claim",
        "reading_and_guard",
        "market_state_and_anomalies",
        "events_6d",
        "personal_watchlist_v4",
        "storage_and_orchestration",
        "judgments_and_evaluation",
        "benchmark_blind_test",
        "governance_v4",
    }
)

EXPECTED_META_KEYS = frozenset(
    {
        "schema_version",
        "contract_version",
        "blueprint_path",
        "v2_contract_path",
        "v2_taxonomy_path",
        "v3_contract_path",
        "baseline_commit",
        "baseline_commit_full",
        "v3_freeze_status",
        "v3_live_5day_window_status",
        "capabilities",
    }
)

EXPECTED_CAPABILITY_KEYS = frozenset(
    {
        "personal_local_research_only",
        "public_or_paid_advisory_allowed",
        "two_layer_architecture_enforced",
        "personal_directional_extension_default_enabled",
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
        "pdf_fulltext_scraping_allowed",
        "captcha_or_login_bypass_allowed",
        "heavy_state_machine_allowed",
        "multi_round_llm_debate_allowed",
        "vector_or_graph_db_at_start_allowed",
        "computer_use_in_daily_autopilot_allowed",
        "intraday_or_premarket_in_v4_allowed",
    }
)

REQUIRED_TRUE_CAPABILITIES = (
    "personal_local_research_only",
    "two_layer_architecture_enforced",
    "personal_graded_signals_allowed",
    "constituent_watchlist_observe_only_allowed",
)

FORBIDDEN_V4_CAPABILITIES = (
    "public_or_paid_advisory_allowed",
    "personal_directional_extension_default_enabled",
    "constituent_individual_signals_allowed",
    "broker_allowed",
    "order_execution_allowed",
    "portfolio_control_allowed",
    "vps_deployment_allowed",
    "telegram_delivery_allowed",
    "kospi_sp500_allowed",
    "sec_edgar_allowed",
    "pdf_fulltext_scraping_allowed",
    "captcha_or_login_bypass_allowed",
    "heavy_state_machine_allowed",
    "multi_round_llm_debate_allowed",
    "vector_or_graph_db_at_start_allowed",
    "computer_use_in_daily_autopilot_allowed",
    "intraday_or_premarket_in_v4_allowed",
)

EXPECTED_ARCHITECTURE_LAYER_KEYS = frozenset(
    {
        "core_layer_id",
        "extension_layer_id",
        "core_zero_dependency_on_extension",
        "extension_readonly_consumption_only",
        "extension_default_enabled",
        "forbid_extension_reverse_pollution",
        "forbid_holdings_hiding_counterevidence",
        "benchmark_evaluates_core_only",
        "directional_levels",
        "default_failsafe_level",
        "downgrade_strictly_toward_l3",
        "require_dual_evidence_for_directional",
    }
)

EXPECTED_SNAPSHOT_DELTA_CLAIM_KEYS = frozenset(
    {
        "utc_storage_and_comparison",
        "display_timezone",
        "require_published_and_received_le_as_of_utc",
        "batch_origin_kinds",
        "record_kinds",
        "delta_types",
        "claim_fields",
        "claim_kinds",
        "claim_time_windows",
        "forbid_l1_l5_in_claim_grade",
        "forbid_post_close_explaining_intraday",
    }
)

EXPECTED_READING_GUARD_KEYS = frozenset(
    {
        "absolute_zero_source_replaced_by_layered_verification",
        "require_single_snapshot_three_layer_render",
        "forbid_separate_llm_generations_per_layer",
        "layers",
        "quick_summary_max_seconds",
        "quick_summary_min_chars",
        "quick_summary_max_chars",
        "quick_summary_forbid_urls_and_ids",
        "standard_brief_max_minutes",
        "standard_brief_min_chars",
        "standard_brief_max_chars",
        "forbid_raw_index_and_ranking_tables",
        "modules",
        "always_present_module",
        "hide_unchanged_modules",
        "guard_defenses",
        "permission_purposes",
        "default_unknown_license",
        "allow_empty_license_set",
        "controlled_entity_slot_enabled",
        "stock_code_only_in_controlled_slot",
        "expectation_benchmark_types",
        "forbid_pre_event_price_runup_as_consensus",
        "company_evidence_grades",
        "forbid_missing_data_coerced_to_d",
        "industry_card_fields",
    }
)

EXPECTED_MARKET_STATE_KEYS = frozenset(
    {
        "universe_size",
        "default_benchmark",
        "rotation_windows",
        "turnover_share_is_activity_proxy_only",
        "theme_states",
        "hysteresis_cold_start_group",
        "hysteresis_midband_holds_prior_group",
        "strong_enter_r5_pct",
        "strong_exit_r5_pct",
        "strong_weakening_delta_r5_pct",
        "state_confirm_consecutive_sessions",
        "missing_data_breaks_confirm_streak",
        "unconfirmed_before_first_confirm",
        "immediate_downgrade_r1_pct",
        "immediate_downgrade_z",
        "immediate_downgrade_requires_two_session_reconfirm",
        "wave0_anomalies",
        "anomaly_turnover_baseline_sessions",
        "anomaly_turnover_surge_ratio",
        "anomaly_turnover_surge_max_r5_pct",
        "anomaly_shrinking_turnover_sessions",
        "anomaly_shrinking_turnover_min_r5_pct",
        "anomaly_breadth_drop_min_sectors",
        "anomaly_breadth_requires_full_universe",
        "anomaly_stop_on_invalid_denominator",
    }
)

EXPECTED_EVENTS_6D_KEYS = frozenset(
    {
        "dimensions",
        "credibility_min_for_radar",
        "forbid_low_credibility_auto_upgrade",
        "forbid_zero_a_share_relevance_in_radar",
        "forbid_surprise_score_without_benchmark",
        "score_scale_min",
        "score_scale_max",
        "time_buckets_ordered",
        "long_term_calendar_cutoff_days",
        "disable_t_plus_1_when_next_trading_day_exceeds_7d",
        "forbid_fabricating_uncertain_event_date",
        "forbid_cross_bucket_compensation",
        "weight_a_share_relevance",
        "weight_new_information",
        "weight_user_focus_relevance",
        "weight_impact_breadth",
        "max_bucket_score",
        "tie_breaker_order",
        "max_radar_items",
        "dedup_tuple_fields",
        "require_non_empty_report_period_for_cross_period_merge",
    }
)

EXPECTED_WATCHLIST_V4_KEYS = frozenset(
    {
        "initial_themes",
        "max_long_term_tracked_events",
        "max_daily_displayed_changes",
        "feedback_actions",
        "forbid_feedback_mutating_past_judgments",
        "theme_sector_candidates",
    }
)

EXPECTED_THEME_SECTOR_CANDIDATES: dict[str, tuple[str, ...]] = {
    "semiconductor": ("SW_ELECTRONICS",),
    "robotics": ("SW_MACHINERY", "SW_COMPUTER", "SW_AUTO"),
    "power_energy": ("SW_UTILITIES", "SW_POWER_EQUIP", "SW_COAL", "SW_PETROCHEM"),
}

EXPECTED_STORAGE_ORCH_KEYS = frozenset(
    {
        "external_subdir",
        "preserve_v1_v2_v3_readonly",
        "equity_shard_period",
        "equity_shard_target_mib",
        "forbid_auto_delete_history_on_capacity_full",
        "primary_llm_provider",
        "dynamic_llm_calls_allowed",
        "max_posts_per_run",
        "failed_request_counts_toward_posts",
        "forbid_splitting_runs_to_bypass_budget",
        "shadow_default_llm_posts",
        "forced_dual_review_r1_abs_pct",
        "forced_dual_review_z_abs",
        "forced_dual_review_z_lookback_sessions",
        "forced_dual_review_z_excludes_current_day",
        "forced_dual_review_skip_z_on_zero_std_or_short_history",
        "forced_dual_review_triggers",
        "reviewer_independent_of_analyst_reasoning",
        "reviewer_verdicts",
        "reviewer_cannot_upgrade",
        "degrade_high_risk_on_review_failure_or_budget_exhausted",
    }
)

EXPECTED_JUDGMENTS_EVAL_KEYS = frozenset(
    {
        "max_daily_core_judgments",
        "judgment_types",
        "settlement_states",
        "forbid_indefinite_extension",
        "forbid_cherry_picking_on_evidence_conflict",
        "separate_event_logic_price_verification",
        "correction_uses_m3_supersedes_chain",
        "virtual_tracking_horizons",
        "company_temp_watch_sessions",
        "event_type_promotion_min_samples",
        "event_type_promotion_min_companies",
        "require_out_of_sample_validation",
        "promotion_attention_only",
        "min_bucket_samples_for_stats",
        "below_min_samples_token",
        "quality_metric_count",
    }
)

EXPECTED_BENCHMARK_KEYS = frozenset(
    {
        "baseline_competitor",
        "require_strongest_competitor_config",
        "require_blind_random_ab_order",
        "forbid_post_hoc_weight_or_date_edits",
        "freeze_formal_version_during_window",
        "new_capabilities_shadow_only_during_window",
        "score_scale_min",
        "score_scale_max",
        "na_dimension_policy",
        "forbid_asymmetric_na_scoring",
        "tie_counts_as_win",
        "separate_subjective_and_objective_records",
        "missing_submission_utility_score",
        "forbid_pass_with_invalid_pairs",
        "use_cumulative_numerator_denominator",
        "forbid_empty_denominator_pass",
        "forbid_zero_baseline_score_pass",
        "unqualified_or_empty_denominator_status",
        "stage1_screening_days",
        "stage1_min_win_days",
        "stage1_min_unique_delta_days",
        "stage1_max_major_fact_errors",
        "stage1_hard_stop_max_win_days",
        "stage2_acceptance_days",
        "stage2_required_qualified_pairs",
        "stage2_min_relative_lift",
        "stage2_max_summary_seconds",
        "stage2_max_brief_minutes",
        "stage2_max_repeat_rate",
        "stage2_min_event_recall",
        "stage2_min_fact_traceability",
        "stage2_min_invalidation_coverage",
        "stage2_max_major_fact_errors",
        "score_anchors",
        "weights",
    }
)

EXPECTED_BENCHMARK_SCORE_ANCHORS: dict[str, str] = {
    "0": "missing_or_severely_misleading",
    "1": "weak_noisy_or_unsupported",
    "2": "partial_below_basic",
    "3": "meets_basic_requirement",
    "4": "useful_clear_and_mostly_verified",
    "5": "significantly_useful_and_well_evidenced",
}

EXPECTED_BENCHMARK_WEIGHT_KEYS = frozenset(
    {
        "info_delta_unique",
        "fact_accuracy_coverage",
        "expectation_chain",
        "falsification_continuity",
        "verifiable_scenarios",
        "efficiency_relevance",
    }
)

EXPECTED_GOVERNANCE_V4_KEYS = frozenset(
    {
        "codex_model",
        "codex_reasoning_effort",
        "codex_service_tier",
        "codex_sandbox",
        "codex_ephemeral",
        "forbid_fast_tier",
        "mandatory_negative_test_categories",
        "acceptance_tracks",
        "weekend_report_forbid_concatenating_dailies",
    }
)


def _canonical_decimal_str(dec: Decimal) -> str:
    """Lossless canonical decimal string independent of global Decimal context precision."""
    if not dec.is_finite():
        raise Invalid("v4_decimal_must_be_finite")
    sign, digits, exp = dec.as_tuple()
    assert isinstance(exp, int)
    if len(digits) > 1000 or abs(exp) > 1000:
        raise Invalid("v4_decimal_out_of_bounds")
    if not digits or all(d == 0 for d in digits):
        return "0"
    digits_str = "".join(str(d) for d in digits)
    if exp >= 0:
        out = digits_str + ("0" * exp)
    else:
        pos = len(digits_str) + exp
        if pos > 0:
            int_part = digits_str[:pos].lstrip("0") or "0"
            frac_part = digits_str[pos:].rstrip("0")
        else:
            int_part = "0"
            frac_part = ("0" * (-pos) + digits_str).rstrip("0")
        out = f"{int_part}.{frac_part}" if frac_part else int_part
    return f"-{out}" if sign and out != "0" else out


def _freeze_value(value: Any) -> Any:
    if isinstance(value, dict):
        return MappingProxyType({k: _freeze_value(v) for k, v in value.items()})
    if isinstance(value, list):
        return tuple(_freeze_value(v) for v in value)
    return value


def _thaw_value(value: Any) -> Any:
    if isinstance(value, MappingProxyType):
        return {k: _thaw_value(v) for k, v in value.items()}
    if isinstance(value, dict):
        return {k: _thaw_value(v) for k, v in value.items()}
    if isinstance(value, (tuple, list)):
        return [_thaw_value(v) for v in value]
    if isinstance(value, Decimal):
        return {"__decimal__": _canonical_decimal_str(value)}
    if isinstance(value, float):
        if not math.isfinite(value):
            raise Invalid("v4_float_must_be_finite")
        return {"__decimal__": _canonical_decimal_str(Decimal(str(value)))}
    return value


def _require_mapping(obj: Any, label: str, expected_keys: frozenset[str]) -> dict[str, Any]:
    if not isinstance(obj, dict):
        raise Invalid(f"v4_{label}_must_be_table")
    actual = frozenset(obj.keys())
    missing = sorted(expected_keys - actual)
    extra = sorted(actual - expected_keys)
    if missing:
        raise Invalid(f"v4_{label}_missing_keys:{','.join(missing)}")
    if extra:
        raise Invalid(f"v4_{label}_unexpected_keys:{','.join(extra)}")
    return obj


def _require_bool(val: Any, label: str, expected: bool | None = None) -> bool:
    if type(val) is not bool:
        raise Invalid(f"v4_{label}_must_be_bool")
    if expected is not None and val is not expected:
        raise Invalid(f"v4_{label}_must_be_{str(expected).lower()}")
    return val


def _require_int(val: Any, label: str, *, exact: int | None = None, min_val: int | None = None) -> int:
    if type(val) is not int:
        raise Invalid(f"v4_{label}_must_be_int")
    if exact is not None and val != exact:
        raise Invalid(f"v4_{label}_must_equal_{exact}")
    if min_val is not None and val < min_val:
        raise Invalid(f"v4_{label}_below_min_{min_val}")
    return val


def _require_number(val: Any, label: str, *, exact: Decimal | str | None = None) -> Decimal:
    if type(val) is bool or not isinstance(val, (int, Decimal)):
        raise Invalid(f"v4_{label}_must_be_number")
    try:
        dec = val if isinstance(val, Decimal) else Decimal(val)
    except (InvalidOperation, OverflowError, ValueError) as exc:
        raise Invalid(f"v4_{label}_invalid_decimal:{exc}") from exc
    if not dec.is_finite():
        raise Invalid(f"v4_{label}_must_be_finite")
    if exact is not None:
        exp_dec = exact if isinstance(exact, Decimal) else Decimal(exact)
        if dec != exp_dec:
            raise Invalid(f"v4_{label}_must_equal_{_canonical_decimal_str(exp_dec)}")
    return dec


def _require_str(val: Any, label: str, *, exact: str | None = None) -> str:
    if type(val) is not str or not val or val != val.strip():
        raise Invalid(f"v4_{label}_invalid_str")
    if exact is not None and val != exact:
        raise Invalid(f"v4_{label}_must_equal_{exact}")
    return val


def _require_str_tuple(val: Any, label: str, *, exact: tuple[str, ...] | None = None) -> tuple[str, ...]:
    if not isinstance(val, list) or not val:
        raise Invalid(f"v4_{label}_must_be_nonempty_list")
    items: list[str] = []
    for item in val:
        if type(item) is not str or not item or item != item.strip():
            raise Invalid(f"v4_{label}_item_invalid")
        items.append(item)
    if len(set(items)) != len(items):
        raise Invalid(f"v4_{label}_duplicate_items")
    tup = tuple(items)
    if exact is not None and tup != exact:
        raise Invalid(f"v4_{label}_mismatch")
    return tup


def _require_int_tuple(val: Any, label: str, *, exact: tuple[int, ...] | None = None) -> tuple[int, ...]:
    if not isinstance(val, list) or not val:
        raise Invalid(f"v4_{label}_must_be_nonempty_int_list")
    items: list[int] = []
    for item in val:
        if type(item) is not int:
            raise Invalid(f"v4_{label}_int_item_invalid")
        items.append(item)
    if len(set(items)) != len(items):
        raise Invalid(f"v4_{label}_duplicate_int_items")
    tup = tuple(items)
    if exact is not None and tup != exact:
        raise Invalid(f"v4_{label}_int_mismatch")
    return tup


def _load_toml(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise Invalid(f"v4_contract_not_found:{path}")
    try:
        raw_bytes = path.read_bytes()
        raw_text = raw_bytes.decode("utf-8")
        parsed = tomllib.loads(raw_text, parse_float=Decimal)
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError, InvalidOperation, OverflowError, ValueError) as exc:
        raise Invalid(f"v4_contract_malformed:{exc}") from exc
    if not isinstance(parsed, dict):
        raise Invalid("v4_contract_root_must_be_table")
    return parsed


@dataclass(frozen=True, slots=True)
class V4Contract:
    schema_version: int
    contract_version: str
    blueprint_path: str
    v2_contract_path: str
    v2_taxonomy_path: str
    v3_contract_path: str
    baseline_commit: str
    baseline_commit_full: str
    v3_freeze_status: str
    v3_live_5day_window_status: str
    capabilities: Mapping[str, bool]
    architecture_layers: Mapping[str, Any]
    snapshot_delta_claim: Mapping[str, Any]
    reading_and_guard: Mapping[str, Any]
    market_state_and_anomalies: Mapping[str, Any]
    events_6d: Mapping[str, Any]
    personal_watchlist_v4: Mapping[str, Any]
    storage_and_orchestration: Mapping[str, Any]
    judgments_and_evaluation: Mapping[str, Any]
    benchmark_blind_test: Mapping[str, Any]
    governance_v4: Mapping[str, Any]


def load_v4_contract(
    path: str | Path | None = None,
    *,
    v2_contract: V2Contract | None = None,
    v2_taxonomy: V2Taxonomy | None = None,
    v3_contract: V3ExtensionContract | None = None,
) -> V4Contract:
    """Load and strictly validate V4 Stage 0 contract against BLUEPRINT_V4.md and V2/V3 baselines."""
    target = Path(path) if path is not None else DEFAULT_V4_CONTRACT_PATH
    doc = _load_toml(target)
    _require_mapping(doc, "root", EXPECTED_TOP_LEVEL_SECTIONS)

    v2_tax = v2_taxonomy if v2_taxonomy is not None else load_v2_taxonomy()
    v2_con = v2_contract if v2_contract is not None else load_v2_contract()
    v3_con = (
        v3_contract
        if v3_contract is not None
        else load_v3_extension_contract(v2_contract=v2_con, v2_taxonomy=v2_tax)
    )
    valid_sector_codes = frozenset(s.sector_code for s in v2_tax.sectors)

    # 1. [meta] & [meta.capabilities]
    meta = _require_mapping(doc["meta"], "meta", EXPECTED_META_KEYS)
    schema_version = _require_int(meta["schema_version"], "meta.schema_version", exact=1)
    contract_version = _require_str(meta["contract_version"], "meta.contract_version", exact="v4.0")
    blueprint_path = _require_str(meta["blueprint_path"], "meta.blueprint_path", exact="BLUEPRINT_V4.md")
    v2_contract_path = _require_str(
        meta["v2_contract_path"], "meta.v2_contract_path", exact="contracts/v2_global_contract.toml"
    )
    v2_taxonomy_path = _require_str(
        meta["v2_taxonomy_path"], "meta.v2_taxonomy_path", exact="contracts/v2_sector_taxonomy.toml"
    )
    v3_contract_path = _require_str(
        meta["v3_contract_path"], "meta.v3_contract_path", exact="contracts/v3_extension.toml"
    )
    baseline_commit = _require_str(meta["baseline_commit"], "meta.baseline_commit", exact=EXPECTED_BASELINE_COMMIT)
    baseline_commit_full = _require_str(
        meta["baseline_commit_full"], "meta.baseline_commit_full", exact=EXPECTED_BASELINE_COMMIT_FULL
    )
    if not baseline_commit_full.startswith(baseline_commit):
        raise Invalid("v4_baseline_commit_prefix_mismatch")
    v3_freeze_status = _require_str(meta["v3_freeze_status"], "meta.v3_freeze_status", exact="FROZEN_AT_V3_1")
    v3_live_status = _require_str(
        meta["v3_live_5day_window_status"], "meta.v3_live_5day_window_status", exact="SKIPPED_BY_USER"
    )

    caps_raw = _require_mapping(meta["capabilities"], "meta.capabilities", EXPECTED_CAPABILITY_KEYS)
    caps_clean: dict[str, bool] = {}
    for k in EXPECTED_CAPABILITY_KEYS:
        caps_clean[k] = _require_bool(caps_raw[k], f"capabilities.{k}")
    for k in REQUIRED_TRUE_CAPABILITIES:
        if caps_clean[k] is not True:
            raise Invalid(f"v4_required_capability_disabled:{k}")
    for k in FORBIDDEN_V4_CAPABILITIES:
        if caps_clean[k] is not False:
            raise Invalid(f"v4_forbidden_capability_enabled:{k}")

    # 2. [architecture_layers]
    arch = _require_mapping(doc["architecture_layers"], "architecture_layers", EXPECTED_ARCHITECTURE_LAYER_KEYS)
    _require_str(arch["core_layer_id"], "architecture_layers.core_layer_id", exact="intelligence_core")
    _require_str(
        arch["extension_layer_id"], "architecture_layers.extension_layer_id", exact="personal_directional_extension"
    )
    _require_bool(arch["core_zero_dependency_on_extension"], "architecture_layers.core_zero_dependency_on_extension", True)
    _require_bool(arch["extension_readonly_consumption_only"], "architecture_layers.extension_readonly_consumption_only", True)
    _require_bool(arch["extension_default_enabled"], "architecture_layers.extension_default_enabled", False)
    _require_bool(arch["forbid_extension_reverse_pollution"], "architecture_layers.forbid_extension_reverse_pollution", True)
    _require_bool(arch["forbid_holdings_hiding_counterevidence"], "architecture_layers.forbid_holdings_hiding_counterevidence", True)
    _require_bool(arch["benchmark_evaluates_core_only"], "architecture_layers.benchmark_evaluates_core_only", True)
    _require_str_tuple(
        arch["directional_levels"], "architecture_layers.directional_levels", exact=("L1", "L2", "L3", "L4", "L5")
    )
    _require_str(arch["default_failsafe_level"], "architecture_layers.default_failsafe_level", exact="L3")
    _require_bool(arch["downgrade_strictly_toward_l3"], "architecture_layers.downgrade_strictly_toward_l3", True)
    _require_bool(arch["require_dual_evidence_for_directional"], "architecture_layers.require_dual_evidence_for_directional", True)

    # 3. [snapshot_delta_claim]
    sdc = _require_mapping(doc["snapshot_delta_claim"], "snapshot_delta_claim", EXPECTED_SNAPSHOT_DELTA_CLAIM_KEYS)
    _require_bool(sdc["utc_storage_and_comparison"], "snapshot_delta_claim.utc_storage_and_comparison", True)
    _require_str(sdc["display_timezone"], "snapshot_delta_claim.display_timezone", exact="Asia/Shanghai")
    _require_bool(
        sdc["require_published_and_received_le_as_of_utc"],
        "snapshot_delta_claim.require_published_and_received_le_as_of_utc",
        True,
    )
    _require_str_tuple(
        sdc["batch_origin_kinds"],
        "snapshot_delta_claim.batch_origin_kinds",
        exact=("live_capture", "historical_backfill", "revision"),
    )
    _require_str_tuple(
        sdc["record_kinds"],
        "snapshot_delta_claim.record_kinds",
        exact=("formal", "shadow", "replay", "drill"),
    )
    _require_str_tuple(
        sdc["delta_types"],
        "snapshot_delta_claim.delta_types",
        exact=("added", "strengthened", "weakened", "reversed", "realized", "delayed", "cancelled", "revised"),
    )
    _require_str_tuple(
        sdc["claim_fields"],
        "snapshot_delta_claim.claim_fields",
        exact=("kind", "subject_id", "time_window", "statement", "evidence_refs", "grade", "invalidation"),
    )
    _require_str_tuple(
        sdc["claim_kinds"], "snapshot_delta_claim.claim_kinds", exact=("fact", "attribution", "scenario", "review")
    )
    _require_str_tuple(
        sdc["claim_time_windows"], "snapshot_delta_claim.claim_time_windows", exact=("pre_close", "post_close", "future")
    )
    _require_bool(sdc["forbid_l1_l5_in_claim_grade"], "snapshot_delta_claim.forbid_l1_l5_in_claim_grade", True)
    _require_bool(
        sdc["forbid_post_close_explaining_intraday"], "snapshot_delta_claim.forbid_post_close_explaining_intraday", True
    )

    # 4. [reading_and_guard]
    rg = _require_mapping(doc["reading_and_guard"], "reading_and_guard", EXPECTED_READING_GUARD_KEYS)
    _require_bool(
        rg["absolute_zero_source_replaced_by_layered_verification"],
        "reading_and_guard.absolute_zero_source_replaced_by_layered_verification",
        True,
    )
    _require_bool(
        rg["require_single_snapshot_three_layer_render"],
        "reading_and_guard.require_single_snapshot_three_layer_render",
        True,
    )
    _require_bool(
        rg["forbid_separate_llm_generations_per_layer"],
        "reading_and_guard.forbid_separate_llm_generations_per_layer",
        True,
    )
    _require_str_tuple(
        rg["layers"], "reading_and_guard.layers", exact=("quick_summary", "standard_brief", "verification_appendix")
    )
    _require_int(rg["quick_summary_max_seconds"], "reading_and_guard.quick_summary_max_seconds", exact=60)
    _require_int(rg["quick_summary_min_chars"], "reading_and_guard.quick_summary_min_chars", exact=200)
    _require_int(rg["quick_summary_max_chars"], "reading_and_guard.quick_summary_max_chars", exact=300)
    _require_bool(rg["quick_summary_forbid_urls_and_ids"], "reading_and_guard.quick_summary_forbid_urls_and_ids", True)
    _require_int(rg["standard_brief_max_minutes"], "reading_and_guard.standard_brief_max_minutes", exact=5)
    _require_int(rg["standard_brief_min_chars"], "reading_and_guard.standard_brief_min_chars", exact=1200)
    _require_int(rg["standard_brief_max_chars"], "reading_and_guard.standard_brief_max_chars", exact=2000)
    _require_bool(rg["forbid_raw_index_and_ranking_tables"], "reading_and_guard.forbid_raw_index_and_ranking_tables", True)
    _require_str_tuple(
        rg["modules"],
        "reading_and_guard.modules",
        exact=(
            "core_conclusion_market_state",
            "themes_rotation_anomalies",
            "catalysts_chain_company_verify",
            "macro_changes_risk_radar",
            "tomorrow_scenarios_7d_radar",
            "historical_judgment_verification",
            "my_watchlist_changes",
        ),
    )
    _require_str(
        rg["always_present_module"], "reading_and_guard.always_present_module", exact="core_conclusion_market_state"
    )
    _require_bool(rg["hide_unchanged_modules"], "reading_and_guard.hide_unchanged_modules", True)
    _require_str_tuple(
        rg["guard_defenses"],
        "reading_and_guard.guard_defenses",
        exact=(
            "no_fabricated_citation",
            "no_citation_mismatch",
            "no_time_travel",
            "no_4d_permission_confusion",
            "no_sensitive_leak_or_entity_misblock",
        ),
    )
    _require_str_tuple(
        rg["permission_purposes"],
        "reading_and_guard.permission_purposes",
        exact=("local_storage", "personal_display", "model_outbound", "external_redistribution"),
    )
    _require_str(rg["default_unknown_license"], "reading_and_guard.default_unknown_license", exact="deny")
    _require_bool(rg["allow_empty_license_set"], "reading_and_guard.allow_empty_license_set", False)
    _require_bool(rg["controlled_entity_slot_enabled"], "reading_and_guard.controlled_entity_slot_enabled", True)
    _require_bool(rg["stock_code_only_in_controlled_slot"], "reading_and_guard.stock_code_only_in_controlled_slot", True)
    _require_str_tuple(
        rg["expectation_benchmark_types"],
        "reading_and_guard.expectation_benchmark_types",
        exact=(
            "verified_consensus",
            "official_or_company_guidance",
            "historical_baseline",
            "frozen_research_hypothesis",
        ),
    )
    _require_bool(
        rg["forbid_pre_event_price_runup_as_consensus"],
        "reading_and_guard.forbid_pre_event_price_runup_as_consensus",
        True,
    )
    _require_str_tuple(
        rg["company_evidence_grades"],
        "reading_and_guard.company_evidence_grades",
        exact=("A", "B", "C", "D", "UNKNOWN"),
    )
    _require_bool(rg["forbid_missing_data_coerced_to_d"], "reading_and_guard.forbid_missing_data_coerced_to_d", True)
    _require_str_tuple(
        rg["industry_card_fields"],
        "reading_and_guard.industry_card_fields",
        exact=(
            "event_fact",
            "new_information",
            "impact_mechanism",
            "related_industries",
            "related_companies",
            "counterargument",
            "verification_and_invalidation",
        ),
    )

    # 5. [market_state_and_anomalies]
    msa = _require_mapping(doc["market_state_and_anomalies"], "market_state_and_anomalies", EXPECTED_MARKET_STATE_KEYS)
    _require_int(msa["universe_size"], "market_state_and_anomalies.universe_size", exact=len(v2_tax.sectors))
    _require_str(msa["default_benchmark"], "market_state_and_anomalies.default_benchmark", exact="000001.SH")
    _require_int_tuple(msa["rotation_windows"], "market_state_and_anomalies.rotation_windows", exact=(1, 5, 20))
    _require_bool(
        msa["turnover_share_is_activity_proxy_only"],
        "market_state_and_anomalies.turnover_share_is_activity_proxy_only",
        True,
    )
    _require_str_tuple(
        msa["theme_states"],
        "market_state_and_anomalies.theme_states",
        exact=("relative_weak", "relative_improving", "sustained_strong", "strength_weakening"),
    )
    _require_str(
        msa["hysteresis_cold_start_group"],
        "market_state_and_anomalies.hysteresis_cold_start_group",
        exact="non_strong",
    )
    _require_bool(
        msa["hysteresis_midband_holds_prior_group"],
        "market_state_and_anomalies.hysteresis_midband_holds_prior_group",
        True,
    )
    enter_r5 = _require_number(
        msa["strong_enter_r5_pct"], "market_state_and_anomalies.strong_enter_r5_pct", exact=Decimal("1.0")
    )
    exit_r5 = _require_number(
        msa["strong_exit_r5_pct"], "market_state_and_anomalies.strong_exit_r5_pct", exact=Decimal("0.0")
    )
    if enter_r5 <= exit_r5:
        raise Invalid("v4_hysteresis_enter_must_exceed_exit")
    _require_number(
        msa["strong_weakening_delta_r5_pct"],
        "market_state_and_anomalies.strong_weakening_delta_r5_pct",
        exact=Decimal("-0.5"),
    )
    _require_int(
        msa["state_confirm_consecutive_sessions"],
        "market_state_and_anomalies.state_confirm_consecutive_sessions",
        exact=2,
    )
    _require_bool(
        msa["missing_data_breaks_confirm_streak"],
        "market_state_and_anomalies.missing_data_breaks_confirm_streak",
        True,
    )
    _require_bool(
        msa["unconfirmed_before_first_confirm"],
        "market_state_and_anomalies.unconfirmed_before_first_confirm",
        True,
    )
    _require_number(
        msa["immediate_downgrade_r1_pct"],
        "market_state_and_anomalies.immediate_downgrade_r1_pct",
        exact=Decimal("-2.0"),
    )
    _require_number(
        msa["immediate_downgrade_z"], "market_state_and_anomalies.immediate_downgrade_z", exact=Decimal("-2.0")
    )
    _require_bool(
        msa["immediate_downgrade_requires_two_session_reconfirm"],
        "market_state_and_anomalies.immediate_downgrade_requires_two_session_reconfirm",
        True,
    )
    _require_str_tuple(
        msa["wave0_anomalies"],
        "market_state_and_anomalies.wave0_anomalies",
        exact=(
            "turnover_surge_stalled_return",
            "price_strength_shrinking_turnover",
            "benchmark_up_breadth_contraction",
        ),
    )
    _require_int(
        msa["anomaly_turnover_baseline_sessions"],
        "market_state_and_anomalies.anomaly_turnover_baseline_sessions",
        exact=5,
    )
    _require_number(
        msa["anomaly_turnover_surge_ratio"],
        "market_state_and_anomalies.anomaly_turnover_surge_ratio",
        exact=Decimal("0.20"),
    )
    _require_number(
        msa["anomaly_turnover_surge_max_r5_pct"],
        "market_state_and_anomalies.anomaly_turnover_surge_max_r5_pct",
        exact=Decimal("0.0"),
    )
    _require_int(
        msa["anomaly_shrinking_turnover_sessions"],
        "market_state_and_anomalies.anomaly_shrinking_turnover_sessions",
        exact=3,
    )
    _require_number(
        msa["anomaly_shrinking_turnover_min_r5_pct"],
        "market_state_and_anomalies.anomaly_shrinking_turnover_min_r5_pct",
        exact=Decimal("1.0"),
    )
    _require_int(
        msa["anomaly_breadth_drop_min_sectors"],
        "market_state_and_anomalies.anomaly_breadth_drop_min_sectors",
        exact=6,
    )
    _require_bool(
        msa["anomaly_breadth_requires_full_universe"],
        "market_state_and_anomalies.anomaly_breadth_requires_full_universe",
        True,
    )
    _require_bool(
        msa["anomaly_stop_on_invalid_denominator"],
        "market_state_and_anomalies.anomaly_stop_on_invalid_denominator",
        True,
    )

    # 6. [events_6d]
    ev6 = _require_mapping(doc["events_6d"], "events_6d", EXPECTED_EVENTS_6D_KEYS)
    _require_str_tuple(ev6["dimensions"], "events_6d.dimensions", exact=("C", "T", "A", "N", "P", "B"))
    _require_int(ev6["credibility_min_for_radar"], "events_6d.credibility_min_for_radar", exact=2)
    _require_bool(ev6["forbid_low_credibility_auto_upgrade"], "events_6d.forbid_low_credibility_auto_upgrade", True)
    _require_bool(
        ev6["forbid_zero_a_share_relevance_in_radar"], "events_6d.forbid_zero_a_share_relevance_in_radar", True
    )
    _require_bool(
        ev6["forbid_surprise_score_without_benchmark"], "events_6d.forbid_surprise_score_without_benchmark", True
    )
    s_min = _require_int(ev6["score_scale_min"], "events_6d.score_scale_min", exact=0)
    s_max = _require_int(ev6["score_scale_max"], "events_6d.score_scale_max", exact=3)
    if s_min >= s_max:
        raise Invalid("v4_events_6d_scale_invalid")
    _require_str_tuple(
        ev6["time_buckets_ordered"], "events_6d.time_buckets_ordered", exact=("T_PLUS_1", "WITHIN_3D", "WITHIN_7D")
    )
    _require_int(ev6["long_term_calendar_cutoff_days"], "events_6d.long_term_calendar_cutoff_days", exact=7)
    _require_bool(
        ev6["disable_t_plus_1_when_next_trading_day_exceeds_7d"],
        "events_6d.disable_t_plus_1_when_next_trading_day_exceeds_7d",
        True,
    )
    _require_bool(
        ev6["forbid_fabricating_uncertain_event_date"], "events_6d.forbid_fabricating_uncertain_event_date", True
    )
    _require_bool(ev6["forbid_cross_bucket_compensation"], "events_6d.forbid_cross_bucket_compensation", True)
    w_a = _require_int(ev6["weight_a_share_relevance"], "events_6d.weight_a_share_relevance", exact=3)
    w_n = _require_int(ev6["weight_new_information"], "events_6d.weight_new_information", exact=3)
    w_p = _require_int(ev6["weight_user_focus_relevance"], "events_6d.weight_user_focus_relevance", exact=2)
    w_b = _require_int(ev6["weight_impact_breadth"], "events_6d.weight_impact_breadth", exact=1)
    max_score = _require_int(ev6["max_bucket_score"], "events_6d.max_bucket_score", exact=27)
    if (w_a + w_n + w_p + w_b) * s_max != max_score:
        raise Invalid("v4_events_6d_max_score_mismatch")
    _require_str_tuple(
        ev6["tie_breaker_order"],
        "events_6d.tie_breaker_order",
        exact=("event_time_asc", "stable_event_id_asc"),
    )
    _require_int(ev6["max_radar_items"], "events_6d.max_radar_items", exact=5)
    _require_str_tuple(
        ev6["dedup_tuple_fields"],
        "events_6d.dedup_tuple_fields",
        exact=("subject", "action", "object", "report_period"),
    )
    _require_bool(
        ev6["require_non_empty_report_period_for_cross_period_merge"],
        "events_6d.require_non_empty_report_period_for_cross_period_merge",
        True,
    )

    # 7. [personal_watchlist_v4]
    pw = _require_mapping(doc["personal_watchlist_v4"], "personal_watchlist_v4", EXPECTED_WATCHLIST_V4_KEYS)
    themes = _require_str_tuple(
        pw["initial_themes"], "personal_watchlist_v4.initial_themes", exact=("semiconductor", "robotics", "power_energy")
    )
    _require_int(pw["max_long_term_tracked_events"], "personal_watchlist_v4.max_long_term_tracked_events", exact=10)
    _require_int(pw["max_daily_displayed_changes"], "personal_watchlist_v4.max_daily_displayed_changes", exact=5)
    _require_str_tuple(
        pw["feedback_actions"],
        "personal_watchlist_v4.feedback_actions",
        exact=("useful", "already_known", "irrelevant", "questionable", "missed_important", "keep_tracking"),
    )
    _require_bool(
        pw["forbid_feedback_mutating_past_judgments"],
        "personal_watchlist_v4.forbid_feedback_mutating_past_judgments",
        True,
    )
    cand_map = _require_mapping(
        pw["theme_sector_candidates"], "personal_watchlist_v4.theme_sector_candidates", frozenset(themes)
    )
    for theme_id in themes:
        expected_secs = EXPECTED_THEME_SECTOR_CANDIDATES[theme_id]
        sec_codes = _require_str_tuple(
            cand_map[theme_id],
            f"personal_watchlist_v4.theme_sector_candidates.{theme_id}",
            exact=expected_secs,
        )
        unknown_secs = [sc for sc in sec_codes if sc not in valid_sector_codes]
        if unknown_secs:
            raise Invalid(f"v4_watchlist_unknown_sector_codes:{','.join(unknown_secs)}")

    # 8. [storage_and_orchestration]
    so = _require_mapping(doc["storage_and_orchestration"], "storage_and_orchestration", EXPECTED_STORAGE_ORCH_KEYS)
    _require_str(so["external_subdir"], "storage_and_orchestration.external_subdir", exact="v4")
    _require_bool(so["preserve_v1_v2_v3_readonly"], "storage_and_orchestration.preserve_v1_v2_v3_readonly", True)
    _require_str(so["equity_shard_period"], "storage_and_orchestration.equity_shard_period", exact="half_year")
    _require_int(so["equity_shard_target_mib"], "storage_and_orchestration.equity_shard_target_mib", exact=256)
    _require_bool(
        so["forbid_auto_delete_history_on_capacity_full"],
        "storage_and_orchestration.forbid_auto_delete_history_on_capacity_full",
        True,
    )
    _require_str(so["primary_llm_provider"], "storage_and_orchestration.primary_llm_provider", exact="deepseek")
    _require_int_tuple(
        so["dynamic_llm_calls_allowed"], "storage_and_orchestration.dynamic_llm_calls_allowed", exact=(0, 1, 2)
    )
    _require_int(so["max_posts_per_run"], "storage_and_orchestration.max_posts_per_run", exact=2)
    _require_bool(
        so["failed_request_counts_toward_posts"],
        "storage_and_orchestration.failed_request_counts_toward_posts",
        True,
    )
    _require_bool(
        so["forbid_splitting_runs_to_bypass_budget"],
        "storage_and_orchestration.forbid_splitting_runs_to_bypass_budget",
        True,
    )
    _require_int(so["shadow_default_llm_posts"], "storage_and_orchestration.shadow_default_llm_posts", exact=0)
    _require_number(
        so["forced_dual_review_r1_abs_pct"],
        "storage_and_orchestration.forced_dual_review_r1_abs_pct",
        exact=Decimal("2.0"),
    )
    _require_number(
        so["forced_dual_review_z_abs"], "storage_and_orchestration.forced_dual_review_z_abs", exact=Decimal("2.0")
    )
    _require_int(
        so["forced_dual_review_z_lookback_sessions"],
        "storage_and_orchestration.forced_dual_review_z_lookback_sessions",
        exact=60,
    )
    _require_bool(
        so["forced_dual_review_z_excludes_current_day"],
        "storage_and_orchestration.forced_dual_review_z_excludes_current_day",
        True,
    )
    _require_bool(
        so["forced_dual_review_skip_z_on_zero_std_or_short_history"],
        "storage_and_orchestration.forced_dual_review_skip_z_on_zero_std_or_short_history",
        True,
    )
    _require_str_tuple(
        so["forced_dual_review_triggers"],
        "storage_and_orchestration.forced_dual_review_triggers",
        exact=(
            "directional_claim_or_non_l3_rating",
            "sector_r1_abs_ge_2pct_with_attribution",
            "sector_z_abs_ge_2_with_attribution",
            "major_policy_or_earnings_cross_conclusion",
            "major_evidence_conflict_or_reversal_risk",
            "analyst_draft_adds_high_risk_conclusion",
        ),
    )
    _require_bool(
        so["reviewer_independent_of_analyst_reasoning"],
        "storage_and_orchestration.reviewer_independent_of_analyst_reasoning",
        True,
    )
    _require_str_tuple(
        so["reviewer_verdicts"], "storage_and_orchestration.reviewer_verdicts", exact=("KEEP", "DOWNGRADE", "DROP")
    )
    _require_bool(so["reviewer_cannot_upgrade"], "storage_and_orchestration.reviewer_cannot_upgrade", True)
    _require_bool(
        so["degrade_high_risk_on_review_failure_or_budget_exhausted"],
        "storage_and_orchestration.degrade_high_risk_on_review_failure_or_budget_exhausted",
        True,
    )

    # 9. [judgments_and_evaluation]
    je = _require_mapping(doc["judgments_and_evaluation"], "judgments_and_evaluation", EXPECTED_JUDGMENTS_EVAL_KEYS)
    _require_int(je["max_daily_core_judgments"], "judgments_and_evaluation.max_daily_core_judgments", exact=3)
    _require_str_tuple(
        je["judgment_types"],
        "judgments_and_evaluation.judgment_types",
        exact=("event_realization", "sector_performance", "fundamental_realization"),
    )
    _require_str_tuple(
        je["settlement_states"],
        "judgments_and_evaluation.settlement_states",
        exact=("realized", "pending", "invalidated", "expired_insufficient_evidence"),
    )
    _require_bool(je["forbid_indefinite_extension"], "judgments_and_evaluation.forbid_indefinite_extension", True)
    _require_bool(
        je["forbid_cherry_picking_on_evidence_conflict"],
        "judgments_and_evaluation.forbid_cherry_picking_on_evidence_conflict",
        True,
    )
    _require_bool(
        je["separate_event_logic_price_verification"],
        "judgments_and_evaluation.separate_event_logic_price_verification",
        True,
    )
    _require_bool(
        je["correction_uses_m3_supersedes_chain"],
        "judgments_and_evaluation.correction_uses_m3_supersedes_chain",
        True,
    )
    _require_int_tuple(
        je["virtual_tracking_horizons"], "judgments_and_evaluation.virtual_tracking_horizons", exact=(1, 3, 5, 10)
    )
    _require_int(je["company_temp_watch_sessions"], "judgments_and_evaluation.company_temp_watch_sessions", exact=20)
    _require_int(
        je["event_type_promotion_min_samples"], "judgments_and_evaluation.event_type_promotion_min_samples", exact=30
    )
    _require_int(
        je["event_type_promotion_min_companies"],
        "judgments_and_evaluation.event_type_promotion_min_companies",
        exact=10,
    )
    _require_bool(
        je["require_out_of_sample_validation"], "judgments_and_evaluation.require_out_of_sample_validation", True
    )
    _require_bool(je["promotion_attention_only"], "judgments_and_evaluation.promotion_attention_only", True)
    _require_int(je["min_bucket_samples_for_stats"], "judgments_and_evaluation.min_bucket_samples_for_stats", exact=15)
    _require_str(
        je["below_min_samples_token"],
        "judgments_and_evaluation.below_min_samples_token",
        exact="insufficient_sample(n)",
    )
    _require_int(je["quality_metric_count"], "judgments_and_evaluation.quality_metric_count", exact=8)

    # 10. [benchmark_blind_test]
    bm = _require_mapping(doc["benchmark_blind_test"], "benchmark_blind_test", EXPECTED_BENCHMARK_KEYS)
    _require_str(bm["baseline_competitor"], "benchmark_blind_test.baseline_competitor", exact="ChatGPT Scheduled Tasks")
    _require_bool(
        bm["require_strongest_competitor_config"], "benchmark_blind_test.require_strongest_competitor_config", True
    )
    _require_bool(bm["require_blind_random_ab_order"], "benchmark_blind_test.require_blind_random_ab_order", True)
    _require_bool(
        bm["forbid_post_hoc_weight_or_date_edits"], "benchmark_blind_test.forbid_post_hoc_weight_or_date_edits", True
    )
    _require_bool(
        bm["freeze_formal_version_during_window"], "benchmark_blind_test.freeze_formal_version_during_window", True
    )
    _require_bool(
        bm["new_capabilities_shadow_only_during_window"],
        "benchmark_blind_test.new_capabilities_shadow_only_during_window",
        True,
    )
    bm_s_min = _require_int(bm["score_scale_min"], "benchmark_blind_test.score_scale_min", exact=0)
    bm_s_max = _require_int(bm["score_scale_max"], "benchmark_blind_test.score_scale_max", exact=5)
    if bm_s_min >= bm_s_max:
        raise Invalid("v4_benchmark_score_scale_invalid")
    _require_str(
        bm["na_dimension_policy"],
        "benchmark_blind_test.na_dimension_policy",
        exact="exclude_and_renormalize_shared_weights",
    )
    _require_bool(bm["forbid_asymmetric_na_scoring"], "benchmark_blind_test.forbid_asymmetric_na_scoring", True)
    _require_bool(bm["tie_counts_as_win"], "benchmark_blind_test.tie_counts_as_win", False)
    _require_bool(
        bm["separate_subjective_and_objective_records"],
        "benchmark_blind_test.separate_subjective_and_objective_records",
        True,
    )
    _require_int(
        bm["missing_submission_utility_score"], "benchmark_blind_test.missing_submission_utility_score", exact=0
    )
    _require_bool(
        bm["forbid_pass_with_invalid_pairs"], "benchmark_blind_test.forbid_pass_with_invalid_pairs", True
    )
    _require_bool(
        bm["use_cumulative_numerator_denominator"],
        "benchmark_blind_test.use_cumulative_numerator_denominator",
        True,
    )
    _require_bool(bm["forbid_empty_denominator_pass"], "benchmark_blind_test.forbid_empty_denominator_pass", True)
    _require_bool(
        bm["forbid_zero_baseline_score_pass"], "benchmark_blind_test.forbid_zero_baseline_score_pass", True
    )
    _require_str(
        bm["unqualified_or_empty_denominator_status"],
        "benchmark_blind_test.unqualified_or_empty_denominator_status",
        exact="indeterminate",
    )
    s1_days = _require_int(bm["stage1_screening_days"], "benchmark_blind_test.stage1_screening_days", exact=8)
    s1_wins = _require_int(bm["stage1_min_win_days"], "benchmark_blind_test.stage1_min_win_days", exact=5)
    _require_int(bm["stage1_min_unique_delta_days"], "benchmark_blind_test.stage1_min_unique_delta_days", exact=3)
    _require_int(bm["stage1_max_major_fact_errors"], "benchmark_blind_test.stage1_max_major_fact_errors", exact=0)
    s1_stop = _require_int(
        bm["stage1_hard_stop_max_win_days"], "benchmark_blind_test.stage1_hard_stop_max_win_days", exact=3
    )
    if not (0 < s1_stop < s1_wins <= s1_days):
        raise Invalid("v4_benchmark_stage1_thresholds_inconsistent")
    s2_days = _require_int(bm["stage2_acceptance_days"], "benchmark_blind_test.stage2_acceptance_days", exact=20)
    s2_pairs = _require_int(
        bm["stage2_required_qualified_pairs"], "benchmark_blind_test.stage2_required_qualified_pairs", exact=20
    )
    if s2_days <= s1_days or s2_pairs != s2_days:
        raise Invalid("v4_benchmark_stage2_days_or_pairs_inconsistent")
    _require_number(
        bm["stage2_min_relative_lift"], "benchmark_blind_test.stage2_min_relative_lift", exact=Decimal("0.15")
    )
    _require_int(bm["stage2_max_summary_seconds"], "benchmark_blind_test.stage2_max_summary_seconds", exact=60)
    _require_int(bm["stage2_max_brief_minutes"], "benchmark_blind_test.stage2_max_brief_minutes", exact=5)
    _require_number(bm["stage2_max_repeat_rate"], "benchmark_blind_test.stage2_max_repeat_rate", exact=Decimal("0.10"))
    _require_number(bm["stage2_min_event_recall"], "benchmark_blind_test.stage2_min_event_recall", exact=Decimal("0.85"))
    _require_number(
        bm["stage2_min_fact_traceability"], "benchmark_blind_test.stage2_min_fact_traceability", exact=Decimal("1.0")
    )
    _require_number(
        bm["stage2_min_invalidation_coverage"],
        "benchmark_blind_test.stage2_min_invalidation_coverage",
        exact=Decimal("1.0"),
    )
    _require_int(bm["stage2_max_major_fact_errors"], "benchmark_blind_test.stage2_max_major_fact_errors", exact=0)

    anchors = _require_mapping(
        bm["score_anchors"],
        "benchmark_blind_test.score_anchors",
        frozenset(EXPECTED_BENCHMARK_SCORE_ANCHORS.keys()),
    )
    for score_k, expected_anchor in EXPECTED_BENCHMARK_SCORE_ANCHORS.items():
        _require_str(anchors[score_k], f"benchmark_blind_test.score_anchors.{score_k}", exact=expected_anchor)

    bm_weights = _require_mapping(bm["weights"], "benchmark_blind_test.weights", EXPECTED_BENCHMARK_WEIGHT_KEYS)
    expected_w = {
        "info_delta_unique": 25,
        "fact_accuracy_coverage": 20,
        "expectation_chain": 15,
        "falsification_continuity": 15,
        "verifiable_scenarios": 15,
        "efficiency_relevance": 10,
    }
    w_sum = 0
    for k, exp_v in expected_w.items():
        w_sum += _require_int(bm_weights[k], f"benchmark_blind_test.weights.{k}", exact=exp_v)
    if w_sum != 100:
        raise Invalid("v4_benchmark_weights_must_sum_100")

    # 11. [governance_v4]
    gov = _require_mapping(doc["governance_v4"], "governance_v4", EXPECTED_GOVERNANCE_V4_KEYS)
    _require_str(gov["codex_model"], "governance_v4.codex_model", exact="gpt-6.3-astra")
    _require_str(gov["codex_reasoning_effort"], "governance_v4.codex_reasoning_effort", exact="ultra")
    _require_str(gov["codex_service_tier"], "governance_v4.codex_service_tier", exact="default")
    _require_str(gov["codex_sandbox"], "governance_v4.codex_sandbox", exact="read-only")
    _require_bool(gov["codex_ephemeral"], "governance_v4.codex_ephemeral", True)
    _require_bool(gov["forbid_fast_tier"], "governance_v4.forbid_fast_tier", True)
    _require_str_tuple(
        gov["mandatory_negative_test_categories"],
        "governance_v4.mandatory_negative_test_categories",
        exact=("N01", "N02", "N03", "N04", "N05", "N06", "N07", "N08", "N09", "N10"),
    )
    _require_str_tuple(
        gov["acceptance_tracks"],
        "governance_v4.acceptance_tracks",
        exact=("V4_ENGINEERING_VERIFIED", "V4_PRODUCT_VALIDATED", "V4_RESEARCH_VALIDATED"),
    )
    _require_bool(
        gov["weekend_report_forbid_concatenating_dailies"],
        "governance_v4.weekend_report_forbid_concatenating_dailies",
        True,
    )

    # Cross-check V3 baseline contract consistency without modifying V3
    if v3_con.contract_version != "v3.0" or v2_con.contract_version != "v2.0":
        raise Invalid("v4_upstream_contract_version_unexpected")

    return V4Contract(
        schema_version=schema_version,
        contract_version=contract_version,
        blueprint_path=blueprint_path,
        v2_contract_path=v2_contract_path,
        v2_taxonomy_path=v2_taxonomy_path,
        v3_contract_path=v3_contract_path,
        baseline_commit=baseline_commit,
        baseline_commit_full=baseline_commit_full,
        v3_freeze_status=v3_freeze_status,
        v3_live_5day_window_status=v3_live_status,
        capabilities=MappingProxyType(caps_clean),
        architecture_layers=_freeze_value(arch),
        snapshot_delta_claim=_freeze_value(sdc),
        reading_and_guard=_freeze_value(rg),
        market_state_and_anomalies=_freeze_value(msa),
        events_6d=_freeze_value(ev6),
        personal_watchlist_v4=_freeze_value(pw),
        storage_and_orchestration=_freeze_value(so),
        judgments_and_evaluation=_freeze_value(je),
        benchmark_blind_test=_freeze_value(bm),
        governance_v4=_freeze_value(gov),
    )


def v4_contract_fingerprint(
    *,
    v4_contract: V4Contract | None = None,
    v2_taxonomy: V2Taxonomy | None = None,
    v2_contract: V2Contract | None = None,
    v3_contract: V3ExtensionContract | None = None,
) -> str:
    """Return deterministic SHA-256 fingerprint covering full V2/V3 upstream contracts and V4 contract."""
    tax = v2_taxonomy if v2_taxonomy is not None else load_v2_taxonomy()
    v2_con = v2_contract if v2_contract is not None else load_v2_contract()
    v3_con = (
        v3_contract
        if v3_contract is not None
        else load_v3_extension_contract(v2_contract=v2_con, v2_taxonomy=tax)
    )
    v4_con = (
        v4_contract
        if v4_contract is not None
        else load_v4_contract(v2_contract=v2_con, v2_taxonomy=tax, v3_contract=v3_con)
    )
    upstream_v2_v3_fp = v3_contract_fingerprint(
        v3_contract=v3_con,
        v2_contract=v2_con,
        v2_taxonomy=tax,
    )
    payload = {
        "upstream_v2_v3_fingerprint": upstream_v2_v3_fp,
        "v4_contract": {
            "schema_version": v4_con.schema_version,
            "contract_version": v4_con.contract_version,
            "blueprint_path": v4_con.blueprint_path,
            "v2_contract_path": v4_con.v2_contract_path,
            "v2_taxonomy_path": v4_con.v2_taxonomy_path,
            "v3_contract_path": v4_con.v3_contract_path,
            "baseline_commit": v4_con.baseline_commit,
            "baseline_commit_full": v4_con.baseline_commit_full,
            "v3_freeze_status": v4_con.v3_freeze_status,
            "v3_live_5day_window_status": v4_con.v3_live_5day_window_status,
            "capabilities": _thaw_value(v4_con.capabilities),
            "architecture_layers": _thaw_value(v4_con.architecture_layers),
            "snapshot_delta_claim": _thaw_value(v4_con.snapshot_delta_claim),
            "reading_and_guard": _thaw_value(v4_con.reading_and_guard),
            "market_state_and_anomalies": _thaw_value(v4_con.market_state_and_anomalies),
            "events_6d": _thaw_value(v4_con.events_6d),
            "personal_watchlist_v4": _thaw_value(v4_con.personal_watchlist_v4),
            "storage_and_orchestration": _thaw_value(v4_con.storage_and_orchestration),
            "judgments_and_evaluation": _thaw_value(v4_con.judgments_and_evaluation),
            "benchmark_blind_test": _thaw_value(v4_con.benchmark_blind_test),
            "governance_v4": _thaw_value(v4_con.governance_v4),
        },
    }
    return digest(payload)


def validate_v4_contracts(
    *,
    v4_contract_path: str | Path | None = None,
    v2_taxonomy_path: str | Path | None = None,
    v2_contract_path: str | Path | None = None,
    v3_contract_path: str | Path | None = None,
) -> dict[str, object]:
    """Validate V4 contract jointly with frozen V2/V3 references and return deterministic summary."""
    tax = load_v2_taxonomy(v2_taxonomy_path)
    v2_con = load_v2_contract(v2_contract_path)
    v3_con = load_v3_extension_contract(v3_contract_path, v2_contract=v2_con, v2_taxonomy=tax)
    v4_con = load_v4_contract(v4_contract_path, v2_contract=v2_con, v2_taxonomy=tax, v3_contract=v3_con)
    fp = v4_contract_fingerprint(v4_contract=v4_con, v2_taxonomy=tax, v2_contract=v2_con, v3_contract=v3_con)
    return {
        "schema_version": v4_con.schema_version,
        "contract_version": v4_con.contract_version,
        "baseline_commit": v4_con.baseline_commit,
        "v3_freeze_status": v4_con.v3_freeze_status,
        "v3_live_5day_window_status": v4_con.v3_live_5day_window_status,
        "taxonomy_version": tax.taxonomy_version,
        "sector_count": len(tax.sectors),
        "reading_layer_count": len(v4_con.reading_and_guard["layers"]),
        "standard_brief_module_count": len(v4_con.reading_and_guard["modules"]),
        "event_dimension_count": len(v4_con.events_6d["dimensions"]),
        "initial_themes": list(v4_con.personal_watchlist_v4["initial_themes"]),
        "benchmark_competitor": v4_con.benchmark_blind_test["baseline_competitor"],
        "two_layer_enforced": v4_con.capabilities["two_layer_architecture_enforced"],
        "extension_default_enabled": v4_con.architecture_layers["extension_default_enabled"],
        "max_posts_per_run": v4_con.storage_and_orchestration["max_posts_per_run"],
        "codex_model": v4_con.governance_v4["codex_model"],
        "fingerprint": fp,
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Validate Market Intelligence V4 Stage 0 contracts.")
    sub = parser.add_subparsers(dest="command", required=True)
    val = sub.add_parser("validate", help="Validate V4 contract invariants and V2/V3 baseline consistency.")
    val.add_argument("--contract", default=None, help="Optional path to custom v4_contract.toml.")
    val.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON output.")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.command == "validate":
        try:
            summary = validate_v4_contracts(v4_contract_path=args.contract)
        except Invalid as exc:
            if args.as_json:
                print(json.dumps({"status": "ERROR", "error": str(exc)}, ensure_ascii=False, sort_keys=True))
            else:
                print(f"V4 契约校验失败：{exc}")
            return 1
        if args.as_json:
            print(json.dumps({"status": "OK", **summary}, ensure_ascii=False, sort_keys=True))
        else:
            print(
                f"V4 契约校验通过｜版本：{summary['contract_version']}｜基线：{summary['baseline_commit']}｜"
                f"对手：{summary['benchmark_competitor']}｜指纹：{summary['fingerprint']}"
            )
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
