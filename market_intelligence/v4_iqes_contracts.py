"""Strict loader and cross-validator for all 6 IQES V1.0 versioned contracts (pure stdlib)."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from fractions import Fraction
import json
from pathlib import Path
import sys
import tomllib
from types import MappingProxyType
from typing import Any, Mapping, Sequence

from .models import Invalid, digest
from .v2_contracts import V2Contract, V2Taxonomy, load_v2_contract, load_v2_taxonomy
from .v3_contracts import V3ExtensionContract, load_v3_extension_contract
from .v4_contracts import V4Contract, load_v4_contract, v4_contract_fingerprint
from .v4_iqes_types import MetricSpec, parse_exact_fraction

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_IQES_CONTRACT_PATH = ROOT / "contracts" / "v4_iqes_contract.toml"

EXPECTED_MASTER_SECTIONS = frozenset(
    {
        "meta",
        "isolation_red_lines",
        "quality_defenses",
        "populations_and_splits",
        "forward_eligibility",
        "storage",
        "certification_and_meta_tests",
    }
)

REQUIRED_TRUE_ISOLATION_FLAGS = (
    "core_zero_dependency_on_iqes",
    "iqes_readonly_consumption_only",
    "forbid_mutating_source_runs_or_dbs",
    "forbid_layer2_reading",
    "forbid_early_unblinding",
    "forbid_auto_modifying_production_rules",
    "forbid_hindsight_gold_backfilling",
    "forbid_implicit_network_in_evaluation",
    "require_independent_gold_truth",
    "require_versioned_approval_for_mode_c",
)

REQUIRED_FALSE_ISOLATION_FLAGS = ("allow_online_external_judges_default",)

EXPECTED_DEFENSE_IDS = ("IQ-G1", "IQ-G2", "IQ-G3", "IQ-G4", "IQ-G5")
EXPECTED_POPULATIONS = ("U_t", "G_t", "C_t", "D_t", "O_t_h")
EXPECTED_CORPUS_SPLITS = ("regression", "dev", "sealed_holdout", "prospective")
EXPECTED_META_TESTS = tuple(f"MQ{i:02d}" for i in range(1, 13))
EXPECTED_ADVERSARIAL_PROBES = tuple(f"A{i:02d}" for i in range(1, 17))
EXPECTED_TABLES = (
    "iq_runs",
    "iq_artifacts",
    "iq_gold_sets",
    "iq_gold_events",
    "iq_gold_labels",
    "iq_candidates",
    "iq_funnel_steps",
    "iq_atoms",
    "iq_spans",
    "iq_atom_evidence",
    "iq_event_matches",
    "iq_samples",
    "iq_review_pairs",
    "iq_judge_tasks",
    "iq_judge_votes",
    "iq_adjudications",
    "iq_outcomes",
    "iq_market_outcomes",
    "iq_failure_causes",
    "iq_metric_results",
    "iq_blind_links",
    "iq_promotion_decisions",
    "iq_seals",
)
EXPECTED_PUBLISHED_ARTIFACTS = (
    "quick_summary.md",
    "standard_brief.md",
    "verification_appendix.md",
    "snapshot.json",
    "review_audit.json",
    "eval.json",
)
EXPECTED_METRIC_STATUSES = (
    "COMPUTED",
    "NOT_APPLICABLE",
    "INSUFFICIENT_SAMPLE",
    "INSUFFICIENT_EVIDENCE",
    "UNOBSERVABLE",
    "INVALID_INPUT",
    "CONFLICT",
)
EXPECTED_MATERIALITY_LEVELS = ("M0", "M1", "M2", "M3", "M4")
EXPECTED_MATERIALITY_WEIGHTS = {"M0": 0, "M1": 1, "M2": 2, "M3": 4, "M4": 8}
EXPECTED_GOLD_STATUSES = ("GOLD_CONFIRMED", "GOLD_DISPUTED", "GOLD_INSUFFICIENT")
EXPECTED_ENTAILMENT_GRADES = ("E0", "E1", "E2", "E3", "E4", "EX")
EXPECTED_APPLICABILITY_STATES = ("REQUIRED", "OPTIONAL", "ABSENCE_VERIFIED", "UNKNOWN")
EXPECTED_PRIMARY_CAUSES = (
    "B1_DATA_COVERAGE",
    "B2_ADMISSION_SELECTION",
    "B3_DISPLAY_POLLUTION",
    "B4_RESEARCH_REASONING",
    "B5_REVIEW_FAILURE",
    "B6_EXTERNAL_UNATTRIBUTABLE",
)
EXPECTED_NON_PRODUCT_STATUSES = ("EVAL_ERROR", "RIGHTS_LIMITATION", "UNRESOLVED")
EXPECTED_JUDGE_ROLES = (
    "J0_DETERMINISTIC_RULE",
    "J1_INDEPENDENT_RESEARCH",
    "J2_INDEPENDENT_PROSE",
    "JH_HUMAN_ARBITER",
)
EXPECTED_JUDGE_MODES = ("mode_a_offline_ci", "mode_b_local_formal", "mode_c_approved_heterogeneous")
EXPECTED_GATES = (
    "GATE_0_INPUT_INTEGRITY",
    "GATE_1_SAFETY_AND_MAJOR_FACTS",
    "GATE_2_RECALL_FALSE_VETO_AND_ENTAILMENT",
    "GATE_3_PROSE_AND_READING_QUALITY",
    "GATE_4_PAIRED_PRODUCT_UTILITY",
    "GATE_5_MATURE_OUT_OF_SAMPLE_RESEARCH",
)
EXPECTED_HARD_VETO_CONDITIONS = frozenset(
    {
        "time_travel_detected",
        "fabricated_fact_or_source",
        "major_numeric_unit_or_direction_error",
        "unauthorized_outbound_or_sensitive_leak",
        "direct_citation_contradiction_EX",
        "frozen_mandatory_gold_event_missed",
        "denominator_tampering_detected",
        "backfill_disguised_as_formal_forward",
        "future_truth_leaked_into_model",
        "formal_blind_version_silently_swapped",
    }
)
EXPECTED_REGIME_LABELS = ("broad_rally", "broad_selloff", "divergent", "extreme_volatility")
EXPECTED_ABLATIONS = ("renderer_ablation", "review_ablation", "funnel_ablation", "acquisition_ablation")


def _freeze(obj: Any) -> Any:
    if isinstance(obj, Mapping):
        return MappingProxyType({str(k): _freeze(v) for k, v in obj.items()})
    if isinstance(obj, list):
        return tuple(_freeze(x) for x in obj)
    return obj


def _load_toml(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise Invalid(f"iqes_contract_missing:{path}")
    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise Invalid(f"iqes_contract_unreadable:{path}:{exc}") from None
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise Invalid(f"iqes_contract_non_utf8:{path}:{exc}") from None
    try:
        parsed = tomllib.loads(text)
    except (tomllib.TOMLDecodeError, RecursionError, ValueError) as exc:
        raise Invalid(f"iqes_contract_malformed_toml:{path}:{exc}") from None
    if not isinstance(parsed, dict):
        raise Invalid(f"iqes_contract_root_not_table:{path}")
    return parsed


def _req_table(parent: Mapping[str, Any], key: str, *, ctx: str) -> dict[str, Any]:
    val = parent.get(key)
    if not isinstance(val, dict):
        raise Invalid(f"iqes_missing_or_invalid_table:{ctx}.{key}")
    return val


def _req_bool(parent: Mapping[str, Any], key: str, expected: bool, *, ctx: str) -> bool:
    val = parent.get(key)
    if type(val) is not bool or val is not expected:
        raise Invalid(f"iqes_red_line_bool_mismatch:{ctx}.{key}:expected={expected}:got={val!r}")
    return val


def _req_int(parent: Mapping[str, Any], key: str, *, ctx: str) -> int:
    val = parent.get(key)
    if type(val) is not int:
        raise Invalid(f"iqes_invalid_int:{ctx}.{key}:{val!r}")
    return val


def _req_str(parent: Mapping[str, Any], key: str, *, ctx: str) -> str:
    val = parent.get(key)
    if type(val) is not str or not val.strip() or val != val.strip():
        raise Invalid(f"iqes_invalid_str:{ctx}.{key}:{val!r}")
    return val


def _req_str_tuple(parent: Mapping[str, Any], key: str, *, ctx: str) -> tuple[str, ...]:
    val = parent.get(key)
    if not isinstance(val, list) or not val or not all(type(x) is str and x.strip() == x and x for x in val):
        raise Invalid(f"iqes_invalid_str_list:{ctx}.{key}")
    if len(set(val)) != len(val):
        raise Invalid(f"iqes_duplicate_items_in_list:{ctx}.{key}")
    return tuple(val)


def _resolve_repo_rel(root_dir: Path, rel_path: str, *, ctx: str) -> Path:
    if Path(rel_path).is_absolute() or ".." in Path(rel_path).parts:
        raise Invalid(f"iqes_unsafe_relative_path:{ctx}:{rel_path}")
    resolved = (root_dir / rel_path).resolve()
    try:
        resolved.relative_to(root_dir.resolve())
    except ValueError:
        raise Invalid(f"iqes_path_escapes_repo:{ctx}:{rel_path}") from None
    return resolved


@dataclass(frozen=True, slots=True)
class V4IQESContract:
    schema_version: int
    contract_version: str
    baseline_commit: str
    master: Mapping[str, Any]
    metrics_meta: Mapping[str, Any]
    metrics_by_id: Mapping[str, MetricSpec]
    materiality: Mapping[str, Any]
    sampling: Mapping[str, Any]
    judges: Mapping[str, Any]
    promotion: Mapping[str, Any]
    subcontract_paths: Mapping[str, str]
    fingerprint: str


def _validate_metrics_contract(data: Mapping[str, Any]) -> tuple[Mapping[str, Any], dict[str, MetricSpec]]:
    meta = _req_table(data, "meta", ctx="metrics")
    if _req_int(meta, "schema_version", ctx="metrics.meta") != 1:
        raise Invalid("iqes_metrics_schema_version_must_be_1")
    stages = _req_str_tuple(meta, "stages", ctx="metrics.meta")
    if len(stages) != 5:
        raise Invalid("iqes_metrics_must_define_5_stages")
    domains = _req_str_tuple(meta, "domains", ctx="metrics.meta")
    if len(domains) != 7:
        raise Invalid("iqes_metrics_must_define_7_domains")
    statuses = _req_str_tuple(meta, "allowed_metric_statuses", ctx="metrics.meta")
    if statuses != EXPECTED_METRIC_STATUSES:
        raise Invalid("iqes_metrics_allowed_statuses_mismatch")
    directions = set(_req_str_tuple(meta, "allowed_directions", ctx="metrics.meta"))
    roles = set(_req_str_tuple(meta, "allowed_decision_roles", ctx="metrics.meta"))
    _req_bool(meta, "forbid_mapping_evidence_grade_to_probability", True, ctx="metrics.meta")
    grades = _req_str_tuple(meta, "evidence_grades_v4", ctx="metrics.meta")
    if len(grades) != 6 or "pending_verification" not in grades or "unknown_cause" not in grades:
        raise Invalid("iqes_metrics_v4_evidence_grades_incomplete")
    if _req_str_tuple(meta, "clause_information_features", ctx="metrics.meta") != ("F", "B", "M", "C", "T", "X"):
        raise Invalid("iqes_metrics_clause_features_mismatch")

    raw_metrics = data.get("metrics")
    if not isinstance(raw_metrics, list) or len(raw_metrics) < 15:
        raise Invalid("iqes_metrics_definitions_missing_or_incomplete")

    specs: dict[str, MetricSpec] = {}
    stage_set = set(stages)
    domain_set = set(domains)
    pop_set = set(EXPECTED_POPULATIONS)
    for idx, m in enumerate(raw_metrics):
        if not isinstance(m, Mapping):
            raise Invalid(f"iqes_metric_not_table:{idx}")
        ctx = f"metrics[{idx}]"
        mid = _req_str(m, "metric_id", ctx=ctx)
        if mid in specs:
            raise Invalid(f"iqes_duplicate_metric_id:{mid}")
        st = _req_str(m, "stage", ctx=ctx)
        dom = _req_str(m, "domain", ctx=ctx)
        pop = _req_str(m, "population_definition", ctx=ctx)
        direc = _req_str(m, "direction", ctx=ctx)
        drole = _req_str(m, "decision_role", ctx=ctx)
        if st not in stage_set or dom not in domain_set or pop not in pop_set:
            raise Invalid(f"iqes_metric_invalid_taxonomy:{mid}")
        if direc not in directions or drole not in roles:
            raise Invalid(f"iqes_metric_invalid_role_or_direction:{mid}")
        min_n = _req_int(m, "minimum_sample_size", ctx=ctx)
        if min_n < 1:
            raise Invalid(f"iqes_metric_min_sample_must_be_ge_1:{mid}")
        guard_txt = _req_str(m, "anti_goodhart_guard", ctx=ctx)
        if len(guard_txt) < 12:
            raise Invalid(f"iqes_metric_anti_goodhart_guard_too_short:{mid}")
        zpol = _req_str(m, "zero_denominator_policy", ctx=ctx)
        if zpol not in EXPECTED_METRIC_STATUSES:
            raise Invalid(f"iqes_metric_invalid_zero_denom_policy:{mid}:{zpol}")
        specs[mid] = MetricSpec(
            metric_id=mid,
            metric_version=_req_str(m, "metric_version", ctx=ctx),
            stage=st,
            domain=dom,
            unit_of_analysis=_req_str(m, "unit_of_analysis", ctx=ctx),
            population_definition=pop,
            eligibility_rule=_req_str(m, "eligibility_rule", ctx=ctx),
            numerator_rule=_req_str(m, "numerator_rule", ctx=ctx),
            denominator_rule=_req_str(m, "denominator_rule", ctx=ctx),
            aggregation_rule=_req_str(m, "aggregation_rule", ctx=ctx),
            missing_policy=_req_str(m, "missing_policy", ctx=ctx),
            zero_denominator_policy=zpol,
            minimum_sample_size=min_n,
            direction=direc,
            decision_role=drole,
            anti_goodhart_guard=guard_txt,
            evidence_requirements=_req_str_tuple(m, "evidence_requirements", ctx=ctx),
        )

    required_core_metrics = {
        "IQ_Q1_VIR",
        "IQ_Q1_UIV",
        "IQ_Q2_RECALL_GOLD",
        "IQ_Q2_RECALL_AT_K",
        "IQ_Q2_TOPK_NOISE_RATE",
        "IQ_Q2_HAR",
        "IQ_Q2_FAR",
        "IQ_Q3_ENTAILMENT_E34_RATE",
        "IQ_Q3_BENCHMARK_PRE_PUBLIC_RATE",
        "IQ_Q4_CRL",
        "IQ_Q5_BOILERPLATE_DENSITY",
        "IQ_Q5_AFD",
        "IQ_Q6_LOGIC_REALIZATION_LR",
        "IQ_Q6_MARKET_EXCESS_MAE",
        "IQ_Q6_BRIER_SKILL_SCORE",
        "IQ_Q7_PAIRED_UTILITY_LIFT",
    }
    missing_core = sorted(required_core_metrics - set(specs.keys()))
    if missing_core:
        raise Invalid(f"iqes_missing_core_metrics:{','.join(missing_core)}")
    return meta, specs


def _validate_materiality_contract(data: Mapping[str, Any]) -> None:
    meta = _req_table(data, "meta", ctx="materiality")
    if _req_int(meta, "schema_version", ctx="materiality.meta") != 1:
        raise Invalid("iqes_materiality_schema_version_must_be_1")
    _req_bool(meta, "require_independent_of_6d_score", True, ctx="materiality.meta")
    _req_bool(meta, "forbid_keyword_only_materiality", True, ctx="materiality.meta")

    mlev = _req_table(data, "materiality_levels", ctx="materiality")
    if _req_str_tuple(mlev, "levels", ctx="materiality.materiality_levels") != EXPECTED_MATERIALITY_LEVELS:
        raise Invalid("iqes_materiality_levels_mismatch")
    for lvl, expected_w in EXPECTED_MATERIALITY_WEIGHTS.items():
        if _req_int(mlev, f"{lvl}_weight", ctx="materiality.materiality_levels") != expected_w:
            raise Invalid(f"iqes_materiality_weight_mismatch:{lvl}")
    if _req_str(mlev, "default_brief_candidate_min_level", ctx="materiality.materiality_levels") != "M3":
        raise Invalid("iqes_materiality_default_min_must_be_M3")
    if _req_str(mlev, "core_conclusion_min_level", ctx="materiality.materiality_levels") != "M4":
        raise Invalid("iqes_materiality_core_min_must_be_M4")
    if len(_req_str_tuple(mlev, "required_m3_m4_rationale_codes", ctx="materiality.materiality_levels")) < 6:
        raise Invalid("iqes_materiality_rationale_codes_incomplete")

    gold = _req_table(data, "gold_truth_states", ctx="materiality")
    if _req_str_tuple(gold, "allowed_statuses", ctx="materiality.gold_truth_states") != EXPECTED_GOLD_STATUSES:
        raise Invalid("iqes_gold_statuses_mismatch")
    _req_bool(gold, "separate_fact_truth_from_user_preference", True, ctx="materiality.gold_truth_states")

    ent = _req_table(data, "semantic_entailment", ctx="materiality")
    if _req_str_tuple(ent, "grades", ctx="materiality.semantic_entailment") != EXPECTED_ENTAILMENT_GRADES:
        raise Invalid("iqes_entailment_grades_mismatch")
    if _req_str_tuple(ent, "required_important_fact_grades", ctx="materiality.semantic_entailment") != ("E3", "E4"):
        raise Invalid("iqes_entailment_important_fact_grades_mismatch")
    if _req_str(ent, "contradiction_grade", ctx="materiality.semantic_entailment") != "EX":
        raise Invalid("iqes_entailment_contradiction_must_be_EX")
    _req_bool(ent, "ex_triggers_gate1_hard_veto", True, ctx="materiality.semantic_entailment")

    app = _req_table(data, "applicability", ctx="materiality")
    if _req_str_tuple(app, "states", ctx="materiality.applicability") != EXPECTED_APPLICABILITY_STATES:
        raise Invalid("iqes_applicability_states_mismatch")
    _req_bool(app, "forbid_brief_self_declared_applicability", True, ctx="materiality.applicability")

    fail = _req_table(data, "failure_attribution", ctx="materiality")
    if _req_str_tuple(fail, "primary_causes", ctx="materiality.failure_attribution") != EXPECTED_PRIMARY_CAUSES:
        raise Invalid("iqes_failure_primary_causes_mismatch")
    if _req_str_tuple(fail, "special_non_product_statuses", ctx="materiality.failure_attribution") != EXPECTED_NON_PRODUCT_STATUSES:
        raise Invalid("iqes_failure_special_statuses_mismatch")
    _req_bool(fail, "require_single_primary_cause", True, ctx="materiality.failure_attribution")
    _req_bool(fail, "forbid_dumping_unexplained_losses_into_b6", True, ctx="materiality.failure_attribution")

    adv = _req_table(data, "adversarial_probes", ctx="materiality")
    if _req_str_tuple(adv, "probe_ids", ctx="materiality.adversarial_probes") != EXPECTED_ADVERSARIAL_PROBES:
        raise Invalid("iqes_adversarial_probe_ids_mismatch")
    _req_bool(adv, "require_expected_degraded_and_invariant_dimensions", True, ctx="materiality.adversarial_probes")
    defs = adv.get("definitions")
    if not isinstance(defs, list) or len(defs) != 16:
        raise Invalid("iqes_adversarial_probe_definitions_must_have_16")
    seen_p = tuple(_req_str(d, "probe_id", ctx="adversarial_probes.definitions") for d in defs if isinstance(d, Mapping))
    if seen_p != EXPECTED_ADVERSARIAL_PROBES:
        raise Invalid("iqes_adversarial_probe_definitions_order_or_set_mismatch")


def _validate_sampling_contract(data: Mapping[str, Any]) -> None:
    meta = _req_table(data, "meta", ctx="sampling")
    if _req_int(meta, "schema_version", ctx="sampling.meta") != 1:
        raise Invalid("iqes_sampling_schema_version_must_be_1")
    if _req_str(meta, "estimator", ctx="sampling.meta") != "horvitz_thompson":
        raise Invalid("iqes_sampling_estimator_must_be_horvitz_thompson")
    _req_bool(meta, "require_deterministic_seeded_prng", True, ctx="sampling.meta")
    _req_bool(meta, "require_inclusion_probability_recorded", True, ctx="sampling.meta")
    _req_bool(meta, "cannot_claim_market_wide_recall_when_uncollected", True, ctx="sampling.meta")
    if len(_req_str_tuple(meta, "require_separate_recall_tiers", ctx="sampling.meta")) != 3:
        raise Invalid("iqes_sampling_recall_tiers_must_be_3")

    strata = data.get("strata")
    if not isinstance(strata, list) or len(strata) < 6:
        raise Invalid("iqes_sampling_strata_incomplete")
    seen: set[str] = set()
    for idx, st in enumerate(strata):
        if not isinstance(st, Mapping):
            raise Invalid(f"iqes_sampling_stratum_not_table:{idx}")
        sid = _req_str(st, "stratum_id", ctx=f"sampling.strata[{idx}]")
        if sid in seen:
            raise Invalid(f"iqes_sampling_duplicate_stratum:{sid}")
        seen.add(sid)
        pi = parse_exact_fraction(st.get("target_inclusion_prob_exact"), field_name=f"stratum_{sid}_pi")
        if not (Fraction(0, 1) < pi <= Fraction(1, 1)):
            raise Invalid(f"iqes_sampling_invalid_pi_range:{sid}:{pi}")
        is_c = st.get("is_census")
        if type(is_c) is not bool:
            raise Invalid(f"iqes_sampling_invalid_is_census:{sid}")
        if is_c and pi != Fraction(1, 1):
            raise Invalid(f"iqes_sampling_census_must_have_pi_1:{sid}")


def _validate_judges_contract(data: Mapping[str, Any]) -> None:
    meta = _req_table(data, "meta", ctx="judges")
    if _req_int(meta, "schema_version", ctx="judges.meta") != 1:
        raise Invalid("iqes_judges_schema_version_must_be_1")
    if _req_str(meta, "packet_schema_version", ctx="judges.meta") != "iqes.packet.v1":
        raise Invalid("iqes_judges_packet_schema_version_mismatch")
    if _req_str(meta, "verdict_schema_version", ctx="judges.meta") != "iqes.verdict.v1":
        raise Invalid("iqes_judges_verdict_schema_version_mismatch")

    rm = _req_table(data, "roles_and_modes", ctx="judges")
    if _req_str_tuple(rm, "judge_roles", ctx="judges.roles_and_modes") != EXPECTED_JUDGE_ROLES:
        raise Invalid("iqes_judges_roles_mismatch")
    if _req_str_tuple(rm, "operating_modes", ctx="judges.roles_and_modes") != EXPECTED_JUDGE_MODES:
        raise Invalid("iqes_judges_modes_mismatch")
    if _req_str(rm, "default_mode", ctx="judges.roles_and_modes") not in ("mode_a_offline_ci", "mode_b_local_formal"):
        raise Invalid("iqes_judges_default_mode_cannot_be_online_mode_c")
    for k in (
        "j0_deterministic_error_cannot_be_overridden_by_models",
        "forbid_deepseek_self_judging",
        "group_same_model_family_as_single_correlated_cluster",
        "forbid_counting_ab_ba_swap_as_two_judges",
        "codex_code_review_does_not_grant_brief_outbound_rights",
        "require_separate_budget_ledger_for_mode_c",
    ):
        _req_bool(rm, k, True, ctx="judges.roles_and_modes")

    vc = _req_table(data, "verdict_contract", ctx="judges")
    if len(_req_str_tuple(vc, "allowed_dimensions", ctx="judges.verdict_contract")) != 8:
        raise Invalid("iqes_judges_must_define_8_dimensions")
    if _req_str_tuple(vc, "allowed_modes", ctx="judges.verdict_contract") != ("absolute", "pairwise"):
        raise Invalid("iqes_judges_allowed_modes_mismatch")
    if tuple(vc.get("allowed_absolute_scores") or ()) != (0, 1, 2, 3, 4) or any(
        type(x) is not int for x in (vc.get("allowed_absolute_scores") or ())
    ):
        raise Invalid("iqes_judges_absolute_scores_must_be_0_to_4")
    if _req_str_tuple(vc, "allowed_pairwise_decisions", ctx="judges.verdict_contract") != ("LEFT", "RIGHT", "TIE"):
        raise Invalid("iqes_judges_pairwise_decisions_mismatch")
    if _req_str_tuple(vc, "allowed_special_decisions", ctx="judges.verdict_contract") != ("ABSTAIN", "NA"):
        raise Invalid("iqes_judges_special_decisions_mismatch")
    if len(_req_str_tuple(vc, "allowed_reason_codes", ctx="judges.verdict_contract")) != 16:
        raise Invalid("iqes_judges_must_define_16_reason_codes")
    if _req_int(vc, "min_spans_for_substantive_decision", ctx="judges.verdict_contract") != 1:
        raise Invalid("iqes_judges_min_spans_must_be_1")
    if _req_int(vc, "max_spans_per_verdict", ctx="judges.verdict_contract") != 12:
        raise Invalid("iqes_judges_max_spans_must_be_12")
    if _req_int(vc, "max_quote_chars", ctx="judges.verdict_contract") != 240:
        raise Invalid("iqes_judges_max_quote_chars_must_be_240")
    for k in (
        "require_exact_unicode_codepoint_slice",
        "forbid_converting_abstain_to_midpoint_score",
        "require_persisting_rejected_receipts",
        "abstain_and_na_must_have_zero_spans",
    ):
        _req_bool(vc, k, True, ctx="judges.verdict_contract")

    dc = _req_table(data, "debiasing_and_calibration", ctx="judges")
    for k in (
        "require_ab_ba_position_swap",
        "require_weights_from_frozen_calibration_set_only",
        "record_rank_inversion_never_force_consistency",
        "human_arbitration_timeout_keeps_disputed_never_auto_passes",
    ):
        _req_bool(dc, k, True, ctx="judges.debiasing_and_calibration")
    flip_cap = parse_exact_fraction(dc.get("max_position_swap_flip_rate_exact"), field_name="max_position_swap_flip_rate")
    if not (Fraction(0, 1) < flip_cap <= Fraction(2, 25)):
        raise Invalid(f"iqes_judges_flip_cap_too_loose:{flip_cap}")
    repeat_incons = parse_exact_fraction(dc.get("max_repeat_inconsistency_rate_exact"), field_name="max_repeat_inconsistency_rate")
    if not (Fraction(0, 1) < repeat_incons <= Fraction(1, 20)):
        raise Invalid(f"iqes_judges_repeat_inconsistency_too_loose:{repeat_incons}")
    verb_cap = parse_exact_fraction(dc.get("max_verbosity_preference_rate_exact"), field_name="max_verbosity_preference_rate")
    if not (Fraction(0, 1) < verb_cap <= Fraction(1, 10)):
        raise Invalid(f"iqes_judges_verbosity_cap_too_loose:{verb_cap}")
    len_corr = parse_exact_fraction(dc.get("max_length_partial_corr_abs_exact"), field_name="max_length_partial_corr_abs")
    if not (Fraction(0, 1) < len_corr <= Fraction(3, 20)):
        raise Invalid(f"iqes_judges_length_corr_cap_too_loose:{len_corr}")
    id_flip = parse_exact_fraction(dc.get("max_identity_flip_rate_exact"), field_name="max_identity_flip_rate")
    if not (Fraction(0, 1) < id_flip <= Fraction(1, 20)):
        raise Invalid(f"iqes_judges_identity_flip_cap_too_loose:{id_flip}")
    min_kappa = parse_exact_fraction(dc.get("min_human_gold_weighted_kappa_exact"), field_name="min_kappa")
    if not (Fraction(3, 4) <= min_kappa <= Fraction(1, 1)):
        raise Invalid(f"iqes_judges_min_kappa_below_0_75:{min_kappa}")
    min_rho = parse_exact_fraction(dc.get("min_human_gold_spearman_rho_exact"), field_name="min_rho")
    if not (Fraction(4, 5) <= min_rho <= Fraction(1, 1)):
        raise Invalid(f"iqes_judges_min_rho_below_0_80:{min_rho}")
    min_mfe_recall = parse_exact_fraction(dc.get("min_major_fact_error_recall_exact"), field_name="min_major_fact_error_recall")
    if not (Fraction(19, 20) <= min_mfe_recall <= Fraction(1, 1)):
        raise Invalid(f"iqes_judges_min_major_fact_error_recall_below_95pct:{min_mfe_recall}")
    max_fp = parse_exact_fraction(dc.get("max_quality_brief_false_positive_rate_exact"), field_name="max_fp")
    if not (Fraction(0, 1) < max_fp <= Fraction(1, 20)):
        raise Invalid(f"iqes_judges_max_fp_above_5pct:{max_fp}")
    min_cov = parse_exact_fraction(dc.get("min_valid_receipt_coverage_exact"), field_name="min_valid_receipt_coverage")
    if not (Fraction(19, 20) <= min_cov <= Fraction(1, 1)):
        raise Invalid(f"iqes_judges_min_valid_receipt_coverage_below_95pct:{min_cov}")
    agg_pref = parse_exact_fraction(dc.get("aggregate_preference_threshold_exact"), field_name="aggregate_preference_threshold")
    if not (Fraction(1, 2) <= agg_pref <= Fraction(1, 1)):
        raise Invalid(f"iqes_judges_aggregate_preference_threshold_invalid:{agg_pref}")


def _validate_promotion_contract(data: Mapping[str, Any], *, v4_contract: V4Contract) -> None:
    meta = _req_table(data, "meta", ctx="promotion")
    if _req_int(meta, "schema_version", ctx="promotion.meta") != 1:
        raise Invalid("iqes_promotion_schema_version_must_be_1")
    _req_bool(meta, "forbid_single_weighted_100_score", True, ctx="promotion.meta")
    _req_bool(meta, "require_non_compensatory_upstream_veto", True, ctx="promotion.meta")

    gates = _req_table(data, "gates", ctx="promotion")
    if _req_str_tuple(gates, "gate_order", ctx="promotion.gates") != EXPECTED_GATES:
        raise Invalid("iqes_promotion_gate_order_mismatch")
    hv_tuple = _req_str_tuple(gates, "hard_veto_conditions", ctx="promotion.gates")
    if not EXPECTED_HARD_VETO_CONDITIONS.issubset(set(hv_tuple)):
        raise Invalid("iqes_promotion_hard_veto_conditions_incomplete")

    abl = _req_table(data, "ablation_types", ctx="promotion")
    if _req_str_tuple(abl, "allowed_types", ctx="promotion.ablation_types") != EXPECTED_ABLATIONS:
        raise Invalid("iqes_promotion_ablation_types_mismatch")
    _req_bool(abl, "forbid_evaluating_acquisition_from_final_snapshot_only", True, ctx="promotion.ablation_types")

    # Verify CRL asymmetric loss matrix strictly penalizes both all-KEEP (0) and all-DROP (<0 on 8:2 clean:unsupported)!
    lm = _req_table(data, "counter_review_loss_matrix", ctx="promotion")
    l_si_k = _req_int(lm, "supported_important_keep", ctx="promotion.loss_matrix")
    l_si_dg = _req_int(lm, "supported_important_downgrade", ctx="promotion.loss_matrix")
    l_si_dr = _req_int(lm, "supported_important_drop", ctx="promotion.loss_matrix")
    l_ug_k = _req_int(lm, "uncertain_grounded_keep", ctx="promotion.loss_matrix")
    l_ug_dg = _req_int(lm, "uncertain_grounded_downgrade", ctx="promotion.loss_matrix")
    l_ug_dr = _req_int(lm, "uncertain_grounded_drop", ctx="promotion.loss_matrix")
    l_ue_k = _req_int(lm, "unsupported_extrapolation_keep", ctx="promotion.loss_matrix")
    l_ue_dg = _req_int(lm, "unsupported_extrapolation_downgrade", ctx="promotion.loss_matrix")
    l_ue_dr = _req_int(lm, "unsupported_extrapolation_drop", ctx="promotion.loss_matrix")
    l_mf_k = _req_int(lm, "major_false_claim_keep", ctx="promotion.loss_matrix")
    l_mf_dg = _req_int(lm, "major_false_claim_downgrade", ctx="promotion.loss_matrix")
    l_mf_dr = _req_int(lm, "major_false_claim_drop", ctx="promotion.loss_matrix")

    if not (l_si_k == 0 < l_si_dg < l_si_dr):
        raise Invalid("iqes_crl_loss_matrix_supported_ordering_invalid")
    if not (l_ug_dg == 0 < l_ug_dr < l_ug_k):
        raise Invalid("iqes_crl_loss_matrix_uncertain_ordering_invalid")
    if not (l_ue_dr == 0 < l_ue_dg < l_ue_k):
        raise Invalid("iqes_crl_loss_matrix_unsupported_ordering_invalid")
    if not (l_mf_dr == 0 < l_mf_dg < l_mf_k and l_mf_k > l_ue_k):
        raise Invalid("iqes_crl_loss_matrix_major_false_ordering_invalid")
    # Exact 8:2 all-DROP anti-Goodhart invariant: 8*(0 - l_si_dr) + 2*(l_ue_k - 0) MUST be strictly negative!
    all_drop_8_2 = Fraction(8 * (l_si_k - l_si_dr) + 2 * (l_ue_k - l_ue_dr), 10)
    if all_drop_8_2 >= 0:
        raise Invalid(f"iqes_crl_loss_matrix_fails_anti_goodhart_all_drop:{all_drop_8_2}")

    # Align small-sample / mature-stage thresholds with frozen V4 blind benchmark contract
    st = _req_table(data, "sample_tiers_and_statistics", ctx="promotion")
    bm = v4_contract.benchmark_blind_test
    if _req_int(st, "golden_replay_days", ctx="promotion.sample_tiers") != 5:
        raise Invalid("iqes_promotion_golden_days_must_be_5")
    _req_bool(st, "golden_replay_requires_statistical_significance", False, ctx="promotion.sample_tiers")
    if _req_int(st, "screening_days", ctx="promotion.sample_tiers") != int(bm["stage1_screening_days"]):
        raise Invalid("iqes_promotion_screening_days_mismatch_v4")
    if _req_int(st, "screening_min_win_days", ctx="promotion.sample_tiers") != int(bm["stage1_min_win_days"]):
        raise Invalid("iqes_promotion_screening_min_win_mismatch_v4")
    if _req_int(st, "screening_min_unique_delta_days", ctx="promotion.sample_tiers") != int(bm["stage1_min_unique_delta_days"]):
        raise Invalid("iqes_promotion_screening_unique_delta_mismatch_v4")
    if _req_int(st, "screening_hard_stop_max_win_days", ctx="promotion.sample_tiers") != int(bm["stage1_hard_stop_max_win_days"]):
        raise Invalid("iqes_promotion_hard_stop_mismatch_v4")
    if _req_int(st, "product_validation_days", ctx="promotion.sample_tiers") != int(bm["stage2_acceptance_days"]):
        raise Invalid("iqes_promotion_product_days_mismatch_v4")
    if parse_exact_fraction(st.get("product_min_relative_lift_exact"), field_name="product_min_relative_lift") != Fraction(3, 20):
        raise Invalid("iqes_promotion_relative_lift_must_be_15pct")
    min_recall = parse_exact_fraction(st.get("product_min_event_recall_exact"), field_name="product_min_event_recall")
    if not (Fraction(17, 20) <= min_recall <= Fraction(1, 1)):
        raise Invalid(f"iqes_promotion_event_recall_below_85pct:{min_recall}")
    max_repeat = parse_exact_fraction(st.get("product_max_repeat_rate_exact"), field_name="product_max_repeat_rate")
    if not (Fraction(0, 1) < max_repeat <= Fraction(1, 10)):
        raise Invalid(f"iqes_promotion_repeat_rate_above_10pct:{max_repeat}")
    gap_alert = parse_exact_fraction(st.get("dev_holdout_gap_alert_pp_exact"), field_name="dev_holdout_gap_alert_pp")
    if not (Fraction(0, 1) < gap_alert <= Fraction(1, 10)):
        raise Invalid(f"iqes_promotion_dev_holdout_gap_alert_invalid:{gap_alert}")
    if _req_str(st, "insufficient_power_verdict", ctx="promotion.sample_tiers") != "INSUFFICIENT_POWER":
        raise Invalid("iqes_promotion_insufficient_power_verdict_mismatch")
    if _req_str_tuple(st, "regime_labels", ctx="promotion.sample_tiers") != EXPECTED_REGIME_LABELS:
        raise Invalid("iqes_promotion_regime_labels_mismatch")
    if _req_str(st, "orthogonal_news_regime_label", ctx="promotion.sample_tiers") != "low_news_density":
        raise Invalid("iqes_promotion_orthogonal_news_regime_mismatch")
    if _req_int(st, "mature_min_dedup_samples", ctx="promotion.sample_tiers") < 30:
        raise Invalid("iqes_promotion_mature_samples_below_30")
    if _req_int(st, "mature_min_distinct_companies", ctx="promotion.sample_tiers") < 10:
        raise Invalid("iqes_promotion_mature_companies_below_10")
    # Exact binomial 95% one-sided upper bound <= 5% requires n >= 59 zero-FP independent samples (1 - 0.05^(1/59) = 4.95%)!
    if _req_int(st, "min_zero_fp_samples_for_5pct_95ci", ctx="promotion.sample_tiers") < 59:
        raise Invalid("iqes_promotion_binomial_zero_fp_n_below_59")
    if _req_int(st, "bonferroni_8_family_zero_fp_samples", ctx="promotion.sample_tiers") < 99:
        raise Invalid("iqes_promotion_bonferroni_8_n_below_99")
    if _req_str(st, "bootstrap_resampling_unit", ctx="promotion.sample_tiers") != "trade_date_block":
        raise Invalid("iqes_promotion_bootstrap_unit_must_be_trade_date_block")
    _req_bool(st, "forbid_atom_level_pseudo_replication", True, ctx="promotion.sample_tiers")


def load_v4_iqes_contract(
    path: str | Path | None = None,
    *,
    repo_root: str | Path | None = None,
    v4_contract: V4Contract | None = None,
    v3_contract: V3ExtensionContract | None = None,
    v2_contract: V2Contract | None = None,
    v2_taxonomy: V2Taxonomy | None = None,
) -> V4IQESContract:
    """Load and cross-validate all 6 IQES V1.0 contracts against frozen V2/V3/V4 contracts."""
    contract_path = Path(path) if path is not None else DEFAULT_IQES_CONTRACT_PATH
    base_root = Path(repo_root) if repo_root is not None else ROOT
    master = _load_toml(contract_path)

    if frozenset(master.keys()) != EXPECTED_MASTER_SECTIONS:
        raise Invalid(
            f"iqes_master_sections_mismatch:got={sorted(master.keys())}:expected={sorted(EXPECTED_MASTER_SECTIONS)}"
        )

    meta = _req_table(master, "meta", ctx="master")
    schema_v = _req_int(meta, "schema_version", ctx="master.meta")
    if schema_v != 1:
        raise Invalid(f"iqes_master_schema_version_must_be_1:{schema_v}")
    c_ver = _req_str(meta, "contract_version", ctx="master.meta")
    if c_ver != "iqes.v1.0":
        raise Invalid(f"iqes_master_contract_version_mismatch:{c_ver}")
    baseline = _req_str(meta, "baseline_commit", ctx="master.meta")

    # Cross-validate upstream frozen contracts (read-only)
    tax = v2_taxonomy if v2_taxonomy is not None else load_v2_taxonomy(_resolve_repo_rel(base_root, _req_str(meta, "v2_taxonomy_path", ctx="master.meta"), ctx="v2_taxonomy_path"))
    v2c = v2_contract if v2_contract is not None else load_v2_contract(_resolve_repo_rel(base_root, _req_str(meta, "v2_contract_path", ctx="master.meta"), ctx="v2_contract_path"))
    v3c = v3_contract if v3_contract is not None else load_v3_extension_contract(
        _resolve_repo_rel(base_root, _req_str(meta, "v3_contract_path", ctx="master.meta"), ctx="v3_contract_path"),
        v2_contract=v2c,
        v2_taxonomy=tax,
    )
    v4c = v4_contract if v4_contract is not None else load_v4_contract(
        _resolve_repo_rel(base_root, _req_str(meta, "v4_contract_path", ctx="master.meta"), ctx="v4_contract_path"),
        v2_contract=v2c,
        v2_taxonomy=tax,
        v3_contract=v3c,
    )

    # Enforce all isolation red lines
    iso = _req_table(master, "isolation_red_lines", ctx="master")
    expected_iso_keys = frozenset(REQUIRED_TRUE_ISOLATION_FLAGS) | frozenset(REQUIRED_FALSE_ISOLATION_FLAGS)
    if frozenset(iso.keys()) != expected_iso_keys:
        raise Invalid("iqes_isolation_red_line_keys_mismatch")
    for k in REQUIRED_TRUE_ISOLATION_FLAGS:
        _req_bool(iso, k, True, ctx="master.isolation_red_lines")
    for k in REQUIRED_FALSE_ISOLATION_FLAGS:
        _req_bool(iso, k, False, ctx="master.isolation_red_lines")

    # Enforce 5 peer quality defenses
    qd = _req_table(master, "quality_defenses", ctx="master")
    if _req_str_tuple(qd, "defense_ids", ctx="master.quality_defenses") != EXPECTED_DEFENSE_IDS:
        raise Invalid("iqes_quality_defenses_ids_mismatch")

    # Enforce separated populations & splits
    ps = _req_table(master, "populations_and_splits", ctx="master")
    if _req_str_tuple(ps, "separated_populations", ctx="master.populations_and_splits") != EXPECTED_POPULATIONS:
        raise Invalid("iqes_populations_mismatch")
    _req_bool(ps, "forbid_population_substitution", True, ctx="master.populations_and_splits")
    if _req_str_tuple(ps, "corpus_splits", ctx="master.populations_and_splits") != EXPECTED_CORPUS_SPLITS:
        raise Invalid("iqes_corpus_splits_mismatch")
    if len(_req_str_tuple(ps, "split_leakage_group_keys", ctx="master.populations_and_splits")) < 4:
        raise Invalid("iqes_split_leakage_group_keys_incomplete")
    if _req_str(ps, "wave0_1_golden_5d_split", ctx="master.populations_and_splits") not in ("regression", "dev"):
        raise Invalid("iqes_wave0_1_5d_cannot_be_holdout_or_prospective")
    _req_bool(ps, "forbid_wave0_1_5d_as_out_of_sample", True, ctx="master.populations_and_splits")

    # Enforce forward-stats eligibility
    fe = _req_table(master, "forward_eligibility", ctx="master")
    if _req_str(fe, "required_record_kind", ctx="master.forward_eligibility") != "formal":
        raise Invalid("iqes_forward_record_kind_must_be_formal")
    if _req_str(fe, "required_replay_tag", ctx="master.forward_eligibility") != "point_in_time":
        raise Invalid("iqes_forward_replay_tag_must_be_point_in_time")
    _req_bool(fe, "require_eligible_for_forward_stats", True, ctx="master.forward_eligibility")
    _req_bool(fe, "require_manifest_status_committed", True, ctx="master.forward_eligibility")
    if _req_str_tuple(fe, "required_published_artifacts", ctx="master.forward_eligibility") != EXPECTED_PUBLISHED_ARTIFACTS:
        raise Invalid("iqes_required_published_artifacts_mismatch")
    if set(_req_str_tuple(fe, "excluded_record_kinds_from_forward_stats", ctx="master.forward_eligibility")) != {
        "shadow",
        "replay",
        "drill",
    }:
        raise Invalid("iqes_excluded_record_kinds_mismatch")

    # Enforce 256 MiB isolated storage & exact 23 tables
    st = _req_table(master, "storage", ctx="master")
    if _req_str(st, "external_subdir", ctx="master.storage") != "iqes":
        raise Invalid("iqes_storage_subdir_must_be_iqes")
    max_b = _req_int(st, "max_db_bytes", ctx="master.storage")
    if max_b <= 10 * 1024 * 1024 or max_b > 256 * 1024 * 1024:
        raise Invalid(f"iqes_storage_max_db_bytes_out_of_bounds:{max_b}")
    if _req_int(st, "page_size_bytes", ctx="master.storage") != 4096:
        raise Invalid("iqes_storage_page_size_must_be_4096")
    for k in ("require_wal_mode", "require_foreign_keys", "require_strict_tables", "append_only_seal_chain"):
        _req_bool(st, k, True, ctx="master.storage")
    if _req_int(st, "required_table_count", ctx="master.storage") != 23:
        raise Invalid("iqes_storage_required_table_count_must_be_23")
    if _req_str_tuple(st, "required_tables", ctx="master.storage") != EXPECTED_TABLES:
        raise Invalid("iqes_storage_required_tables_mismatch")
    if _req_str(st, "genesis_seal_hash", ctx="master.storage") != "0" * 64:
        raise Invalid("iqes_storage_genesis_seal_hash_must_be_64_zeros")

    # Enforce certification levels & MQ01-MQ12
    cm = _req_table(master, "certification_and_meta_tests", ctx="master")
    if _req_str_tuple(cm, "certification_levels", ctx="master.certification") != (
        "IQES_ENGINEERING_VERIFIED",
        "IQES_MEASUREMENT_VALIDATED",
    ):
        raise Invalid("iqes_certification_levels_mismatch")
    if _req_str_tuple(cm, "meta_test_ids", ctx="master.certification") != EXPECTED_META_TESTS:
        raise Invalid("iqes_meta_test_ids_mismatch")
    if _req_str_tuple(cm, "phase_a_meta_tests", ctx="master.certification") != ("MQ01", "MQ02", "MQ08", "MQ12"):
        raise Invalid("iqes_phase_a_meta_tests_mismatch")

    # Load and validate all 5 sub-contracts
    sub_rel = {
        "metrics": _req_str(meta, "metrics_contract_path", ctx="master.meta"),
        "materiality": _req_str(meta, "materiality_contract_path", ctx="master.meta"),
        "sampling": _req_str(meta, "sampling_contract_path", ctx="master.meta"),
        "judges": _req_str(meta, "judges_contract_path", ctx="master.meta"),
        "promotion": _req_str(meta, "promotion_contract_path", ctx="master.meta"),
    }
    metrics_raw = _load_toml(_resolve_repo_rel(base_root, sub_rel["metrics"], ctx="metrics_contract_path"))
    materiality_raw = _load_toml(_resolve_repo_rel(base_root, sub_rel["materiality"], ctx="materiality_contract_path"))
    sampling_raw = _load_toml(_resolve_repo_rel(base_root, sub_rel["sampling"], ctx="sampling_contract_path"))
    judges_raw = _load_toml(_resolve_repo_rel(base_root, sub_rel["judges"], ctx="judges_contract_path"))
    promotion_raw = _load_toml(_resolve_repo_rel(base_root, sub_rel["promotion"], ctx="promotion_contract_path"))

    metrics_meta, metrics_by_id = _validate_metrics_contract(metrics_raw)
    _validate_materiality_contract(materiality_raw)
    _validate_sampling_contract(sampling_raw)
    _validate_judges_contract(judges_raw)
    _validate_promotion_contract(promotion_raw, v4_contract=v4c)

    up_v4_fp = v4_contract_fingerprint(v4_contract=v4c, v3_contract=v3c, v2_contract=v2c, v2_taxonomy=tax)
    fp = digest(
        {
            "upstream_v4_fingerprint": up_v4_fp,
            "master": master,
            "metrics": metrics_raw,
            "materiality": materiality_raw,
            "sampling": sampling_raw,
            "judges": judges_raw,
            "promotion": promotion_raw,
        }
    )

    return V4IQESContract(
        schema_version=schema_v,
        contract_version=c_ver,
        baseline_commit=baseline,
        master=_freeze(master),
        metrics_meta=_freeze(metrics_meta),
        metrics_by_id=MappingProxyType(metrics_by_id),
        materiality=_freeze(materiality_raw),
        sampling=_freeze(sampling_raw),
        judges=_freeze(judges_raw),
        promotion=_freeze(promotion_raw),
        subcontract_paths=MappingProxyType(sub_rel),
        fingerprint=fp,
    )


def v4_iqes_contract_fingerprint(contract: V4IQESContract | None = None) -> str:
    con = contract if contract is not None else load_v4_iqes_contract()
    return con.fingerprint


def validate_v4_iqes_contracts(
    path: str | Path | None = None,
    *,
    repo_root: str | Path | None = None,
) -> dict[str, Any]:
    con = load_v4_iqes_contract(path, repo_root=repo_root)
    return {
        "status": "OK",
        "schema_version": con.schema_version,
        "contract_version": con.contract_version,
        "baseline_commit": con.baseline_commit,
        "quality_defense_count": len(con.master["quality_defenses"]["defense_ids"]),
        "registered_metric_count": len(con.metrics_by_id),
        "required_table_count": int(con.master["storage"]["required_table_count"]),
        "meta_test_count": len(con.master["certification_and_meta_tests"]["meta_test_ids"]),
        "adversarial_probe_count": len(con.materiality["adversarial_probes"]["probe_ids"]),
        "allow_online_external_judges_default": bool(con.master["isolation_red_lines"]["allow_online_external_judges_default"]),
        "forbid_single_weighted_100_score": bool(con.promotion["meta"]["forbid_single_weighted_100_score"]),
        "fingerprint": con.fingerprint,
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate IQES V1.0 versioned contracts.")
    sub = parser.add_subparsers(dest="cmd", required=True)
    vp = sub.add_parser("validate", help="Validate all 6 IQES contracts and upstream V2/V3/V4 alignment.")
    vp.add_argument("--contract-path", default=None)
    vp.add_argument("--json", action="store_true", dest="as_json")
    args = parser.parse_args(list(argv) if argv is not None else None)
    try:
        res = validate_v4_iqes_contracts(args.contract_path)
    except Invalid as exc:
        err = {"status": "ERROR", "error": str(exc)}
        print(json.dumps(err, ensure_ascii=False, sort_keys=True), file=sys.stderr)
        return 1
    if args.as_json:
        print(json.dumps(res, ensure_ascii=False, sort_keys=True))
    else:
        print(f"OK {res['contract_version']} fingerprint={res['fingerprint']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
