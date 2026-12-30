"""IQES V1.0 independent 23-table STRICT SQLite WAL ledger with full row-bound hash chain & split/PIT guards."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from fractions import Fraction
from pathlib import Path
import shutil
import sqlite3
from typing import Any, Iterator, Mapping, Sequence

from .models import Invalid, instant
from .v3_transport import advisory_file_lock, normalize_utc_key
from .v4_iqes_contracts import EXPECTED_PUBLISHED_ARTIFACTS, EXPECTED_TABLES, V4IQESContract, load_v4_iqes_contract
from .v4_iqes_integrity import (
    GENESIS_SEAL_HASH,
    IQESPaths,
    assert_safe_sqlite_file_targets,
    compute_seal_hash,
    ensure_iqes_layout,
    iqes_paths,
    open_sqlite_zero_sidecar_readonly,
    verify_against_trusted_root_checkpoint,
    verify_seal_chain,
)
from .v4_iqes_types import (
    ALLOWED_CORPUS_SPLITS,
    ALLOWED_GOLD_STATUSES,
    ALLOWED_MATERIALITY_LEVELS,
    ALLOWED_METRIC_STATUSES,
    MetricResult,
    SealEntry,
    canonical_json_str,
    format_exact_fraction,
    loads_strict_json,
    parse_exact_fraction,
    sha256_canonical_json,
)

MAX_IQES_DB_BYTES = 256 * 1024 * 1024
SQLITE_PAGE_SIZE = 4096

SEALED_BUSINESS_TABLES: tuple[str, ...] = (
    "iq_runs",
    "iq_artifacts",
    "iq_gold_sets",
    "iq_gold_events",
    "iq_metric_results",
    "iq_judge_tasks",
    "iq_judge_votes",
    "iq_blind_links",
)

EXPECTED_IMMUTABILITY_TRIGGERS: frozenset[str] = frozenset(
    {
        "trg_iq_seals_no_update",
        "trg_iq_seals_no_delete",
        "trg_iq_runs_no_update",
        "trg_iq_runs_no_delete",
        "trg_iq_artifacts_no_update",
        "trg_iq_artifacts_no_delete",
        "trg_iq_gold_sets_no_update",
        "trg_iq_gold_sets_no_delete",
        "trg_iq_gold_events_no_update",
        "trg_iq_gold_events_no_delete",
        "trg_iq_metric_results_no_update",
        "trg_iq_metric_results_no_delete",
        "trg_iq_judge_tasks_no_update",
        "trg_iq_judge_tasks_no_delete",
        "trg_iq_judge_votes_no_update",
        "trg_iq_judge_votes_no_delete",
        "trg_iq_blind_links_no_update",
        "trg_iq_blind_links_no_delete",
    }
)

_IQES_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS iq_runs (
    eval_run_id TEXT PRIMARY KEY,
    iqes_version TEXT NOT NULL,
    iqes_contract_fingerprint TEXT NOT NULL,
    v4_contract_fingerprint TEXT NOT NULL,
    run_kind TEXT NOT NULL CHECK (run_kind IN ('formal_audit', 'shadow_eval', 'regression_replay', 'dev_eval', 'holdout_eval', 'prospective_eval', 'ablation')),
    corpus_split TEXT NOT NULL CHECK (corpus_split IN ('regression', 'dev', 'sealed_holdout', 'prospective')),
    source_record_kind TEXT NOT NULL CHECK (source_record_kind IN ('formal', 'shadow', 'replay', 'drill')),
    source_replay_tag TEXT NOT NULL CHECK (source_replay_tag IN ('point_in_time', 'backfill_assisted_replay')),
    eligible_for_forward_stats INTEGER NOT NULL CHECK (eligible_for_forward_stats IN (0, 1)),
    source_run_id TEXT NOT NULL,
    trade_date TEXT NOT NULL CHECK (length(trade_date) = 10 AND substr(trade_date, 5, 1) = '-' AND substr(trade_date, 8, 1) = '-'),
    as_of_utc TEXT NOT NULL,
    config_json TEXT NOT NULL,
    input_root_digest TEXT NOT NULL,
    created_at_utc TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS iq_artifacts (
    artifact_id TEXT PRIMARY KEY,
    eval_run_id TEXT NOT NULL,
    artifact_role TEXT NOT NULL,
    relative_name TEXT NOT NULL,
    byte_size INTEGER NOT NULL CHECK (byte_size >= 0),
    content_sha256 TEXT NOT NULL,
    source_published_at_utc TEXT,
    source_received_at_utc TEXT,
    license_summary_json TEXT NOT NULL,
    created_at_utc TEXT NOT NULL,
    UNIQUE (eval_run_id, relative_name),
    FOREIGN KEY (eval_run_id) REFERENCES iq_runs(eval_run_id)
) STRICT;

CREATE TABLE IF NOT EXISTS iq_gold_sets (
    gold_set_id TEXT PRIMARY KEY,
    corpus_split TEXT NOT NULL CHECK (corpus_split IN ('regression', 'dev', 'sealed_holdout', 'prospective')),
    trade_date TEXT NOT NULL CHECK (length(trade_date) = 10 AND substr(trade_date, 5, 1) = '-' AND substr(trade_date, 8, 1) = '-'),
    scope_description TEXT NOT NULL,
    selection_rule_json TEXT NOT NULL,
    frozen_at_utc TEXT NOT NULL,
    annotator_mode TEXT NOT NULL CHECK (annotator_mode IN ('single_human_gold', 'multi_human_adjudicated', 'synthetic_probe')),
    gold_set_digest TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS iq_gold_events (
    gold_event_id TEXT PRIMARY KEY,
    gold_set_id TEXT NOT NULL,
    corpus_split TEXT NOT NULL CHECK (corpus_split IN ('regression', 'dev', 'sealed_holdout', 'prospective')),
    trade_date TEXT NOT NULL CHECK (length(trade_date) = 10 AND substr(trade_date, 5, 1) = '-' AND substr(trade_date, 8, 1) = '-'),
    event_chain_id TEXT NOT NULL,
    company_key TEXT NOT NULL,
    policy_theme_key TEXT NOT NULL,
    subject TEXT NOT NULL,
    predicate_summary TEXT NOT NULL,
    report_period TEXT,
    materiality_level TEXT NOT NULL CHECK (materiality_level IN ('M0', 'M1', 'M2', 'M3', 'M4')),
    rationale_codes_json TEXT NOT NULL,
    gold_status TEXT NOT NULL CHECK (gold_status IN ('GOLD_CONFIRMED', 'GOLD_DISPUTED', 'GOLD_INSUFFICIENT')),
    first_public_at_utc TEXT NOT NULL,
    frozen_at_utc TEXT NOT NULL,
    source_version_ref TEXT NOT NULL,
    matching_criteria_json TEXT NOT NULL,
    allow_downgraded_expression INTEGER NOT NULL CHECK (allow_downgraded_expression IN (0, 1)),
    gold_event_digest TEXT NOT NULL,
    FOREIGN KEY (gold_set_id) REFERENCES iq_gold_sets(gold_set_id)
) STRICT;

CREATE TABLE IF NOT EXISTS iq_gold_labels (
    label_id TEXT PRIMARY KEY,
    gold_event_id TEXT NOT NULL,
    annotator_role TEXT NOT NULL,
    materiality_level TEXT NOT NULL CHECK (materiality_level IN ('M0', 'M1', 'M2', 'M3', 'M4')),
    rationale_codes_json TEXT NOT NULL,
    fact_verdict TEXT NOT NULL CHECK (fact_verdict IN ('GOLD_CONFIRMED', 'GOLD_DISPUTED', 'GOLD_INSUFFICIENT')),
    user_utility_note TEXT,
    disagreement_flag INTEGER NOT NULL CHECK (disagreement_flag IN (0, 1)),
    created_at_utc TEXT NOT NULL,
    FOREIGN KEY (gold_event_id) REFERENCES iq_gold_events(gold_event_id)
) STRICT;

CREATE TABLE IF NOT EXISTS iq_candidates (
    eval_run_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    event_chain_id TEXT NOT NULL,
    subject TEXT,
    title TEXT NOT NULL,
    source_tier TEXT NOT NULL,
    first_public_at_utc TEXT,
    received_at_utc TEXT,
    scores_6d_json TEXT NOT NULL,
    bucket_score INTEGER NOT NULL,
    decision TEXT NOT NULL,
    filter_reason TEXT,
    has_verified_benchmark INTEGER NOT NULL CHECK (has_verified_benchmark IN (0, 1)),
    benchmark_frozen_at_utc TEXT,
    benchmark_material_deviation INTEGER CHECK (benchmark_material_deviation IN (0, 1)),
    PRIMARY KEY (eval_run_id, event_id),
    FOREIGN KEY (eval_run_id) REFERENCES iq_runs(eval_run_id)
) STRICT;

CREATE TABLE IF NOT EXISTS iq_funnel_steps (
    eval_run_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    step_no INTEGER NOT NULL CHECK (step_no >= 1),
    stage_name TEXT NOT NULL,
    input_status TEXT NOT NULL,
    output_status TEXT NOT NULL,
    reason_code TEXT,
    evidence_state_json TEXT NOT NULL,
    PRIMARY KEY (eval_run_id, event_id, step_no),
    FOREIGN KEY (eval_run_id, event_id) REFERENCES iq_candidates(eval_run_id, event_id)
) STRICT;

CREATE TABLE IF NOT EXISTS iq_atoms (
    atom_id TEXT PRIMARY KEY,
    eval_run_id TEXT NOT NULL,
    semantic_key_digest TEXT NOT NULL,
    subject_id TEXT NOT NULL,
    predicate TEXT NOT NULL,
    object_id TEXT,
    value_exact TEXT,
    unit TEXT,
    period TEXT,
    scope TEXT NOT NULL,
    polarity TEXT NOT NULL,
    modality TEXT NOT NULL,
    time_window TEXT NOT NULL,
    parent_claim_id TEXT,
    extraction_status TEXT NOT NULL CHECK (extraction_status IN ('RESOLVED', 'UNRESOLVED')),
    evidence_refs_json TEXT NOT NULL,
    source_span_ids_json TEXT NOT NULL,
    FOREIGN KEY (eval_run_id) REFERENCES iq_runs(eval_run_id)
) STRICT;

CREATE TABLE IF NOT EXISTS iq_spans (
    span_id TEXT PRIMARY KEY,
    eval_run_id TEXT NOT NULL,
    artifact_id TEXT,
    doc_id TEXT NOT NULL,
    start_offset INTEGER NOT NULL CHECK (start_offset >= 0),
    end_offset INTEGER NOT NULL CHECK (end_offset > start_offset),
    quote TEXT NOT NULL,
    quote_sha256 TEXT NOT NULL,
    relation TEXT NOT NULL CHECK (relation IN ('CLAIM', 'SUPPORT', 'CONTRADICTION', 'CONTEXT')),
    FOREIGN KEY (eval_run_id) REFERENCES iq_runs(eval_run_id),
    FOREIGN KEY (artifact_id) REFERENCES iq_artifacts(artifact_id)
) STRICT;

CREATE TABLE IF NOT EXISTS iq_atom_evidence (
    atom_id TEXT NOT NULL,
    evidence_id TEXT NOT NULL,
    entailment_grade TEXT NOT NULL CHECK (entailment_grade IN ('E0', 'E1', 'E2', 'E3', 'E4', 'EX')),
    contradiction_flag INTEGER NOT NULL CHECK (contradiction_flag IN (0, 1)),
    checker_role TEXT NOT NULL,
    rationale TEXT NOT NULL,
    PRIMARY KEY (atom_id, evidence_id),
    FOREIGN KEY (atom_id) REFERENCES iq_atoms(atom_id)
) STRICT;

CREATE TABLE IF NOT EXISTS iq_event_matches (
    match_id TEXT PRIMARY KEY,
    eval_run_id TEXT NOT NULL,
    gold_event_id TEXT NOT NULL,
    delivered_event_id TEXT,
    delivered_atom_id TEXT,
    match_status TEXT NOT NULL CHECK (match_status IN ('MATCHED_FULL', 'MATCHED_PARTIAL', 'MISSED', 'DISPUTED')),
    reason TEXT NOT NULL,
    arbitration_ref TEXT,
    FOREIGN KEY (eval_run_id) REFERENCES iq_runs(eval_run_id),
    FOREIGN KEY (gold_event_id) REFERENCES iq_gold_events(gold_event_id)
) STRICT;

CREATE TABLE IF NOT EXISTS iq_samples (
    sample_id TEXT PRIMARY KEY,
    eval_run_id TEXT NOT NULL,
    stratum_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    inclusion_prob_exact TEXT NOT NULL,
    prng_seed TEXT NOT NULL,
    selected_flag INTEGER NOT NULL CHECK (selected_flag IN (0, 1)),
    audit_outcome_json TEXT,
    created_at_utc TEXT NOT NULL,
    FOREIGN KEY (eval_run_id) REFERENCES iq_runs(eval_run_id)
) STRICT;

CREATE TABLE IF NOT EXISTS iq_review_pairs (
    pair_id TEXT PRIMARY KEY,
    eval_run_id TEXT NOT NULL,
    claim_id TEXT NOT NULL,
    pre_review_grade TEXT,
    pre_review_statement TEXT,
    trigger_reason TEXT NOT NULL,
    review_verdict TEXT NOT NULL CHECK (review_verdict IN ('KEEP', 'DOWNGRADE', 'DROP', 'DEGRADED_UNREVIEWED', 'DETERMINISTIC_OR_LOW_RISK', 'UNOBSERVABLE')),
    post_review_grade TEXT NOT NULL,
    post_review_statement TEXT NOT NULL,
    delivered_to_user INTEGER NOT NULL CHECK (delivered_to_user IN (0, 1)),
    independent_truth_class TEXT CHECK (independent_truth_class IS NULL OR independent_truth_class IN ('supported_important', 'uncertain_grounded', 'unsupported_extrapolation', 'major_false_claim', 'UNOBSERVABLE')),
    observability_status TEXT NOT NULL CHECK (observability_status IN ('OBSERVABLE', 'UNOBSERVABLE')),
    FOREIGN KEY (eval_run_id) REFERENCES iq_runs(eval_run_id)
) STRICT;

CREATE TABLE IF NOT EXISTS iq_judge_tasks (
    task_id TEXT PRIMARY KEY,
    eval_run_id TEXT NOT NULL,
    dimension TEXT NOT NULL,
    mode TEXT NOT NULL CHECK (mode IN ('absolute', 'pairwise')),
    rubric_version TEXT NOT NULL,
    packet_order TEXT NOT NULL CHECK (packet_order IN ('TARGET', 'AB', 'BA')),
    packet_sha256 TEXT NOT NULL,
    identity_map_encrypted_or_local_json TEXT NOT NULL,
    created_at_utc TEXT NOT NULL,
    FOREIGN KEY (eval_run_id) REFERENCES iq_runs(eval_run_id)
) STRICT;

CREATE TABLE IF NOT EXISTS iq_judge_votes (
    vote_id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL,
    judge_id TEXT NOT NULL,
    judge_role TEXT NOT NULL CHECK (judge_role IN ('J0_DETERMINISTIC_RULE', 'J1_INDEPENDENT_RESEARCH', 'J2_INDEPENDENT_PROSE', 'JH_HUMAN_ARBITER')),
    model_family TEXT NOT NULL,
    receipt_valid INTEGER NOT NULL CHECK (receipt_valid IN (0, 1)),
    rejection_reason TEXT,
    decision_raw TEXT,
    reason_codes_json TEXT NOT NULL,
    spans_json TEXT NOT NULL,
    raw_receipt_sha256 TEXT NOT NULL,
    created_at_utc TEXT NOT NULL,
    UNIQUE (task_id, judge_id),
    FOREIGN KEY (task_id) REFERENCES iq_judge_tasks(task_id)
) STRICT;

CREATE TABLE IF NOT EXISTS iq_adjudications (
    decision_id TEXT PRIMARY KEY,
    eval_run_id TEXT NOT NULL,
    target_kind TEXT NOT NULL,
    target_id TEXT NOT NULL,
    arbiter_role TEXT NOT NULL,
    final_status TEXT NOT NULL,
    rationale TEXT NOT NULL,
    supersedes_decision_id TEXT,
    created_at_utc TEXT NOT NULL,
    decision_digest TEXT NOT NULL,
    FOREIGN KEY (eval_run_id) REFERENCES iq_runs(eval_run_id)
) STRICT;

CREATE TABLE IF NOT EXISTS iq_outcomes (
    outcome_id TEXT PRIMARY KEY,
    eval_run_id TEXT NOT NULL,
    judgment_id TEXT NOT NULL,
    origin_snapshot_id TEXT NOT NULL,
    subject_id TEXT NOT NULL,
    target_type TEXT NOT NULL,
    frozen_condition_json TEXT NOT NULL,
    deadline_utc TEXT NOT NULL,
    frozen_probability_exact TEXT,
    settled_status TEXT NOT NULL CHECK (settled_status IN ('realized', 'invalidated', 'pending', 'expired_insufficient_evidence')),
    auxiliary_flags_json TEXT NOT NULL,
    settled_at_utc TEXT,
    settlement_evidence_digest TEXT,
    FOREIGN KEY (eval_run_id) REFERENCES iq_runs(eval_run_id)
) STRICT;

CREATE TABLE IF NOT EXISTS iq_market_outcomes (
    outcome_id TEXT NOT NULL,
    horizon_days INTEGER NOT NULL CHECK (horizon_days IN (1, 3, 5, 10, 20)),
    benchmark_id TEXT NOT NULL,
    excess_return_exact TEXT,
    mae_exact TEXT,
    confounding_flags_json TEXT NOT NULL,
    suspension_or_limit_flag INTEGER NOT NULL CHECK (suspension_or_limit_flag IN (0, 1)),
    settled_at_utc TEXT NOT NULL,
    PRIMARY KEY (outcome_id, horizon_days, benchmark_id),
    FOREIGN KEY (outcome_id) REFERENCES iq_outcomes(outcome_id)
) STRICT;

CREATE TABLE IF NOT EXISTS iq_failure_causes (
    failure_id TEXT NOT NULL,
    cause_id TEXT NOT NULL,
    eval_run_id TEXT NOT NULL,
    is_primary INTEGER NOT NULL CHECK (is_primary IN (0, 1)),
    cause_bucket TEXT NOT NULL CHECK (cause_bucket IN ('B1_DATA_COVERAGE', 'B2_ADMISSION_SELECTION', 'B3_DISPLAY_POLLUTION', 'B4_RESEARCH_REASONING', 'B5_REVIEW_FAILURE', 'B6_EXTERNAL_UNATTRIBUTABLE', 'EVAL_ERROR', 'RIGHTS_LIMITATION', 'UNRESOLVED')),
    detail_code TEXT NOT NULL,
    evidence_ref TEXT NOT NULL,
    PRIMARY KEY (failure_id, cause_id),
    FOREIGN KEY (eval_run_id) REFERENCES iq_runs(eval_run_id)
) STRICT;

CREATE TABLE IF NOT EXISTS iq_metric_results (
    eval_run_id TEXT NOT NULL,
    metric_id TEXT NOT NULL,
    metric_version TEXT NOT NULL,
    slice_id TEXT NOT NULL,
    numerator_exact TEXT,
    denominator_exact TEXT,
    value_exact TEXT,
    n_eligible INTEGER NOT NULL CHECK (n_eligible >= 0),
    n_evaluated INTEGER NOT NULL CHECK (n_evaluated >= 0),
    n_missing INTEGER NOT NULL CHECK (n_missing >= 0),
    status TEXT NOT NULL CHECK (status IN ('COMPUTED', 'NOT_APPLICABLE', 'INSUFFICIENT_SAMPLE', 'INSUFFICIENT_EVIDENCE', 'UNOBSERVABLE', 'INVALID_INPUT', 'CONFLICT')),
    population_digest TEXT NOT NULL,
    evidence_manifest_digest TEXT NOT NULL,
    calculation_digest TEXT NOT NULL,
    created_at_utc TEXT NOT NULL,
    PRIMARY KEY (eval_run_id, metric_id, metric_version, slice_id),
    CHECK (n_evaluated + n_missing = n_eligible),
    FOREIGN KEY (eval_run_id) REFERENCES iq_runs(eval_run_id)
) STRICT;

CREATE TABLE IF NOT EXISTS iq_blind_links (
    link_id TEXT PRIMARY KEY,
    window_id TEXT NOT NULL,
    trade_date TEXT NOT NULL CHECK (length(trade_date) = 10 AND substr(trade_date, 5, 1) = '-' AND substr(trade_date, 8, 1) = '-'),
    eval_run_id TEXT NOT NULL,
    link_version INTEGER NOT NULL CHECK (link_version >= 1),
    supersedes_link_id TEXT UNIQUE,
    pair_cutoff_utc TEXT NOT NULL,
    pair_digest TEXT NOT NULL,
    score_digest TEXT,
    audit_digest TEXT,
    is_unblinded INTEGER NOT NULL CHECK (is_unblinded IN (0, 1)),
    itemized_evidence_digest TEXT NOT NULL,
    linked_at_utc TEXT NOT NULL,
    UNIQUE (window_id, trade_date, eval_run_id, link_version),
    FOREIGN KEY (eval_run_id) REFERENCES iq_runs(eval_run_id),
    FOREIGN KEY (supersedes_link_id) REFERENCES iq_blind_links(link_id)
) STRICT;

CREATE TABLE IF NOT EXISTS iq_promotion_decisions (
    decision_id TEXT PRIMARY KEY,
    candidate_version TEXT NOT NULL,
    baseline_version TEXT NOT NULL,
    ablation_type TEXT NOT NULL CHECK (ablation_type IN ('renderer_ablation', 'review_ablation', 'funnel_ablation', 'acquisition_ablation')),
    highest_gate_evaluated TEXT NOT NULL,
    verdict TEXT NOT NULL CHECK (verdict IN ('PASS', 'BLOCK', 'INSUFFICIENT_POWER', 'PENDING', 'INDETERMINATE')),
    hard_veto_reasons_json TEXT NOT NULL,
    sample_eligibility_json TEXT NOT NULL,
    evidence_bundle_digest TEXT NOT NULL,
    created_at_utc TEXT NOT NULL,
    decision_digest TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS iq_seals (
    sequence_no INTEGER PRIMARY KEY CHECK (sequence_no >= 1),
    schema_version INTEGER NOT NULL CHECK (schema_version >= 1),
    prev_seal_hash TEXT NOT NULL,
    input_digest TEXT NOT NULL,
    output_digest TEXT NOT NULL,
    actor TEXT NOT NULL,
    created_at_utc TEXT NOT NULL,
    supersedes_seal_hash TEXT,
    target_table TEXT NOT NULL DEFAULT '',
    target_pk TEXT NOT NULL DEFAULT '',
    seal_hash TEXT NOT NULL UNIQUE
) STRICT;

CREATE UNIQUE INDEX IF NOT EXISTS idx_iq_seals_target_unique
ON iq_seals (target_table, target_pk)
WHERE target_table != '';

-- Full immutability triggers (BEFORE UPDATE + BEFORE DELETE block UPDATE, DELETE, AND INSERT OR REPLACE!)
CREATE TRIGGER IF NOT EXISTS trg_iq_seals_no_update BEFORE UPDATE ON iq_seals
BEGIN SELECT RAISE(ABORT, 'iqes_append_only_seal_update_forbidden'); END;
CREATE TRIGGER IF NOT EXISTS trg_iq_seals_no_delete BEFORE DELETE ON iq_seals
BEGIN SELECT RAISE(ABORT, 'iqes_append_only_seal_delete_forbidden'); END;

CREATE TRIGGER IF NOT EXISTS trg_iq_runs_no_update BEFORE UPDATE ON iq_runs
BEGIN SELECT RAISE(ABORT, 'iqes_append_only_run_update_forbidden'); END;
CREATE TRIGGER IF NOT EXISTS trg_iq_runs_no_delete BEFORE DELETE ON iq_runs
BEGIN SELECT RAISE(ABORT, 'iqes_append_only_run_delete_forbidden'); END;

CREATE TRIGGER IF NOT EXISTS trg_iq_artifacts_no_update BEFORE UPDATE ON iq_artifacts
BEGIN SELECT RAISE(ABORT, 'iqes_artifact_update_forbidden'); END;
CREATE TRIGGER IF NOT EXISTS trg_iq_artifacts_no_delete BEFORE DELETE ON iq_artifacts
BEGIN SELECT RAISE(ABORT, 'iqes_artifact_delete_forbidden'); END;

CREATE TRIGGER IF NOT EXISTS trg_iq_gold_sets_no_update BEFORE UPDATE ON iq_gold_sets
BEGIN SELECT RAISE(ABORT, 'iqes_gold_set_update_forbidden'); END;
CREATE TRIGGER IF NOT EXISTS trg_iq_gold_sets_no_delete BEFORE DELETE ON iq_gold_sets
BEGIN SELECT RAISE(ABORT, 'iqes_gold_set_delete_forbidden'); END;

CREATE TRIGGER IF NOT EXISTS trg_iq_gold_events_no_update BEFORE UPDATE ON iq_gold_events
BEGIN SELECT RAISE(ABORT, 'iqes_gold_event_update_forbidden'); END;
CREATE TRIGGER IF NOT EXISTS trg_iq_gold_events_no_delete BEFORE DELETE ON iq_gold_events
BEGIN SELECT RAISE(ABORT, 'iqes_gold_event_delete_forbidden'); END;

CREATE TRIGGER IF NOT EXISTS trg_iq_metric_results_no_update BEFORE UPDATE ON iq_metric_results
BEGIN SELECT RAISE(ABORT, 'iqes_metric_result_immutable_use_new_run_or_supersedes'); END;
CREATE TRIGGER IF NOT EXISTS trg_iq_metric_results_no_delete BEFORE DELETE ON iq_metric_results
BEGIN SELECT RAISE(ABORT, 'iqes_metric_result_delete_forbidden'); END;

CREATE TRIGGER IF NOT EXISTS trg_iq_judge_tasks_no_update BEFORE UPDATE ON iq_judge_tasks
BEGIN SELECT RAISE(ABORT, 'iqes_judge_task_update_forbidden'); END;
CREATE TRIGGER IF NOT EXISTS trg_iq_judge_tasks_no_delete BEFORE DELETE ON iq_judge_tasks
BEGIN SELECT RAISE(ABORT, 'iqes_judge_task_delete_forbidden'); END;

CREATE TRIGGER IF NOT EXISTS trg_iq_judge_votes_no_update BEFORE UPDATE ON iq_judge_votes
BEGIN SELECT RAISE(ABORT, 'iqes_judge_vote_immutable'); END;
CREATE TRIGGER IF NOT EXISTS trg_iq_judge_votes_no_delete BEFORE DELETE ON iq_judge_votes
BEGIN SELECT RAISE(ABORT, 'iqes_judge_vote_delete_forbidden'); END;

CREATE TRIGGER IF NOT EXISTS trg_iq_blind_links_no_update BEFORE UPDATE ON iq_blind_links
BEGIN SELECT RAISE(ABORT, 'iqes_blind_link_update_forbidden'); END;
CREATE TRIGGER IF NOT EXISTS trg_iq_blind_links_no_delete BEFORE DELETE ON iq_blind_links
BEGIN SELECT RAISE(ABORT, 'iqes_blind_link_delete_forbidden'); END;
"""


def assert_forward_stats_eligible(
    *,
    record_kind: str,
    replay_tag: str,
    eligible_for_forward_stats: bool,
) -> None:
    """Enforce strict forward-research eligibility: ONLY formal + point_in_time + eligible_for_forward_stats=True."""
    if type(eligible_for_forward_stats) is not bool:
        raise Invalid("iqes_forward_eligible_flag_must_be_bool")
    if record_kind != "formal":
        raise Invalid(f"iqes_forward_stats_forbids_record_kind:{record_kind}")
    if replay_tag != "point_in_time":
        raise Invalid(f"iqes_forward_stats_forbids_replay_tag:{replay_tag}")
    if not eligible_for_forward_stats:
        raise Invalid("iqes_forward_stats_source_not_eligible")


def _metric_pk_str(eval_run_id: str, metric_id: str, metric_version: str, slice_id: str) -> str:
    return canonical_json_str([eval_run_id, metric_id, metric_version, slice_id])


SHANGHAI_TZ = timezone(timedelta(hours=8))


def normalize_iso_trade_date(val: Any) -> str:
    """P1-08: Enforce strict canonical YYYY-MM-DD calendar date format (blocks 20261229 split-bypass)."""
    if type(val) is not str or len(val) != 10 or val[4] != "-" or val[7] != "-":
        raise Invalid(f"iqes_invalid_iso_trade_date:{val!r}")
    try:
        parsed = date.fromisoformat(val)
    except ValueError:
        raise Invalid(f"iqes_invalid_iso_trade_date:{val!r}") from None
    if parsed.isoformat() != val:
        raise Invalid(f"iqes_invalid_iso_trade_date:{val!r}")
    return val


def trade_date_end_utc_dt(trade_date: str) -> datetime:
    """P1-07: Exact UTC upper bound for calendar day `trade_date` in Asia/Shanghai (23:59:59.999999+08:00)."""
    td = normalize_iso_trade_date(trade_date)
    d = date.fromisoformat(td)
    return datetime(d.year, d.month, d.day, 23, 59, 59, 999999, tzinfo=SHANGHAI_TZ).astimezone(timezone.utc)


def _validate_metric_conservation(
    *,
    contract: V4IQESContract,
    metric_id: str,
    metric_version: str,
    status: str,
    n_eligible: int,
    n_evaluated: int,
    n_missing: int,
    numerator_exact: str | None,
    denominator_exact: str | None,
    value_exact: str | None,
) -> tuple[str | None, str | None, str | None]:
    """P1-10: Enforce MQ02 exact count conservation, contract spec binding & anti-shrinking denominator rules."""
    if status not in ALLOWED_METRIC_STATUSES:
        raise Invalid(f"iqes_invalid_metric_status:{status}")
    for fname, cval in (("n_eligible", n_eligible), ("n_evaluated", n_evaluated), ("n_missing", n_missing)):
        if type(cval) is not int or cval < 0:
            raise Invalid(f"iqes_mq02_invalid_metric_count:{fname}:{cval!r}")
    if n_evaluated + n_missing != n_eligible:
        raise Invalid(f"iqes_mq02_count_conservation_broken:{n_evaluated}+{n_missing}!={n_eligible}")

    spec = contract.metrics_by_id.get(metric_id)
    if spec is None or spec.metric_version != metric_version:
        raise Invalid(f"iqes_unknown_or_mismatched_metric_spec:{metric_id}:{metric_version}")

    if status == "COMPUTED":
        if n_eligible <= 0 or n_evaluated < spec.minimum_sample_size:
            raise Invalid(
                f"iqes_mq02_computed_metric_insufficient_evaluated:eval={n_evaluated}:min={spec.minimum_sample_size}"
            )
        if numerator_exact is None or denominator_exact is None or value_exact is None:
            raise Invalid("iqes_mq02_computed_metric_missing_exact_values")
        num_f = parse_exact_fraction(numerator_exact, field_name="numerator_exact")
        den_f = parse_exact_fraction(denominator_exact, field_name="denominator_exact")
        val_f = parse_exact_fraction(value_exact, field_name="value_exact")
        if den_f <= 0:
            raise Invalid("iqes_mq02_computed_metric_non_positive_denominator")
        if num_f / den_f != val_f:
            raise Invalid(f"iqes_mq02_fraction_mismatch:{num_f}/{den_f}!={val_f}")

        # P1-10 & R3-P2-02: Contract denominator & integer-count conservation across ALL metric shapes!
        num_rule = spec.numerator_rule.strip()
        den_rule = spec.denominator_rule.strip()
        if num_rule.startswith("count(") and num_f.denominator != 1:
            raise Invalid(f"iqes_mq02_count_numerator_must_be_integer:metric={metric_id}:num={num_f}")
        if num_rule.startswith("100 * count("):
            if num_f < 0 or num_f.denominator != 1 or (num_f.numerator % 100 != 0):
                raise Invalid(f"iqes_mq02_scaled_count_numerator_invalid:metric={metric_id}:num={num_f}")
            if den_rule == "effective_prose_chars" and (den_f.denominator != 1 or den_f <= 0):
                raise Invalid(f"iqes_mq02_prose_chars_denominator_must_be_positive_int:den={den_f}")

        requires_full_unshrunk_denominator = (
            den_rule == "count(G_t)"
            or spec.missing_policy in ("UNRESOLVED_counted_in_denominator", "missing_first_public_utc_fails_closed")
            or (spec.decision_role == "hard_veto" and den_rule.startswith("count("))
        )
        if den_rule == "1":
            if den_f != Fraction(1, 1):
                raise Invalid(f"iqes_mq02_unit_denominator_mismatch:metric={metric_id}:den={den_f}")
        elif requires_full_unshrunk_denominator:
            if n_missing != 0 or den_f != Fraction(n_eligible, 1):
                raise Invalid(
                    f"iqes_mq02_full_denominator_shrunk:metric={metric_id}:den={den_f}:n_eligible={n_eligible}:n_missing={n_missing}"
                )
            if not (Fraction(0, 1) <= num_f <= den_f):
                raise Invalid(f"iqes_mq02_count_numerator_out_of_bounds:{num_f}/{den_f}")
        elif den_rule.startswith("count("):
            if den_f.denominator != 1 or den_f != Fraction(n_evaluated, 1):
                raise Invalid(
                    f"iqes_mq02_count_denominator_mismatch:metric={metric_id}:den={den_f}:n_evaluated={n_evaluated}"
                )
            if not (Fraction(0, 1) <= num_f <= den_f):
                raise Invalid(f"iqes_mq02_count_numerator_out_of_bounds:{num_f}/{den_f}")
        elif den_rule.startswith("min(K,"):
            if den_f.denominator != 1 or not (Fraction(1, 1) <= den_f <= Fraction(n_evaluated, 1)):
                raise Invalid(f"iqes_mq02_topk_denominator_invalid:den={den_f}:n_evaluated={n_evaluated}")
            if not (Fraction(0, 1) <= num_f <= den_f):
                raise Invalid(f"iqes_mq02_topk_numerator_out_of_bounds:{num_f}/{den_f}")

        return (
            format_exact_fraction(num_f),
            format_exact_fraction(den_f),
            format_exact_fraction(val_f),
        )

    # R3-P2-02 & R4-P2-02: Non-COMPUTED statuses CANNOT store contradictory OR domain-invalid exact values (e.g. AFD 1/200 or den<0)!
    num_f_opt = parse_exact_fraction(numerator_exact, field_name="numerator_exact") if numerator_exact is not None else None
    den_f_opt = parse_exact_fraction(denominator_exact, field_name="denominator_exact") if denominator_exact is not None else None
    val_f_opt = parse_exact_fraction(value_exact, field_name="value_exact") if value_exact is not None else None
    if val_f_opt is not None:
        if num_f_opt is None or den_f_opt is None or den_f_opt <= 0:
            raise Invalid(f"iqes_mq02_non_computed_value_requires_valid_positive_denominator:{status}")
        if num_f_opt / den_f_opt != val_f_opt:
            raise Invalid(f"iqes_mq02_non_computed_contradictory_fraction:{num_f_opt}/{den_f_opt}!={val_f_opt}")
    elif (num_f_opt is not None) != (den_f_opt is not None):
        raise Invalid(f"iqes_mq02_non_computed_partial_fraction_forbidden:{status}")
    if num_f_opt is not None and den_f_opt is not None:
        if den_f_opt < 0:
            raise Invalid(f"iqes_mq02_non_computed_negative_denominator:{den_f_opt}")
        num_rule_nc = spec.numerator_rule.strip()
        den_rule_nc = spec.denominator_rule.strip()
        if num_rule_nc.startswith("count(") and (num_f_opt < 0 or num_f_opt.denominator != 1):
            raise Invalid(f"iqes_mq02_non_computed_count_numerator_invalid:{metric_id}:{num_f_opt}")
        if num_rule_nc.startswith("100 * count("):
            if num_f_opt < 0 or num_f_opt.denominator != 1 or (num_f_opt.numerator % 100 != 0):
                raise Invalid(f"iqes_mq02_non_computed_scaled_count_numerator_invalid:{metric_id}:{num_f_opt}")
            if den_rule_nc == "effective_prose_chars" and (den_f_opt.denominator != 1 or den_f_opt < 0):
                raise Invalid(f"iqes_mq02_non_computed_prose_chars_denominator_invalid:{den_f_opt}")
    return (
        format_exact_fraction(num_f_opt) if num_f_opt is not None else None,
        format_exact_fraction(den_f_opt) if den_f_opt is not None else None,
        format_exact_fraction(val_f_opt) if val_f_opt is not None else None,
    )


def _estimate_write_bytes(*parts: Any) -> int:
    """R3-P2-03: Conservative byte estimate covering ALL variable-length serialized fields + index/WAL amplification."""
    return (len(canonical_json_str(list(parts)).encode("utf-8")) + 1024) * 2


class V4IQESStore:
    """Isolated 23-table STRICT SQLite WAL evidence ledger for IQES V1.0."""

    def __init__(
        self,
        v4_data_dir: str | Path | None = None,
        *,
        v3_data_dir: str | Path | None = None,
        iqes_data_dir: str | Path | None = None,
        contract: V4IQESContract | None = None,
        max_db_bytes: int = MAX_IQES_DB_BYTES,
        readonly: bool = False,
    ) -> None:
        self.contract = contract if contract is not None else load_v4_iqes_contract()
        self.paths: IQESPaths = iqes_paths(v4_data_dir, v3_data_dir=v3_data_dir, iqes_data_dir=iqes_data_dir)
        self.max_db_bytes = int(max_db_bytes)
        if self.max_db_bytes < 512 * 1024 or self.max_db_bytes > MAX_IQES_DB_BYTES:
            raise Invalid(f"iqes_invalid_max_db_bytes:{self.max_db_bytes}")
        self.readonly = bool(readonly)
        self.db_path = self.paths.db_path
        self.lock_path = self.paths.lock_path
        self.db: sqlite3.Connection | None = None
        self._ro_temp_dir: Path | None = None

        if self.readonly:
            if self.db_path.exists() or self.db_path.is_symlink():
                self.db, self._ro_temp_dir = open_sqlite_zero_sidecar_readonly(
                    self.db_path,
                    allowed_root=self.paths.iqes_root,
                )
            return

        ensure_iqes_layout(self.paths)
        # P1-01: Verify DB file, sidecars & lock file are safe regular files inside iqes_root BEFORE opening SQLite!
        assert_safe_sqlite_file_targets(self.paths.iqes_root, self.db_path, self.lock_path)
        self._enforce_db_size_budget()
        self.db = sqlite3.connect(str(self.db_path), isolation_level=None)
        self.db.row_factory = sqlite3.Row
        max_pages = max(16, self.max_db_bytes // SQLITE_PAGE_SIZE)
        try:
            with advisory_file_lock(self.lock_path):
                self.db.execute(f"PRAGMA page_size = {SQLITE_PAGE_SIZE};")
                self.db.execute(f"PRAGMA max_page_count = {max_pages};")
                self.db.execute("PRAGMA journal_mode = WAL;")
                self.db.execute("PRAGMA synchronous = NORMAL;")
                self.db.execute("PRAGMA foreign_keys = ON;")
                self.db.execute("PRAGMA recursive_triggers = ON;")
                self.db.executescript(_IQES_SCHEMA_SQL)
        except Exception:
            self.close()
            raise

    @classmethod
    def open_readonly(
        cls,
        v4_data_dir: str | Path | None = None,
        *,
        v3_data_dir: str | Path | None = None,
        iqes_data_dir: str | Path | None = None,
        contract: V4IQESContract | None = None,
    ) -> "V4IQESStore":
        """Open IQES DB strictly read-only with guaranteed zero writes/sidecars in source directory."""
        return cls(
            v4_data_dir=v4_data_dir,
            v3_data_dir=v3_data_dir,
            iqes_data_dir=iqes_data_dir,
            contract=contract,
            readonly=True,
        )

    def close(self) -> None:
        if self.db is not None:
            self.db.close()
            self.db = None
        if self._ro_temp_dir is not None:
            shutil.rmtree(self._ro_temp_dir, ignore_errors=True)
            self._ro_temp_dir = None

    def __enter__(self) -> "V4IQESStore":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def total_storage_bytes(self) -> int:
        """P2-3: Measure total physical storage bytes across main DB + WAL + SHM sidecars."""
        total = 0
        for p in (self.db_path, Path(str(self.db_path) + "-wal"), Path(str(self.db_path) + "-shm")):
            if p.exists() and p.is_file():
                total += p.stat().st_size
        return total

    def _enforce_db_size_budget(self, *, additional_estimate_bytes: int = 0) -> None:
        if self.total_storage_bytes() + max(0, int(additional_estimate_bytes)) >= self.max_db_bytes:
            raise Invalid("iqes_db_capacity_limit_reached_refuse_write")

    def _require_writable(self) -> sqlite3.Connection:
        if self.readonly or self.db is None:
            raise Invalid("iqes_store_is_readonly")
        assert_safe_sqlite_file_targets(self.paths.iqes_root, self.db_path, self.lock_path)
        self._enforce_db_size_budget()
        return self.db

    def _require_readable(self) -> sqlite3.Connection:
        if self.db is None:
            raise Invalid("iqes_store_empty_readonly")
        return self.db

    @contextmanager
    def _atomic_write(self, *, additional_estimate_bytes: int = 0) -> Iterator[sqlite3.Connection]:
        """P1-03: Serialized BEGIN IMMEDIATE transaction that ALWAYS rolls back on ANY exception (including Invalid)."""
        conn = self._require_writable()
        self._enforce_db_size_budget(additional_estimate_bytes=additional_estimate_bytes)
        with advisory_file_lock(self.lock_path):
            assert_safe_sqlite_file_targets(self.paths.iqes_root, self.db_path, self.lock_path)
            self._enforce_db_size_budget(additional_estimate_bytes=additional_estimate_bytes)
            conn.execute("BEGIN IMMEDIATE;")
            try:
                yield conn
                conn.execute("COMMIT;")
            except sqlite3.OperationalError as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                if "database or disk is full" in str(exc).lower():
                    raise Invalid("iqes_db_capacity_limit_reached_refuse_write") from None
                raise
            except BaseException:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise

    def list_tables(self) -> list[str]:
        if self.db is None:
            return []
        rows = self.db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        ).fetchall()
        return [str(r["name"]) for r in rows]

    def _check_run_cross_split_leakage_locked(
        self,
        conn: sqlite3.Connection,
        *,
        corpus_split: str,
        source_run_id: str,
        input_root_digest: str,
        trade_date: str,
    ) -> None:
        """P1-08: Inside serialized transaction, forbid cross-split run duplication & protected-split date overlap."""
        dup_src = conn.execute(
            "SELECT eval_run_id, corpus_split FROM iq_runs WHERE source_run_id = ? AND corpus_split != ? LIMIT 1",
            (source_run_id, corpus_split),
        ).fetchone()
        if dup_src is not None:
            raise Invalid(
                f"iqes_mq01_cross_split_run_leakage:source_run_id={source_run_id}:new={corpus_split}:existing={dup_src['corpus_split']}"
            )
        dup_root = conn.execute(
            "SELECT eval_run_id, corpus_split FROM iq_runs WHERE input_root_digest = ? AND corpus_split != ? LIMIT 1",
            (input_root_digest, corpus_split),
        ).fetchone()
        if dup_root is not None:
            raise Invalid(
                f"iqes_mq01_cross_split_run_leakage:input_root_digest:new={corpus_split}:existing={dup_root['corpus_split']}"
            )
        protected = ("sealed_holdout", "prospective")
        if corpus_split in protected:
            clash_run = conn.execute(
                "SELECT eval_run_id, corpus_split FROM iq_runs WHERE trade_date = ? AND corpus_split != ? LIMIT 1",
                (trade_date, corpus_split),
            ).fetchone()
            if clash_run is not None:
                raise Invalid(
                    f"iqes_mq01_cross_split_date_leakage:trade_date={trade_date}:new={corpus_split}:existing={clash_run['corpus_split']}"
                )
            clash_gold = conn.execute(
                "SELECT gold_set_id, corpus_split FROM iq_gold_sets WHERE trade_date = ? AND corpus_split != ? LIMIT 1",
                (trade_date, corpus_split),
            ).fetchone()
            if clash_gold is not None:
                raise Invalid(
                    f"iqes_mq01_cross_split_date_leakage:trade_date={trade_date}:new={corpus_split}:existing_gold={clash_gold['corpus_split']}"
                )
        else:
            clash_prot_run = conn.execute(
                "SELECT eval_run_id, corpus_split FROM iq_runs WHERE trade_date = ? AND corpus_split IN ('sealed_holdout', 'prospective') LIMIT 1",
                (trade_date,),
            ).fetchone()
            if clash_prot_run is not None:
                raise Invalid(
                    f"iqes_mq01_cross_split_date_leakage:trade_date={trade_date}:new={corpus_split}:existing={clash_prot_run['corpus_split']}"
                )
            clash_prot_gold = conn.execute(
                "SELECT gold_set_id, corpus_split FROM iq_gold_sets WHERE trade_date = ? AND corpus_split IN ('sealed_holdout', 'prospective') LIMIT 1",
                (trade_date,),
            ).fetchone()
            if clash_prot_gold is not None:
                raise Invalid(
                    f"iqes_mq01_cross_split_date_leakage:trade_date={trade_date}:new={corpus_split}:existing_gold={clash_prot_gold['corpus_split']}"
                )

    def _insert_eval_run_locked(
        self,
        conn: sqlite3.Connection,
        *,
        eval_run_id: str,
        v4_contract_fingerprint: str,
        run_kind: str,
        corpus_split: str,
        source_record_kind: str,
        source_replay_tag: str,
        eligible_for_forward_stats: bool,
        source_run_id: str,
        trade_date: str,
        as_of_utc: str,
        config: Mapping[str, Any],
        input_root_digest: str,
        created_at_utc: str,
        actor: str,
    ) -> tuple[dict[str, Any], str, SealEntry]:
        if corpus_split not in ALLOWED_CORPUS_SPLITS:
            raise Invalid(f"iqes_invalid_corpus_split:{corpus_split}")
        td_norm = normalize_iso_trade_date(trade_date)
        if type(eligible_for_forward_stats) is not bool:
            raise Invalid("iqes_eligible_for_forward_stats_must_be_bool")
        if run_kind in ("formal_audit", "prospective_eval") or corpus_split == "prospective":
            assert_forward_stats_eligible(
                record_kind=source_record_kind,
                replay_tag=source_replay_tag,
                eligible_for_forward_stats=eligible_for_forward_stats,
            )
        if eligible_for_forward_stats and (source_record_kind != "formal" or source_replay_tag != "point_in_time"):
            raise Invalid("iqes_backfill_or_non_formal_cannot_claim_forward_eligible")

        self._check_run_cross_split_leakage_locked(
            conn,
            corpus_split=corpus_split,
            source_run_id=source_run_id,
            input_root_digest=input_root_digest,
            trade_date=td_norm,
        )

        as_of_norm = normalize_utc_key(as_of_utc)
        as_of_dt = instant(as_of_norm)
        # P1-07: If gold events for this trade_date already exist, none may have first_public_at_utc > run.as_of_utc!
        late_gold = conn.execute(
            "SELECT gold_event_id, first_public_at_utc FROM iq_gold_events WHERE trade_date = ?",
            (td_norm,),
        ).fetchall()
        for lg in late_gold:
            if instant(str(lg["first_public_at_utc"])) > as_of_dt:
                raise Invalid(
                    f"iqes_mq01_existing_gold_event_after_run_cutoff:{lg['gold_event_id']}:{lg['first_public_at_utc']}>{as_of_norm}"
                )

        created_norm = normalize_utc_key(created_at_utc)
        cfg_json = canonical_json_str(dict(config))
        row_obj = {
            "eval_run_id": eval_run_id,
            "iqes_version": self.contract.contract_version,
            "iqes_contract_fingerprint": self.contract.fingerprint,
            "v4_contract_fingerprint": v4_contract_fingerprint,
            "run_kind": run_kind,
            "corpus_split": corpus_split,
            "source_record_kind": source_record_kind,
            "source_replay_tag": source_replay_tag,
            "eligible_for_forward_stats": int(eligible_for_forward_stats),
            "source_run_id": source_run_id,
            "trade_date": td_norm,
            "as_of_utc": as_of_norm,
            "config_json": cfg_json,
            "input_root_digest": input_root_digest,
            "created_at_utc": created_norm,
        }
        out_digest = sha256_canonical_json(row_obj)
        conn.execute(
            """
            INSERT INTO iq_runs (
                eval_run_id, iqes_version, iqes_contract_fingerprint, v4_contract_fingerprint,
                run_kind, corpus_split, source_record_kind, source_replay_tag,
                eligible_for_forward_stats, source_run_id, trade_date, as_of_utc,
                config_json, input_root_digest, created_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            tuple(row_obj.values()),
        )
        seal = self._append_seal_locked(
            conn,
            input_digest=input_root_digest,
            output_digest=out_digest,
            actor=actor,
            created_at_utc=created_norm,
            target_table="iq_runs",
            target_pk=eval_run_id,
        )
        return row_obj, out_digest, seal

    def _insert_artifact_locked(
        self,
        conn: sqlite3.Connection,
        *,
        artifact_id: str,
        eval_run_id: str,
        artifact_role: str,
        relative_name: str,
        byte_size: int,
        content_sha256: str,
        source_published_at_utc: str | None,
        source_received_at_utc: str | None,
        license_summary: Mapping[str, Any],
        created_at_utc: str,
        actor: str = "iqes_artifact_registrar",
    ) -> SealEntry:
        pub_n = normalize_utc_key(source_published_at_utc) if source_published_at_utc else None
        rec_n = normalize_utc_key(source_received_at_utc) if source_received_at_utc else None
        created_n = normalize_utc_key(created_at_utc)
        row_obj = {
            "artifact_id": artifact_id,
            "eval_run_id": eval_run_id,
            "artifact_role": artifact_role,
            "relative_name": relative_name,
            "byte_size": int(byte_size),
            "content_sha256": content_sha256,
            "source_published_at_utc": pub_n,
            "source_received_at_utc": rec_n,
            "license_summary_json": canonical_json_str(dict(license_summary)),
            "created_at_utc": created_n,
        }
        conn.execute(
            """
            INSERT INTO iq_artifacts (
                artifact_id, eval_run_id, artifact_role, relative_name, byte_size,
                content_sha256, source_published_at_utc, source_received_at_utc,
                license_summary_json, created_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            tuple(row_obj.values()),
        )
        return self._append_seal_locked(
            conn,
            input_digest=content_sha256,
            output_digest=sha256_canonical_json(row_obj),
            actor=actor,
            created_at_utc=created_n,
            target_table="iq_artifacts",
            target_pk=artifact_id,
        )

    def register_eval_run(
        self,
        *,
        eval_run_id: str,
        v4_contract_fingerprint: str,
        run_kind: str,
        corpus_split: str,
        source_record_kind: str,
        source_replay_tag: str,
        eligible_for_forward_stats: bool,
        source_run_id: str,
        trade_date: str,
        as_of_utc: str,
        config: Mapping[str, Any],
        input_root_digest: str,
        created_at_utc: str,
        actor: str = "iqes_system",
    ) -> dict[str, Any]:
        """Register an offline/non-prospective IQES run (R3-P1-02: formal/prospective MUST use register_eval_run_with_artifacts!)."""
        if run_kind in ("formal_audit", "prospective_eval") or corpus_split == "prospective":
            raise Invalid("iqes_formal_or_prospective_run_requires_complete_published_artifacts")
        est_bytes = _estimate_write_bytes(
            eval_run_id, v4_contract_fingerprint, run_kind, corpus_split,
            source_record_kind, source_replay_tag, source_run_id, trade_date,
            as_of_utc, dict(config), input_root_digest, created_at_utc, actor,
        )
        with self._atomic_write(additional_estimate_bytes=est_bytes) as conn:
            try:
                _, out_digest, seal = self._insert_eval_run_locked(
                    conn,
                    eval_run_id=eval_run_id,
                    v4_contract_fingerprint=v4_contract_fingerprint,
                    run_kind=run_kind,
                    corpus_split=corpus_split,
                    source_record_kind=source_record_kind,
                    source_replay_tag=source_replay_tag,
                    eligible_for_forward_stats=eligible_for_forward_stats,
                    source_run_id=source_run_id,
                    trade_date=trade_date,
                    as_of_utc=as_of_utc,
                    config=config,
                    input_root_digest=input_root_digest,
                    created_at_utc=created_at_utc,
                    actor=actor,
                )
            except sqlite3.IntegrityError as exc:
                raise Invalid(f"iqes_register_run_integrity_error:{exc}") from None
        return {"eval_run_id": eval_run_id, "output_digest": out_digest, "seal": seal}

    def register_eval_run_with_artifacts(
        self,
        *,
        eval_run_id: str,
        v4_contract_fingerprint: str,
        run_kind: str,
        corpus_split: str,
        source_record_kind: str,
        source_replay_tag: str,
        eligible_for_forward_stats: bool,
        source_run_id: str,
        trade_date: str,
        as_of_utc: str,
        config: Mapping[str, Any],
        input_root_digest: str,
        artifacts: Sequence[Mapping[str, Any]],
        created_at_utc: str,
        actor: str = "iqes_observer",
    ) -> dict[str, Any]:
        """P1-04 & R3-P1-02: Atomically materialize & register run + complete 6-artifact published set in ONE transaction."""
        # Materialize single-use iterators/generators immediately so validation & insertion consume the exact same list!
        artifacts_list = [dict(a) for a in artifacts]
        if not artifacts_list:
            raise Invalid("iqes_register_bundle_empty_artifacts_forbidden")
        rel_names = [str(a.get("relative_name") or "") for a in artifacts_list]
        if len(rel_names) != len(EXPECTED_PUBLISHED_ARTIFACTS) or set(rel_names) != set(EXPECTED_PUBLISHED_ARTIFACTS):
            raise Invalid(
                f"iqes_register_bundle_incomplete_published_artifacts:got={sorted(rel_names)}:expected={sorted(EXPECTED_PUBLISHED_ARTIFACTS)}"
            )
        # R4-P2-03: Account for ALL (1 + len(artifacts_list)) seal rows' repeated `actor` & seal overhead bytes!
        seal_count = 1 + len(artifacts_list)
        est_bytes = (
            _estimate_write_bytes(
                eval_run_id, v4_contract_fingerprint, run_kind, corpus_split,
                source_run_id, trade_date, as_of_utc, dict(config), input_root_digest,
                artifacts_list, created_at_utc,
            )
            + seal_count * (len(actor.encode("utf-8")) + 512) * 2
        )
        with self._atomic_write(additional_estimate_bytes=est_bytes) as conn:
            try:
                _, out_digest, run_seal = self._insert_eval_run_locked(
                    conn,
                    eval_run_id=eval_run_id,
                    v4_contract_fingerprint=v4_contract_fingerprint,
                    run_kind=run_kind,
                    corpus_split=corpus_split,
                    source_record_kind=source_record_kind,
                    source_replay_tag=source_replay_tag,
                    eligible_for_forward_stats=eligible_for_forward_stats,
                    source_run_id=source_run_id,
                    trade_date=trade_date,
                    as_of_utc=as_of_utc,
                    config=config,
                    input_root_digest=input_root_digest,
                    created_at_utc=created_at_utc,
                    actor=actor,
                )
                art_seals: list[SealEntry] = []
                for art in artifacts_list:
                    art_seals.append(
                        self._insert_artifact_locked(
                            conn,
                            artifact_id=str(art["artifact_id"]),
                            eval_run_id=eval_run_id,
                            artifact_role=str(art["artifact_role"]),
                            relative_name=str(art["relative_name"]),
                            byte_size=int(art["byte_size"]),
                            content_sha256=str(art["content_sha256"]),
                            source_published_at_utc=art.get("source_published_at_utc"),
                            source_received_at_utc=art.get("source_received_at_utc"),
                            license_summary=art.get("license_summary") or {},
                            created_at_utc=str(art.get("created_at_utc") or created_at_utc),
                            actor=actor,
                        )
                    )
            except sqlite3.IntegrityError as exc:
                raise Invalid(f"iqes_register_bundle_integrity_error:{exc}") from None
        return {
            "eval_run_id": eval_run_id,
            "output_digest": out_digest,
            "seal": run_seal,
            "artifact_seals": art_seals,
        }

    def record_artifact(
        self,
        *,
        artifact_id: str,
        eval_run_id: str,
        artifact_role: str,
        relative_name: str,
        byte_size: int,
        content_sha256: str,
        source_published_at_utc: str | None,
        source_received_at_utc: str | None,
        license_summary: Mapping[str, Any],
        created_at_utc: str,
        actor: str = "iqes_artifact_registrar",
    ) -> SealEntry:
        est_bytes = _estimate_write_bytes(
            artifact_id, eval_run_id, artifact_role, relative_name,
            content_sha256, source_published_at_utc, source_received_at_utc,
            dict(license_summary), created_at_utc, actor,
        )
        with self._atomic_write(additional_estimate_bytes=est_bytes) as conn:
            try:
                # R4-P1-02: Formal/prospective runs seal ALL 6 published artifacts atomically — forbid post-hoc append!
                run_row = conn.execute(
                    "SELECT run_kind, corpus_split FROM iq_runs WHERE eval_run_id = ?",
                    (eval_run_id,),
                ).fetchone()
                if run_row is None:
                    raise Invalid(f"iqes_record_artifact_unknown_eval_run:{eval_run_id}")
                if str(run_row["run_kind"]) in ("formal_audit", "prospective_eval") or str(run_row["corpus_split"]) == "prospective":
                    raise Invalid(f"iqes_formal_or_prospective_run_artifacts_sealed_immutable:{eval_run_id}")
                return self._insert_artifact_locked(
                    conn,
                    artifact_id=artifact_id,
                    eval_run_id=eval_run_id,
                    artifact_role=artifact_role,
                    relative_name=relative_name,
                    byte_size=byte_size,
                    content_sha256=content_sha256,
                    source_published_at_utc=source_published_at_utc,
                    source_received_at_utc=source_received_at_utc,
                    license_summary=license_summary,
                    created_at_utc=created_at_utc,
                    actor=actor,
                )
            except sqlite3.IntegrityError as exc:
                raise Invalid(f"iqes_record_artifact_integrity_error:{exc}") from None

    def register_gold_set_and_events(
        self,
        *,
        gold_set_id: str,
        corpus_split: str,
        trade_date: str,
        scope_description: str,
        selection_rule: Mapping[str, Any],
        frozen_at_utc: str,
        annotator_mode: str,
        events: Sequence[Mapping[str, Any]],
        cutoff_utc: str | None = None,
        actor: str = "iqes_gold_registrar",
    ) -> dict[str, Any]:
        """Register independent pre-cutoff gold events with atomic cross-split checks & P1-07 trade-date/cutoff upper bounds."""
        if corpus_split not in ALLOWED_CORPUS_SPLITS:
            raise Invalid(f"iqes_invalid_corpus_split:{corpus_split}")
        td_norm = normalize_iso_trade_date(trade_date)
        gs_frozen = normalize_utc_key(frozen_at_utc)
        gs_frozen_dt = instant(gs_frozen)
        day_end_dt = trade_date_end_utc_dt(td_norm)
        explicit_cutoff_dt = instant(normalize_utc_key(cutoff_utc)) if cutoff_utc is not None else None

        normalized_events: list[dict[str, Any]] = []
        seen_ge_ids: set[str] = set()
        for idx, ev in enumerate(events):
            if not isinstance(ev, Mapping):
                raise Invalid(f"iqes_gold_event_not_mapping:{idx}")
            ge_id = str(ev["gold_event_id"])
            if not ge_id or ge_id in seen_ge_ids:
                raise Invalid(f"iqes_gold_event_invalid_or_duplicate_id:{ge_id}")
            seen_ge_ids.add(ge_id)
            chain_id = str(ev["event_chain_id"]).strip()
            comp_key = str(ev["company_key"]).strip()
            theme_key = str(ev["policy_theme_key"]).strip()
            if not chain_id or not comp_key or not theme_key:
                raise Invalid(f"iqes_gold_event_missing_group_keys:{ge_id}")
            mat = str(ev["materiality_level"])
            if mat not in ALLOWED_MATERIALITY_LEVELS:
                raise Invalid(f"iqes_gold_event_invalid_materiality:{mat}")
            rationales = list(ev.get("rationale_codes") or [])
            if mat in ("M3", "M4") and not rationales:
                raise Invalid(f"iqes_gold_event_m3_m4_requires_rationale:{ge_id}")
            g_st = str(ev["gold_status"])
            if g_st not in ALLOWED_GOLD_STATUSES:
                raise Invalid(f"iqes_gold_event_invalid_status:{g_st}")
            first_pub = normalize_utc_key(str(ev["first_public_at_utc"]))
            ev_frozen = normalize_utc_key(str(ev.get("frozen_at_utc") or gs_frozen))
            first_pub_dt = instant(first_pub)
            ev_frozen_dt = instant(ev_frozen)
            # P1-07 & MQ01: Strict temporal ordering AND trade-date/cutoff upper bound (forbids future-day events!)
            if first_pub_dt > ev_frozen_dt:
                raise Invalid(f"iqes_mq01_future_gold_event_timestamp:{ge_id}:{first_pub}>{ev_frozen}")
            if ev_frozen_dt > gs_frozen_dt:
                raise Invalid(f"iqes_mq01_gold_event_frozen_after_set_freeze:{ge_id}:{ev_frozen}>{gs_frozen}")
            if first_pub_dt > gs_frozen_dt:
                raise Invalid(f"iqes_mq01_gold_event_public_after_set_freeze:{ge_id}:{first_pub}>{gs_frozen}")
            if first_pub_dt > day_end_dt:
                raise Invalid(f"iqes_mq01_gold_event_public_after_trade_date:{ge_id}:{first_pub}:trade_date={td_norm}")
            if explicit_cutoff_dt is not None and first_pub_dt > explicit_cutoff_dt:
                raise Invalid(f"iqes_mq01_gold_event_public_after_cutoff:{ge_id}:{first_pub}>{cutoff_utc}")

            ev_row = {
                "gold_event_id": ge_id,
                "gold_set_id": gold_set_id,
                "corpus_split": corpus_split,
                "trade_date": td_norm,
                "event_chain_id": chain_id,
                "company_key": comp_key,
                "policy_theme_key": theme_key,
                "subject": str(ev["subject"]).strip(),
                "predicate_summary": str(ev["predicate_summary"]).strip(),
                "report_period": str(ev["report_period"]).strip() if ev.get("report_period") else None,
                "materiality_level": mat,
                "rationale_codes_json": canonical_json_str(rationales),
                "gold_status": g_st,
                "first_public_at_utc": first_pub,
                "frozen_at_utc": ev_frozen,
                "source_version_ref": str(ev["source_version_ref"]).strip(),
                "matching_criteria_json": canonical_json_str(dict(ev.get("matching_criteria") or {})),
                "allow_downgraded_expression": int(bool(ev.get("allow_downgraded_expression", False))),
            }
            ev_row["gold_event_digest"] = sha256_canonical_json(ev_row)
            normalized_events.append(ev_row)

        normalized_events.sort(key=lambda x: x["gold_event_id"])
        gs_body = {
            "gold_set_id": gold_set_id,
            "corpus_split": corpus_split,
            "trade_date": td_norm,
            "scope_description": scope_description,
            "selection_rule_json": canonical_json_str(dict(selection_rule)),
            "frozen_at_utc": gs_frozen,
            "annotator_mode": annotator_mode,
            "event_digests": [e["gold_event_digest"] for e in normalized_events],
        }
        gs_digest = sha256_canonical_json(gs_body)

        # R4-P2-03: Account for ALL (1 + len(normalized_events)) seal rows' repeated `actor` & seal overhead bytes!
        est_bytes = _estimate_write_bytes(gs_body, normalized_events) + (1 + len(normalized_events)) * (len(actor.encode("utf-8")) + 512) * 2
        # P1-08 & P1-07: Perform ALL cross-split leakage & same-day run cutoff checks INSIDE serialized BEGIN IMMEDIATE!
        with self._atomic_write(additional_estimate_bytes=est_bytes) as conn:
            try:
                is_protected = corpus_split in ("sealed_holdout", "prospective")
                if is_protected:
                    clash_gs = conn.execute(
                        "SELECT gold_set_id, corpus_split FROM iq_gold_sets WHERE trade_date = ? AND corpus_split != ? LIMIT 1",
                        (td_norm, corpus_split),
                    ).fetchone()
                    if clash_gs is not None:
                        raise Invalid(
                            f"iqes_mq01_cross_split_date_leakage:trade_date={td_norm}:new={corpus_split}:existing={clash_gs['corpus_split']}"
                        )
                    clash_run = conn.execute(
                        "SELECT eval_run_id, corpus_split FROM iq_runs WHERE trade_date = ? AND corpus_split != ? LIMIT 1",
                        (td_norm, corpus_split),
                    ).fetchone()
                    if clash_run is not None:
                        raise Invalid(
                            f"iqes_mq01_cross_split_date_leakage:trade_date={td_norm}:new={corpus_split}:existing_run={clash_run['corpus_split']}"
                        )
                else:
                    clash_gs = conn.execute(
                        "SELECT gold_set_id, corpus_split FROM iq_gold_sets WHERE trade_date = ? AND corpus_split IN ('sealed_holdout', 'prospective') LIMIT 1",
                        (td_norm,),
                    ).fetchone()
                    if clash_gs is not None:
                        raise Invalid(
                            f"iqes_mq01_cross_split_date_leakage:trade_date={td_norm}:new={corpus_split}:existing={clash_gs['corpus_split']}"
                        )
                    clash_run = conn.execute(
                        "SELECT eval_run_id, corpus_split FROM iq_runs WHERE trade_date = ? AND corpus_split IN ('sealed_holdout', 'prospective') LIMIT 1",
                        (td_norm,),
                    ).fetchone()
                    if clash_run is not None:
                        raise Invalid(
                            f"iqes_mq01_cross_split_date_leakage:trade_date={td_norm}:new={corpus_split}:existing_run={clash_run['corpus_split']}"
                        )

                # P1-07: Enforce every gold event is public on or before every existing run's as_of_utc for this trade_date!
                same_day_runs = conn.execute(
                    "SELECT eval_run_id, as_of_utc FROM iq_runs WHERE trade_date = ?",
                    (td_norm,),
                ).fetchall()
                for ev_row in normalized_events:
                    ev_pub_dt = instant(str(ev_row["first_public_at_utc"]))
                    for srun in same_day_runs:
                        if ev_pub_dt > instant(str(srun["as_of_utc"])):
                            raise Invalid(
                                f"iqes_mq01_gold_event_public_after_run_cutoff:{ev_row['gold_event_id']}:{ev_row['first_public_at_utc']}>{srun['as_of_utc']}"
                            )

                for ev_row in normalized_events:
                    for col_name in ("event_chain_id", "company_key", "policy_theme_key"):
                        col_val = str(ev_row[col_name])
                        if col_val in ("NONE", "N/A", "MARKET_WIDE"):
                            continue
                        if is_protected:
                            leak = conn.execute(
                                f"SELECT gold_event_id, corpus_split FROM iq_gold_events WHERE {col_name} = ? AND corpus_split != ? LIMIT 1",
                                (col_val, corpus_split),
                            ).fetchone()
                        else:
                            leak = conn.execute(
                                f"SELECT gold_event_id, corpus_split FROM iq_gold_events WHERE {col_name} = ? AND corpus_split IN ('sealed_holdout', 'prospective') LIMIT 1",
                                (col_val,),
                            ).fetchone()
                        if leak is not None:
                            raise Invalid(
                                f"iqes_mq01_cross_split_{col_name}_leakage:{col_val}:new={corpus_split}:existing={leak['corpus_split']}"
                            )

                conn.execute(
                    """
                    INSERT INTO iq_gold_sets (
                        gold_set_id, corpus_split, trade_date, scope_description,
                        selection_rule_json, frozen_at_utc, annotator_mode, gold_set_digest
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        gold_set_id,
                        corpus_split,
                        td_norm,
                        scope_description,
                        gs_body["selection_rule_json"],
                        gs_frozen,
                        annotator_mode,
                        gs_digest,
                    ),
                )
                for ev_row in normalized_events:
                    conn.execute(
                        """
                        INSERT INTO iq_gold_events (
                            gold_event_id, gold_set_id, corpus_split, trade_date,
                            event_chain_id, company_key, policy_theme_key, subject,
                            predicate_summary, report_period, materiality_level,
                            rationale_codes_json, gold_status, first_public_at_utc,
                            frozen_at_utc, source_version_ref, matching_criteria_json,
                            allow_downgraded_expression, gold_event_digest
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        tuple(ev_row.values()),
                    )
                    self._append_seal_locked(
                        conn,
                        input_digest=gs_digest,
                        output_digest=str(ev_row["gold_event_digest"]),
                        actor=actor,
                        created_at_utc=gs_frozen,
                        target_table="iq_gold_events",
                        target_pk=str(ev_row["gold_event_id"]),
                    )
                seal = self._append_seal_locked(
                    conn,
                    input_digest=gs_digest,
                    output_digest=gs_digest,
                    actor=actor,
                    created_at_utc=gs_frozen,
                    target_table="iq_gold_sets",
                    target_pk=gold_set_id,
                )
            except sqlite3.IntegrityError as exc:
                raise Invalid(f"iqes_register_gold_set_integrity_error:{exc}") from None
        return {
            "gold_set_id": gold_set_id,
            "gold_set_digest": gs_digest,
            "event_count": len(normalized_events),
            "seal": seal,
        }

    def record_metric_result(self, result: MetricResult, *, actor: str = "iqes_metric_engine") -> dict[str, Any]:
        """Persist an exact rational/decimal metric result with strict MQ02 count & denominator conservation."""
        num_norm, den_norm, val_norm = _validate_metric_conservation(
            contract=self.contract,
            metric_id=result.metric_id,
            metric_version=result.metric_version,
            status=result.status,
            n_eligible=result.n_eligible,
            n_evaluated=result.n_evaluated,
            n_missing=result.n_missing,
            numerator_exact=result.numerator_exact,
            denominator_exact=result.denominator_exact,
            value_exact=result.value_exact,
        )
        created_norm = normalize_utc_key(result.created_at_utc)
        row_obj = {
            "eval_run_id": result.eval_run_id,
            "metric_id": result.metric_id,
            "metric_version": result.metric_version,
            "slice_id": result.slice_id,
            "numerator_exact": num_norm,
            "denominator_exact": den_norm,
            "value_exact": val_norm,
            "n_eligible": result.n_eligible,
            "n_evaluated": result.n_evaluated,
            "n_missing": result.n_missing,
            "status": result.status,
            "population_digest": result.population_digest,
            "evidence_manifest_digest": result.evidence_manifest_digest,
            "calculation_digest": result.calculation_digest,
            "created_at_utc": created_norm,
        }
        out_digest = sha256_canonical_json(row_obj)
        pk_str = _metric_pk_str(result.eval_run_id, result.metric_id, result.metric_version, result.slice_id)
        est_bytes = _estimate_write_bytes(row_obj, actor, pk_str)
        with self._atomic_write(additional_estimate_bytes=est_bytes) as conn:
            try:
                conn.execute(
                    """
                    INSERT INTO iq_metric_results (
                        eval_run_id, metric_id, metric_version, slice_id,
                        numerator_exact, denominator_exact, value_exact,
                        n_eligible, n_evaluated, n_missing, status,
                        population_digest, evidence_manifest_digest,
                        calculation_digest, created_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    tuple(row_obj.values()),
                )
                seal = self._append_seal_locked(
                    conn,
                    input_digest=result.evidence_manifest_digest,
                    output_digest=out_digest,
                    actor=actor,
                    created_at_utc=created_norm,
                    target_table="iq_metric_results",
                    target_pk=pk_str,
                )
            except sqlite3.IntegrityError as exc:
                raise Invalid(f"iqes_record_metric_integrity_error:{exc}") from None
        return {"metric_id": result.metric_id, "value_exact": val_norm, "status": result.status, "seal": seal}

    def append_seal(
        self,
        *,
        input_digest: str,
        output_digest: str,
        actor: str,
        created_at_utc: str,
        supersedes_seal_hash: str | None = None,
        target_table: str = "",
        target_pk: str = "",
    ) -> SealEntry:
        est_bytes = _estimate_write_bytes(input_digest, output_digest, actor, created_at_utc, supersedes_seal_hash, target_table, target_pk)
        with self._atomic_write(additional_estimate_bytes=est_bytes) as conn:
            return self._append_seal_locked(
                conn,
                input_digest=input_digest,
                output_digest=output_digest,
                actor=actor,
                created_at_utc=created_at_utc,
                supersedes_seal_hash=supersedes_seal_hash,
                target_table=target_table,
                target_pk=target_pk,
            )

    def _append_seal_locked(
        self,
        conn: sqlite3.Connection,
        *,
        input_digest: str,
        output_digest: str,
        actor: str,
        created_at_utc: str,
        supersedes_seal_hash: str | None = None,
        target_table: str = "",
        target_pk: str = "",
    ) -> SealEntry:
        ts = normalize_utc_key(created_at_utc)
        last = conn.execute(
            "SELECT sequence_no, seal_hash, created_at_utc FROM iq_seals ORDER BY sequence_no DESC LIMIT 1"
        ).fetchone()
        if last is None:
            next_seq = 1
            prev_h = GENESIS_SEAL_HASH
        else:
            next_seq = int(last["sequence_no"]) + 1
            prev_h = str(last["seal_hash"])
            if ts < str(last["created_at_utc"]):
                raise Invalid(f"iqes_seal_non_monotonic_timestamp:{ts}<{last['created_at_utc']}")
        if supersedes_seal_hash is not None:
            target = conn.execute(
                "SELECT seal_hash FROM iq_seals WHERE seal_hash = ?",
                (supersedes_seal_hash,),
            ).fetchone()
            if target is None:
                raise Invalid(f"iqes_seal_supersedes_unknown_target:{supersedes_seal_hash}")
            fork = conn.execute(
                "SELECT sequence_no FROM iq_seals WHERE supersedes_seal_hash = ?",
                (supersedes_seal_hash,),
            ).fetchone()
            if fork is not None:
                raise Invalid(f"iqes_seal_supersedes_fork_detected:{supersedes_seal_hash}")

        sh = compute_seal_hash(
            schema_version=1,
            sequence_no=next_seq,
            prev_seal_hash=prev_h,
            input_digest=input_digest,
            output_digest=output_digest,
            actor=actor,
            created_at_utc=ts,
            supersedes_seal_hash=supersedes_seal_hash,
            target_table=target_table,
            target_pk=target_pk,
        )
        conn.execute(
            """
            INSERT INTO iq_seals (
                sequence_no, schema_version, prev_seal_hash, input_digest,
                output_digest, actor, created_at_utc, supersedes_seal_hash,
                target_table, target_pk, seal_hash
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (next_seq, 1, prev_h, input_digest, output_digest, actor, ts, supersedes_seal_hash, target_table, target_pk, sh),
        )
        return SealEntry(
            sequence_no=next_seq,
            schema_version=1,
            prev_seal_hash=prev_h,
            input_digest=input_digest,
            output_digest=output_digest,
            actor=actor,
            created_at_utc=ts,
            seal_hash=sh,
            supersedes_seal_hash=supersedes_seal_hash,
            target_table=target_table,
            target_pk=target_pk,
        )

    def load_seals(self) -> list[SealEntry]:
        if self.db is None:
            return []
        rows = self.db.execute(
            """
            SELECT sequence_no, schema_version, prev_seal_hash, input_digest,
                   output_digest, actor, created_at_utc, supersedes_seal_hash,
                   target_table, target_pk, seal_hash
            FROM iq_seals ORDER BY sequence_no ASC
            """
        ).fetchall()
        return [
            SealEntry(
                sequence_no=int(r["sequence_no"]),
                schema_version=int(r["schema_version"]),
                prev_seal_hash=str(r["prev_seal_hash"]),
                input_digest=str(r["input_digest"]),
                output_digest=str(r["output_digest"]),
                actor=str(r["actor"]),
                created_at_utc=str(r["created_at_utc"]),
                seal_hash=str(r["seal_hash"]),
                supersedes_seal_hash=str(r["supersedes_seal_hash"]) if r["supersedes_seal_hash"] else None,
                target_table=str(r["target_table"] or ""),
                target_pk=str(r["target_pk"] or ""),
            )
            for r in rows
        ]

    def _recompute_business_table_digests(self, conn: sqlite3.Connection) -> dict[tuple[str, str], str]:
        """P0-01: Deterministically recompute canonical digests for EVERY row across all 8 sealed business tables."""
        actual: dict[tuple[str, str], str] = {}

        for r in conn.execute("SELECT * FROM iq_runs").fetchall():
            obj = {
                "eval_run_id": str(r["eval_run_id"]),
                "iqes_version": str(r["iqes_version"]),
                "iqes_contract_fingerprint": str(r["iqes_contract_fingerprint"]),
                "v4_contract_fingerprint": str(r["v4_contract_fingerprint"]),
                "run_kind": str(r["run_kind"]),
                "corpus_split": str(r["corpus_split"]),
                "source_record_kind": str(r["source_record_kind"]),
                "source_replay_tag": str(r["source_replay_tag"]),
                "eligible_for_forward_stats": int(r["eligible_for_forward_stats"]),
                "source_run_id": str(r["source_run_id"]),
                "trade_date": str(r["trade_date"]),
                "as_of_utc": str(r["as_of_utc"]),
                "config_json": str(r["config_json"]),
                "input_root_digest": str(r["input_root_digest"]),
                "created_at_utc": str(r["created_at_utc"]),
            }
            actual[("iq_runs", str(r["eval_run_id"]))] = sha256_canonical_json(obj)

        for r in conn.execute("SELECT * FROM iq_artifacts").fetchall():
            obj = {
                "artifact_id": str(r["artifact_id"]),
                "eval_run_id": str(r["eval_run_id"]),
                "artifact_role": str(r["artifact_role"]),
                "relative_name": str(r["relative_name"]),
                "byte_size": int(r["byte_size"]),
                "content_sha256": str(r["content_sha256"]),
                "source_published_at_utc": str(r["source_published_at_utc"]) if r["source_published_at_utc"] is not None else None,
                "source_received_at_utc": str(r["source_received_at_utc"]) if r["source_received_at_utc"] is not None else None,
                "license_summary_json": str(r["license_summary_json"]),
                "created_at_utc": str(r["created_at_utc"]),
            }
            actual[("iq_artifacts", str(r["artifact_id"]))] = sha256_canonical_json(obj)

        gold_event_digests_by_set: dict[str, list[tuple[str, str]]] = {}
        for r in conn.execute("SELECT * FROM iq_gold_events ORDER BY gold_event_id ASC").fetchall():
            obj = {
                "gold_event_id": str(r["gold_event_id"]),
                "gold_set_id": str(r["gold_set_id"]),
                "corpus_split": str(r["corpus_split"]),
                "trade_date": str(r["trade_date"]),
                "event_chain_id": str(r["event_chain_id"]),
                "company_key": str(r["company_key"]),
                "policy_theme_key": str(r["policy_theme_key"]),
                "subject": str(r["subject"]),
                "predicate_summary": str(r["predicate_summary"]),
                "report_period": str(r["report_period"]) if r["report_period"] is not None else None,
                "materiality_level": str(r["materiality_level"]),
                "rationale_codes_json": str(r["rationale_codes_json"]),
                "gold_status": str(r["gold_status"]),
                "first_public_at_utc": str(r["first_public_at_utc"]),
                "frozen_at_utc": str(r["frozen_at_utc"]),
                "source_version_ref": str(r["source_version_ref"]),
                "matching_criteria_json": str(r["matching_criteria_json"]),
                "allow_downgraded_expression": int(r["allow_downgraded_expression"]),
            }
            recomp = sha256_canonical_json(obj)
            if recomp != str(r["gold_event_digest"]):
                raise Invalid(f"iqes_gold_event_digest_tampered:{r['gold_event_id']}")
            actual[("iq_gold_events", str(r["gold_event_id"]))] = recomp
            gold_event_digests_by_set.setdefault(str(r["gold_set_id"]), []).append((str(r["gold_event_id"]), recomp))

        for r in conn.execute("SELECT * FROM iq_gold_sets").fetchall():
            gs_id = str(r["gold_set_id"])
            ev_list = [d for _, d in sorted(gold_event_digests_by_set.get(gs_id, []), key=lambda x: x[0])]
            gs_body = {
                "gold_set_id": gs_id,
                "corpus_split": str(r["corpus_split"]),
                "trade_date": str(r["trade_date"]),
                "scope_description": str(r["scope_description"]),
                "selection_rule_json": str(r["selection_rule_json"]),
                "frozen_at_utc": str(r["frozen_at_utc"]),
                "annotator_mode": str(r["annotator_mode"]),
                "event_digests": ev_list,
            }
            recomp = sha256_canonical_json(gs_body)
            if recomp != str(r["gold_set_digest"]):
                raise Invalid(f"iqes_gold_set_digest_tampered:{gs_id}")
            actual[("iq_gold_sets", gs_id)] = recomp

        for r in conn.execute("SELECT * FROM iq_metric_results").fetchall():
            obj = {
                "eval_run_id": str(r["eval_run_id"]),
                "metric_id": str(r["metric_id"]),
                "metric_version": str(r["metric_version"]),
                "slice_id": str(r["slice_id"]),
                "numerator_exact": str(r["numerator_exact"]) if r["numerator_exact"] is not None else None,
                "denominator_exact": str(r["denominator_exact"]) if r["denominator_exact"] is not None else None,
                "value_exact": str(r["value_exact"]) if r["value_exact"] is not None else None,
                "n_eligible": int(r["n_eligible"]),
                "n_evaluated": int(r["n_evaluated"]),
                "n_missing": int(r["n_missing"]),
                "status": str(r["status"]),
                "population_digest": str(r["population_digest"]),
                "evidence_manifest_digest": str(r["evidence_manifest_digest"]),
                "calculation_digest": str(r["calculation_digest"]),
                "created_at_utc": str(r["created_at_utc"]),
            }
            pk = _metric_pk_str(str(r["eval_run_id"]), str(r["metric_id"]), str(r["metric_version"]), str(r["slice_id"]))
            actual[("iq_metric_results", pk)] = sha256_canonical_json(obj)

        for r in conn.execute("SELECT * FROM iq_judge_tasks").fetchall():
            obj = {
                "task_id": str(r["task_id"]),
                "eval_run_id": str(r["eval_run_id"]),
                "dimension": str(r["dimension"]),
                "mode": str(r["mode"]),
                "rubric_version": str(r["rubric_version"]),
                "packet_order": str(r["packet_order"]),
                "packet_sha256": str(r["packet_sha256"]),
                "identity_map_encrypted_or_local_json": str(r["identity_map_encrypted_or_local_json"]),
                "created_at_utc": str(r["created_at_utc"]),
            }
            actual[("iq_judge_tasks", str(r["task_id"]))] = sha256_canonical_json(obj)

        for r in conn.execute("SELECT * FROM iq_judge_votes").fetchall():
            obj = {
                "vote_id": str(r["vote_id"]),
                "task_id": str(r["task_id"]),
                "judge_id": str(r["judge_id"]),
                "judge_role": str(r["judge_role"]),
                "model_family": str(r["model_family"]),
                "receipt_valid": int(r["receipt_valid"]),
                "rejection_reason": str(r["rejection_reason"]) if r["rejection_reason"] is not None else None,
                "decision_raw": str(r["decision_raw"]) if r["decision_raw"] is not None else None,
                "reason_codes_json": str(r["reason_codes_json"]),
                "spans_json": str(r["spans_json"]),
                "raw_receipt_sha256": str(r["raw_receipt_sha256"]),
                "created_at_utc": str(r["created_at_utc"]),
            }
            actual[("iq_judge_votes", str(r["vote_id"]))] = sha256_canonical_json(obj)

        for r in conn.execute("SELECT * FROM iq_blind_links").fetchall():
            obj = {
                "link_id": str(r["link_id"]),
                "window_id": str(r["window_id"]),
                "trade_date": str(r["trade_date"]),
                "eval_run_id": str(r["eval_run_id"]),
                "link_version": int(r["link_version"]),
                "supersedes_link_id": str(r["supersedes_link_id"]) if r["supersedes_link_id"] is not None else None,
                "pair_cutoff_utc": str(r["pair_cutoff_utc"]),
                "pair_digest": str(r["pair_digest"]),
                "score_digest": str(r["score_digest"]) if r["score_digest"] is not None else None,
                "audit_digest": str(r["audit_digest"]) if r["audit_digest"] is not None else None,
                "is_unblinded": int(r["is_unblinded"]),
                "itemized_evidence_digest": str(r["itemized_evidence_digest"]),
                "linked_at_utc": str(r["linked_at_utc"]),
            }
            actual[("iq_blind_links", str(r["link_id"]))] = sha256_canonical_json(obj)

        return actual

    def verify_full_integrity(self, *, trusted_checkpoint_path: str | Path | None = None) -> dict[str, Any]:
        """Full cryptographic & relational integrity audit including P0-01 bidirectional row<->seal verification."""
        conn = self._require_readable()
        qc = conn.execute("PRAGMA quick_check;").fetchone()
        if qc is None or str(qc[0]) != "ok":
            raise Invalid(f"iqes_sqlite_quick_check_failed:{qc[0] if qc else 'none'}")
        fk_errs = conn.execute("PRAGMA foreign_key_check;").fetchall()
        if fk_errs:
            raise Invalid(f"iqes_sqlite_foreign_key_violation:{len(fk_errs)}")
        tables = self.list_tables()
        if tuple(sorted(tables)) != tuple(sorted(EXPECTED_TABLES)):
            raise Invalid(f"iqes_schema_table_set_mismatch:got={len(tables)}:expected={len(EXPECTED_TABLES)}")

        # Verify all 18 immutability triggers remain intact in sqlite_master!
        trigs = {
            str(r["name"])
            for r in conn.execute("SELECT name FROM sqlite_master WHERE type='trigger'").fetchall()
        }
        missing_trigs = EXPECTED_IMMUTABILITY_TRIGGERS - trigs
        if missing_trigs:
            raise Invalid(f"iqes_immutability_triggers_missing:{sorted(missing_trigs)}")

        # Verify seal chain & optional external trusted checkpoint
        seals = self.load_seals()
        chain_res = verify_seal_chain(seals)
        cp_res = None
        if trusted_checkpoint_path is not None:
            cp_res = verify_against_trusted_root_checkpoint(seals, trusted_checkpoint_path)

        # P0-01: Bidirectional recomputation & binding between ALL sealed business rows and iq_seals!
        actual_row_digests = self._recompute_business_table_digests(conn)
        sealed_targets: dict[tuple[str, str], str] = {}
        for s in seals:
            if not s.target_table:
                continue
            if s.target_table not in SEALED_BUSINESS_TABLES:
                raise Invalid(f"iqes_seal_unknown_target_table:{s.sequence_no}:{s.target_table}")
            key = (s.target_table, s.target_pk)
            if key not in actual_row_digests:
                raise Invalid(f"iqes_sealed_business_row_missing:{s.target_table}:{s.target_pk}")
            if actual_row_digests[key] != s.output_digest:
                raise Invalid(f"iqes_sealed_business_row_tampered:{s.target_table}:{s.target_pk}")
            sealed_targets[key] = s.output_digest

        # Reverse completeness check: NO unsealed rogue row may exist in any of the 8 sealed business tables!
        unsealed_keys = set(actual_row_digests.keys()) - set(sealed_targets.keys())
        if unsealed_keys:
            first_u = sorted(unsealed_keys)[0]
            raise Invalid(f"iqes_unsealed_business_row_detected:{first_u[0]}:{first_u[1]}")

        # P1-07, P1-08 & R3-P1-02: Verify canonical ISO dates, formal/prospective 6-artifact completeness, gold bounds & cross-split isolation!
        run_rows = conn.execute(
            "SELECT eval_run_id, run_kind, corpus_split, source_run_id, input_root_digest, trade_date, as_of_utc FROM iq_runs"
        ).fetchall()
        art_names_by_run: dict[str, list[str]] = {}
        for ar in conn.execute("SELECT eval_run_id, relative_name FROM iq_artifacts").fetchall():
            art_names_by_run.setdefault(str(ar["eval_run_id"]), []).append(str(ar["relative_name"]))

        run_splits_by_src: dict[str, set[str]] = {}
        run_splits_by_root: dict[str, set[str]] = {}
        splits_by_date: dict[str, set[str]] = {}
        min_as_of_by_date: dict[str, Any] = {}
        for rr in run_rows:
            erid = str(rr["eval_run_id"])
            rk_kind = str(rr["run_kind"])
            td = normalize_iso_trade_date(rr["trade_date"])
            sp = str(rr["corpus_split"])
            if rk_kind in ("formal_audit", "prospective_eval") or sp == "prospective":
                run_arts = art_names_by_run.get(erid, [])
                if len(run_arts) != len(EXPECTED_PUBLISHED_ARTIFACTS) or set(run_arts) != set(EXPECTED_PUBLISHED_ARTIFACTS):
                    raise Invalid(
                        f"iqes_formal_or_prospective_run_incomplete_artifacts:{erid}:got={sorted(run_arts)}"
                    )
            run_splits_by_src.setdefault(str(rr["source_run_id"]), set()).add(sp)
            run_splits_by_root.setdefault(str(rr["input_root_digest"]), set()).add(sp)
            splits_by_date.setdefault(td, set()).add(sp)
            ao_dt = instant(normalize_utc_key(str(rr["as_of_utc"])))
            if td not in min_as_of_by_date or ao_dt < min_as_of_by_date[td]:
                min_as_of_by_date[td] = ao_dt
        for sid, sset in run_splits_by_src.items():
            if len(sset) > 1:
                raise Invalid(f"iqes_mq01_stored_cross_split_source_run_leakage:{sid}:{sorted(sset)}")
        for rdig, sset in run_splits_by_root.items():
            if len(sset) > 1:
                raise Invalid(f"iqes_mq01_stored_cross_split_input_root_leakage:{sorted(sset)}")

        for gs in conn.execute("SELECT gold_set_id, corpus_split, trade_date FROM iq_gold_sets").fetchall():
            td = normalize_iso_trade_date(gs["trade_date"])
            splits_by_date.setdefault(td, set()).add(str(gs["corpus_split"]))
        for td, sset in splits_by_date.items():
            if len(sset) > 1 and (sset & {"sealed_holdout", "prospective"}):
                raise Invalid(f"iqes_mq01_stored_cross_split_date_leakage:{td}:{sorted(sset)}")

        gold_time_rows = conn.execute(
            """
            SELECT e.gold_event_id, e.trade_date, e.first_public_at_utc, e.frozen_at_utc AS ev_frozen, s.frozen_at_utc AS set_frozen
            FROM iq_gold_events e JOIN iq_gold_sets s ON e.gold_set_id = s.gold_set_id
            """
        ).fetchall()
        for gr in gold_time_rows:
            td = normalize_iso_trade_date(gr["trade_date"])
            fp_dt = instant(normalize_utc_key(str(gr["first_public_at_utc"])))
            ef_dt = instant(normalize_utc_key(str(gr["ev_frozen"])))
            sf_dt = instant(normalize_utc_key(str(gr["set_frozen"])))
            if not (fp_dt <= ef_dt <= sf_dt):
                raise Invalid(f"iqes_mq01_stored_gold_event_freeze_violation:{gr['gold_event_id']}")
            if fp_dt > trade_date_end_utc_dt(td):
                raise Invalid(f"iqes_mq01_stored_gold_event_after_trade_date:{gr['gold_event_id']}:{td}")
            if td in min_as_of_by_date and fp_dt > min_as_of_by_date[td]:
                raise Invalid(f"iqes_mq01_stored_gold_event_after_run_cutoff:{gr['gold_event_id']}:{td}")

        # P1-10: Re-verify every metric row's exact rational & count conservation against contract specs
        m_rows = conn.execute(
            """
            SELECT eval_run_id, metric_id, metric_version, numerator_exact, denominator_exact,
                   value_exact, n_eligible, n_evaluated, n_missing, status
            FROM iq_metric_results
            """
        ).fetchall()
        for r in m_rows:
            _validate_metric_conservation(
                contract=self.contract,
                metric_id=str(r["metric_id"]),
                metric_version=str(r["metric_version"]),
                status=str(r["status"]),
                n_eligible=int(r["n_eligible"]),
                n_evaluated=int(r["n_evaluated"]),
                n_missing=int(r["n_missing"]),
                numerator_exact=str(r["numerator_exact"]) if r["numerator_exact"] is not None else None,
                denominator_exact=str(r["denominator_exact"]) if r["denominator_exact"] is not None else None,
                value_exact=str(r["value_exact"]) if r["value_exact"] is not None else None,
            )

        # P1-11, R2-P1, R3-P1-06 & R3-P1-07: Re-verify blind link bindings, cutoff bound, AND window-date global uniqueness!
        bl_rows = conn.execute(
            """
            SELECT b.link_id, b.window_id, b.trade_date AS b_td, b.eval_run_id, b.link_version,
                   b.supersedes_link_id, b.pair_cutoff_utc, b.pair_digest, b.score_digest, b.audit_digest, b.is_unblinded,
                   r.trade_date AS r_td, r.as_of_utc AS r_as_of, r.source_record_kind, r.corpus_split,
                   r.source_replay_tag, r.eligible_for_forward_stats
            FROM iq_blind_links b JOIN iq_runs r ON b.eval_run_id = r.eval_run_id
            ORDER BY b.window_id ASC, b.trade_date ASC, b.link_version ASC, b.eval_run_id ASC
            """
        ).fetchall()
        bl_by_window_date: dict[tuple[str, str], list[sqlite3.Row]] = {}
        for br in bl_rows:
            b_td = normalize_iso_trade_date(br["b_td"])
            if (
                b_td != str(br["r_td"])
                or str(br["source_record_kind"]) != "formal"
                or str(br["corpus_split"]) != "prospective"
                or str(br["source_replay_tag"]) != "point_in_time"
                or int(br["eligible_for_forward_stats"]) != 1
            ):
                raise Invalid(f"iqes_blind_link_stored_binding_violation:{br['link_id']}")
            # R3-P1-07: Run as_of_utc MUST be <= blind pair cutoff_utc!
            if instant(normalize_utc_key(str(br["r_as_of"]))) > instant(normalize_utc_key(str(br["pair_cutoff_utc"]))):
                raise Invalid(f"iqes_blind_link_stored_run_as_of_after_cutoff:{br['link_id']}")
            bl_by_window_date.setdefault((str(br["window_id"]), b_td), []).append(br)
        for wd_key, rows_in_wd in bl_by_window_date.items():
            # R3-P1-06: Within a (window_id, trade_date), eval_run_id & pair_digest MUST be globally unique across ALL links!
            distinct_runs = {str(x["eval_run_id"]) for x in rows_in_wd}
            distinct_pairs = {str(x["pair_digest"]) for x in rows_in_wd}
            if len(distinct_runs) > 1:
                raise Invalid(f"iqes_blind_link_window_date_eval_run_conflict:{wd_key}:{sorted(distinct_runs)}")
            if len(distinct_pairs) > 1:
                raise Invalid(f"iqes_blind_link_window_date_pair_digest_conflict:{wd_key}")
            prev_row = None
            for expected_ver, cur_row in enumerate(rows_in_wd, 1):
                if int(cur_row["link_version"]) != expected_ver:
                    raise Invalid(f"iqes_blind_link_version_gap:{wd_key}:{cur_row['link_version']}")
                if expected_ver == 1:
                    if cur_row["supersedes_link_id"] is not None:
                        raise Invalid(f"iqes_blind_link_v1_must_not_supersede:{cur_row['link_id']}")
                else:
                    assert prev_row is not None
                    if str(cur_row["supersedes_link_id"] or "") != str(prev_row["link_id"]):
                        raise Invalid(f"iqes_blind_link_broken_supersedes_chain:{cur_row['link_id']}")
                    if str(cur_row["pair_digest"]) != str(prev_row["pair_digest"]):
                        raise Invalid(f"iqes_blind_link_pair_digest_mutated_across_versions:{cur_row['link_id']}")
                    if str(cur_row["pair_cutoff_utc"]) != str(prev_row["pair_cutoff_utc"]):
                        raise Invalid(f"iqes_blind_link_pair_cutoff_mutated:{cur_row['link_id']}")
                    if int(prev_row["is_unblinded"]) == 1 and int(cur_row["is_unblinded"]) != 1:
                        raise Invalid(f"iqes_blind_link_unblinded_reverted:{cur_row['link_id']}")
                    if prev_row["score_digest"] is not None and str(cur_row["score_digest"] or "") != str(prev_row["score_digest"]):
                        raise Invalid(f"iqes_blind_link_score_digest_mutated:{cur_row['link_id']}")
                    if prev_row["audit_digest"] is not None and str(cur_row["audit_digest"] or "") != str(prev_row["audit_digest"]):
                        raise Invalid(f"iqes_blind_link_audit_digest_mutated:{cur_row['link_id']}")
                prev_row = cur_row

        return {
            "status": "OK",
            "quick_check": "ok",
            "table_count": len(tables),
            "trigger_count": len(trigs),
            "sealed_business_rows_verified": len(sealed_targets),
            "metric_rows_checked": len(m_rows),
            "seal_chain": chain_res,
            "checkpoint_verification": cp_res,
        }
