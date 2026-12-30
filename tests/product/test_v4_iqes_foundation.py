"""IQES V1.0 Phase A engineering meta-test suite: 6 contracts, 23-table ledger, MQ01, MQ02, MQ08 & MQ12."""

from __future__ import annotations

from fractions import Fraction
import hashlib
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from market_intelligence import (
    research,
    v2_contracts,
    v3_contracts,
    v4_blind,
    v4_brief,
    v4_contracts,
    v4_daily,
    v4_iqes_blind_bridge,
    v4_iqes_contracts,
    v4_iqes_inputs,
    v4_iqes_integrity,
    v4_iqes_judge_schema,
    v4_iqes_store,
    v4_iqes_types,
    v4_review,
)
from market_intelligence.models import Invalid, digest
from market_intelligence.v2_contracts import load_v2_taxonomy
from market_intelligence.v3_calendar import build_builtin_v3_calendar
from market_intelligence.v3_market_store import V3MarketStore
from market_intelligence.v4_snapshot import recompute_snapshot_identity
from tests.product.test_v4_wave0_core import _ingest_market_day

REPO_ROOT = Path(__file__).resolve().parents[2]


def _sha256_dir_tree(root: Path) -> dict[str, str]:
    if not root.exists():
        return {}
    out: dict[str, str] = {}
    for p in sorted(root.rglob("*")):
        if p.is_file():
            out[str(p.relative_to(root)).replace("\\", "/")] = hashlib.sha256(p.read_bytes()).hexdigest()
    return out


class V4IQESFoundationTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="v4_iqes_phase_a_")
        self.root = Path(self._tmp.name)
        self.v3_dir = self.root / "v3_ro"
        self.v4_dir = self.root / "v4_work"
        self.v3_dir.mkdir(parents=True, exist_ok=True)
        self.v4_dir.mkdir(parents=True, exist_ok=True)
        self.tax = load_v2_taxonomy()
        self.cal = build_builtin_v3_calendar()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _publish_sample_formal_run(self, *, trade_date: str = "2026-12-29", run_id: str = "iqes_src_run_1") -> dict:
        with V3MarketStore(self.v4_dir / "market.sqlite3", taxonomy=self.tax) as ms:
            _ingest_market_day(
                ms,
                trade_date=trade_date,
                received_at=f"{trade_date}T09:00:00Z",
                run_id=f"mkt_{run_id}",
                bench_pct="0.50",
                default_sector_pct="0.50",
                origin_kind="live_capture",
                record_kind="formal",
            )
        return v4_daily.run_v4_daily(
            trade_date=trade_date,
            run_id=run_id,
            as_of_utc=f"{trade_date}T09:30:00Z",
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            record_kind="formal",
            allow_network=False,
            allow_llm=False,
            persist=True,
            publish=True,
        )

    def test_iqes_6_contracts_validation_fingerprint_cli_and_negative_red_lines(self) -> None:
        """Validate all 6 IQES contracts, CLI JSON output, zero V1/V2/V3/V4 regressions, and negative mutations."""
        summary = v4_iqes_contracts.validate_v4_iqes_contracts()
        self.assertEqual(summary["status"], "OK")
        self.assertEqual(summary["quality_defense_count"], 5)
        self.assertEqual(summary["required_table_count"], 23)
        self.assertEqual(summary["meta_test_count"], 12)
        self.assertEqual(summary["adversarial_probe_count"], 16)
        self.assertFalse(summary["allow_online_external_judges_default"])
        self.assertTrue(summary["forbid_single_weighted_100_score"])
        self.assertEqual(summary["fingerprint"], v4_iqes_contracts.v4_iqes_contract_fingerprint())

        # CLI smoke check
        proc = subprocess.run(
            [sys.executable, "-B", "-m", "market_intelligence.v4_iqes_contracts", "validate", "--json"],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, msg=proc.stderr)
        cli_obj = json.loads(proc.stdout)
        self.assertEqual(cli_obj["fingerprint"], summary["fingerprint"])

        # Upstream V1/V2/V3/V4 isolation zero-regression assertions
        with self.assertRaises(Invalid):
            research.safe_text("建议买入", "claim")
        self.assertEqual(v2_contracts.validate_v2_contracts()["contract_version"], "v2.0")
        self.assertEqual(v3_contracts.validate_v3_contracts()["contract_version"], "v3.0")
        self.assertEqual(v4_contracts.validate_v4_contracts()["contract_version"], "v4.0")

        # Negative mutation matrix across all 6 contracts (copied to temp repo root)
        fake_repo = self.root / "fake_repo"
        shutil.copytree(REPO_ROOT / "contracts", fake_repo / "contracts")
        # Baseline copy loads cleanly
        self.assertEqual(
            v4_iqes_contracts.load_v4_iqes_contract(fake_repo / "contracts" / "v4_iqes_contract.toml", repo_root=fake_repo).fingerprint,
            summary["fingerprint"],
        )

        mutations = [
            ("v4_iqes_contract.toml", "forbid_early_unblinding = true", "forbid_early_unblinding = false"),
            ("v4_iqes_contract.toml", "allow_online_external_judges_default = false", "allow_online_external_judges_default = true"),
            ("v4_iqes_contract.toml", 'wave0_1_golden_5d_split = "regression"', 'wave0_1_golden_5d_split = "sealed_holdout"'),
            ("v4_iqes_contract.toml", "max_db_bytes = 268435456", "max_db_bytes = 1048576"),
            ("v4_iqes_metrics.toml", "forbid_mapping_evidence_grade_to_probability = true", "forbid_mapping_evidence_grade_to_probability = false"),
            ("v4_iqes_materiality.toml", "ex_triggers_gate1_hard_veto = true", "ex_triggers_gate1_hard_veto = false"),
            ("v4_iqes_materiality.toml", "M4_weight = 8", "M4_weight = 4"),
            ("v4_iqes_sampling.toml", 'target_inclusion_prob_exact = "1/10"', 'target_inclusion_prob_exact = "0/1"'),
            ("v4_iqes_judges.toml", "forbid_deepseek_self_judging = true", "forbid_deepseek_self_judging = false"),
            ("v4_iqes_judges.toml", 'max_position_swap_flip_rate_exact = "2/25"', 'max_position_swap_flip_rate_exact = "1/5"'),
            ("v4_iqes_promotion.toml", "forbid_single_weighted_100_score = true", "forbid_single_weighted_100_score = false"),
            ("v4_iqes_promotion.toml", "min_zero_fp_samples_for_5pct_95ci = 59", "min_zero_fp_samples_for_5pct_95ci = 20"),
            # CRL loss matrix mutation where all-DROP would no longer be penalized (<0 invariant violated)
            ("v4_iqes_promotion.toml", "supported_important_drop = 3", "supported_important_drop = 1"),
        ]
        for fname, old_s, new_s in mutations:
            target_f = fake_repo / "contracts" / fname
            orig_txt = target_f.read_text(encoding="utf-8")
            self.assertIn(old_s, orig_txt, msg=f"Missing target string in {fname}")
            try:
                target_f.write_text(orig_txt.replace(old_s, new_s, 1), encoding="utf-8")
                with self.assertRaises(Invalid, msg=f"Mutation failed to reject: {fname}: {old_s} -> {new_s}"):
                    v4_iqes_contracts.load_v4_iqes_contract(
                        fake_repo / "contracts" / "v4_iqes_contract.toml",
                        repo_root=fake_repo,
                    )
            finally:
                target_f.write_text(orig_txt, encoding="utf-8")

    def test_mq01_temporal_isolation_cross_split_leakage_and_forward_eligibility(self) -> None:
        """MQ01: Reject future evidence, post-hoc benchmarks (P1-Q02), cross-split leakage & non-formal/backfill forward stats."""
        # 1. P1-Q02 post-hoc expectation benchmark (07:10 public, 08:00 frozen, 09:00 cutoff) MUST fail!
        with self.assertRaises(Invalid) as cm_bm:
            v4_iqes_inputs.verify_expectation_benchmark_pre_public_time(
                benchmark_frozen_at_utc="2026-12-29T08:00:00Z",
                event_first_public_at_utc="2026-12-29T07:10:00Z",
                cutoff_utc="2026-12-29T09:00:00Z",
            )
        self.assertIn("post_hoc_expectation_benchmark", str(cm_bm.exception))
        # Valid pre-public benchmark (06:50 frozen < 07:10 public <= 09:00 cutoff) passes!
        v4_iqes_inputs.verify_expectation_benchmark_pre_public_time(
            benchmark_frozen_at_utc="2026-12-29T06:50:00Z",
            event_first_public_at_utc="2026-12-29T07:10:00Z",
            cutoff_utc="2026-12-29T09:00:00Z",
        )
        # Future published event > cutoff fails!
        with self.assertRaises(Invalid):
            v4_iqes_inputs.verify_expectation_benchmark_pre_public_time(
                benchmark_frozen_at_utc="2026-12-29T06:50:00Z",
                event_first_public_at_utc="2026-12-29T09:01:00Z",
                cutoff_utc="2026-12-29T09:00:00Z",
            )

        with v4_iqes_store.V4IQESStore(self.v4_dir, v3_data_dir=self.v3_dir) as store:
            # Verify all 23 STRICT tables exist
            self.assertEqual(len(store.list_tables()), 23)
            self.assertEqual(tuple(sorted(store.list_tables())), tuple(sorted(v4_iqes_contracts.EXPECTED_TABLES)))

            # 2. drill / shadow / backfill CANNOT enter formal_audit or prospective_eval!
            v4_fp = v4_contracts.v4_contract_fingerprint()
            for bad_rk, bad_tag, bad_elig in (
                ("drill", "point_in_time", False),
                ("shadow", "point_in_time", False),
                ("formal", "backfill_assisted_replay", False),
                ("formal", "backfill_assisted_replay", True),
            ):
                with self.assertRaises(Invalid):
                    store.register_eval_run(
                        eval_run_id=f"bad_{bad_rk}_{bad_tag}_{bad_elig}",
                        v4_contract_fingerprint=v4_fp,
                        run_kind="formal_audit",
                        corpus_split="prospective",
                        source_record_kind=bad_rk,
                        source_replay_tag=bad_tag,
                        eligible_for_forward_stats=bad_elig,
                        source_run_id="src_1",
                        trade_date="2026-12-29",
                        as_of_utc="2026-12-29T09:30:00Z",
                        config={},
                        input_root_digest="a" * 64,
                        created_at_utc="2026-12-29T10:00:00Z",
                    )

            # 3. Gold set cross-split leakage (date, event_chain_id, company_key, policy_theme_key) & future timestamp!
            store.register_gold_set_and_events(
                gold_set_id="gs_dev_1",
                corpus_split="dev",
                trade_date="2026-12-23",
                scope_description="Dev gold events",
                selection_rule={"min_level": "M3"},
                frozen_at_utc="2026-12-23T09:00:00Z",
                annotator_mode="single_human_gold",
                events=[
                    {
                        "gold_event_id": "ge_dev_1",
                        "event_chain_id": "chain_semi_export_2026",
                        "company_key": "SMIC_688981",
                        "policy_theme_key": "THEME_SEMI_CAPEX",
                        "subject": "半导体设备",
                        "predicate_summary": "国内晶圆厂扩产招标落地",
                        "materiality_level": "M3",
                        "rationale_codes": ["MATERIAL_ORDER_REVENUE_PROFIT_IMPACT"],
                        "gold_status": "GOLD_CONFIRMED",
                        "first_public_at_utc": "2026-12-23T06:00:00Z",
                        "source_version_ref": "official_v1",
                    }
                ],
            )
            # 3a. Same date leaking into sealed_holdout -> BLOCKED!
            with self.assertRaises(Invalid) as cm_d:
                store.register_gold_set_and_events(
                    gold_set_id="gs_ho_date",
                    corpus_split="sealed_holdout",
                    trade_date="2026-12-23",
                    scope_description="Leak date",
                    selection_rule={},
                    frozen_at_utc="2026-12-23T09:05:00Z",
                    annotator_mode="single_human_gold",
                    events=[],
                )
            self.assertIn("cross_split_date_leakage", str(cm_d.exception))

            # 3b. Same event_chain_id, company_key, or policy_theme_key leaking into sealed_holdout on a DIFFERENT date -> BLOCKED!
            for leak_key, ev_override in (
                ("event_chain_id", {"event_chain_id": "chain_semi_export_2026", "company_key": "OTHER_CO", "policy_theme_key": "OTHER_THEME"}),
                ("company_key", {"event_chain_id": "chain_other", "company_key": "SMIC_688981", "policy_theme_key": "OTHER_THEME"}),
                ("policy_theme_key", {"event_chain_id": "chain_other2", "company_key": "OTHER_CO2", "policy_theme_key": "THEME_SEMI_CAPEX"}),
            ):
                with self.assertRaises(Invalid) as cm_l:
                    store.register_gold_set_and_events(
                        gold_set_id=f"gs_ho_{leak_key}",
                        corpus_split="sealed_holdout",
                        trade_date="2026-12-29",
                        scope_description="Leak group",
                        selection_rule={},
                        frozen_at_utc="2026-12-29T09:05:00Z",
                        annotator_mode="single_human_gold",
                        events=[
                            {
                                "gold_event_id": f"ge_ho_{leak_key}",
                                **ev_override,
                                "subject": "测试主体",
                                "predicate_summary": "跨集泄漏事件",
                                "materiality_level": "M3",
                                "rationale_codes": ["SUPPLY_DEMAND_CONSTRAINT_SHIFT"],
                                "gold_status": "GOLD_CONFIRMED",
                                "first_public_at_utc": "2026-12-29T06:00:00Z",
                                "source_version_ref": "official_v2",
                            }
                        ],
                    )
                self.assertIn(f"cross_split_{leak_key}_leakage", str(cm_l.exception))

            # 3c. Future first_public_at_utc > frozen_at_utc -> BLOCKED!
            with self.assertRaises(Invalid):
                store.register_gold_set_and_events(
                    gold_set_id="gs_future",
                    corpus_split="dev",
                    trade_date="2026-12-24",
                    scope_description="Future timestamp",
                    selection_rule={},
                    frozen_at_utc="2026-12-24T09:00:00Z",
                    annotator_mode="single_human_gold",
                    events=[
                        {
                            "gold_event_id": "ge_future_1",
                            "event_chain_id": "chain_unique_24",
                            "company_key": "CO_24",
                            "policy_theme_key": "THEME_24",
                            "subject": "电力",
                            "predicate_summary": "未来时间事件",
                            "materiality_level": "M3",
                            "rationale_codes": ["POLICY_SCOPE_TIMING_ENFORCEMENT_CHANGE"],
                            "gold_status": "GOLD_CONFIRMED",
                            "first_public_at_utc": "2026-12-24T12:00:00Z",
                            "source_version_ref": "official_v3",
                        }
                    ],
                )

    def test_mq02_denominator_conservation_and_exact_fraction_invariants(self) -> None:
        """MQ02: Detect shrunk 31-sector universe, dropped candidates, partition drift & broken exact Fraction math."""
        run_res = self._publish_sample_formal_run(run_id="mq02_clean_run")
        bundle = v4_iqes_inputs.load_verified_v4_run_bundle(run_res["run_dir"], require_forward_eligible=True)
        cons = v4_iqes_inputs.verify_denominator_conservation(bundle.snapshot)
        self.assertTrue(cons["verified"])
        self.assertEqual(cons["sector_count"], 31)

        # 1. Shrinking sector universe below 31 MUST fail!
        bad_sec_snap = v4_iqes_inputs.thaw_frozen_mapping(bundle.snapshot)
        bad_sec_snap["market_analysis"]["sectors"] = bad_sec_snap["market_analysis"]["sectors"][:30]
        with self.assertRaises(Invalid) as cm_s:
            v4_iqes_inputs.verify_denominator_conservation(bad_sec_snap)
        self.assertIn("mq02_sector_rows_not_31", str(cm_s.exception))

        # 2. Dropping a filtered candidate while leaving total_evaluated_candidates unchanged MUST fail!
        bad_cand_snap = v4_iqes_inputs.thaw_frozen_mapping(bundle.snapshot)
        bad_cand_snap["events_analysis"]["total_evaluated_candidates"] = 5
        with self.assertRaises(Invalid) as cm_c:
            v4_iqes_inputs.verify_denominator_conservation(bad_cand_snap)
        self.assertIn("mq02_candidate_count_mismatch", str(cm_c.exception))

        # 3. Exact Fraction arithmetic & metric count conservation inside iq_metric_results!
        with v4_iqes_store.V4IQESStore(self.v4_dir, v3_data_dir=self.v3_dir) as store:
            v4_iqes_inputs.ingest_verified_run_bundle_into_iqes(
                store=store,
                bundle=bundle,
                eval_run_id="eval_mq02_1",
                run_kind="formal_audit",
                corpus_split="prospective",
                created_at_utc="2026-12-29T10:00:00Z",
            )
            # Valid exact rational metric (17/20)
            ok_m = store.record_metric_result(
                v4_iqes_types.MetricResult(
                    eval_run_id="eval_mq02_1",
                    metric_id="IQ_Q2_RECALL_GOLD",
                    metric_version="1.0",
                    slice_id="all",
                    numerator_exact="17",
                    denominator_exact="20",
                    value_exact="17/20",
                    n_eligible=20,
                    n_evaluated=20,
                    n_missing=0,
                    status="COMPUTED",
                    population_digest="1" * 64,
                    evidence_manifest_digest="2" * 64,
                    calculation_digest="3" * 64,
                    created_at_utc="2026-12-29T10:01:00Z",
                )
            )
            self.assertEqual(ok_m["value_exact"], "17/20")

            # Mismatched numerator/denominator != value_exact MUST fail!
            with self.assertRaises(Invalid):
                store.record_metric_result(
                    v4_iqes_types.MetricResult(
                        eval_run_id="eval_mq02_1",
                        metric_id="IQ_Q1_VIR",
                        metric_version="1.0",
                        slice_id="all",
                        numerator_exact="17",
                        denominator_exact="20",
                        value_exact="18/20",
                        n_eligible=20,
                        n_evaluated=20,
                        n_missing=0,
                        status="COMPUTED",
                        population_digest="1" * 64,
                        evidence_manifest_digest="2" * 64,
                        calculation_digest="3" * 64,
                        created_at_utc="2026-12-29T10:02:00Z",
                    )
                )

            # n_evaluated + n_missing > n_eligible MUST fail!
            with self.assertRaises(Invalid):
                store.record_metric_result(
                    v4_iqes_types.MetricResult(
                        eval_run_id="eval_mq02_1",
                        metric_id="IQ_Q2_HAR",
                        metric_version="1.0",
                        slice_id="all",
                        numerator_exact="3",
                        denominator_exact="4",
                        value_exact="3/4",
                        n_eligible=5,
                        n_evaluated=4,
                        n_missing=2,
                        status="COMPUTED",
                        population_digest="1" * 64,
                        evidence_manifest_digest="2" * 64,
                        calculation_digest="3" * 64,
                        created_at_utc="2026-12-29T10:03:00Z",
                    )
                )

            # Reject floats / bools in exact rational parser
            with self.assertRaises(Invalid):
                v4_iqes_types.parse_exact_fraction(0.85)
            with self.assertRaises(Invalid):
                v4_iqes_types.parse_exact_fraction(True)

    def test_mq08_judge_receipt_schema_span_validation_and_rejection_persistence(self) -> None:
        """MQ08: 100% rejection of fabricated spans, bool offsets, mismatched tasks, single-sided pairwise & DeepSeek self-judging."""
        run_res = self._publish_sample_formal_run(run_id="mq08_src_run")
        bundle = v4_iqes_inputs.load_verified_v4_run_bundle(run_res["run_dir"], require_forward_eligible=True)

        target_text = "半导体板块今日上涨，晶圆厂设备招标规模扩大至50亿元。"
        ev_text = "官方公告：国内晶圆厂发布50亿元核心设备招标公告。"
        abs_packet = {
            "schema_version": "iqes.packet.v1",
            "task_id": "TASK_FACT_0001",
            "mode": "absolute",
            "dimension": "factual_support",
            "rubric_version": "R1",
            "documents": [{"doc_id": "TARGET", "text": target_text}],
            "evidence": [{"evidence_id": "EV_A", "text": ev_text}],
        }
        claim_quote = "晶圆厂设备招标规模扩大至50亿元"
        c_start = target_text.index(claim_quote)
        sup_quote = "国内晶圆厂发布50亿元核心设备招标公告"
        s_start = ev_text.index(sup_quote)

        valid_abs = {
            "schema_version": "iqes.verdict.v1",
            "task_id": "TASK_FACT_0001",
            "dimension": "factual_support",
            "mode": "absolute",
            "decision": 4,
            "reason_codes": ["SUPPORTED"],
            "spans": [
                {"doc_id": "TARGET", "start": c_start, "end": c_start + len(claim_quote), "quote": claim_quote, "relation": "CLAIM"},
                {"doc_id": "EV_A", "start": s_start, "end": s_start + len(sup_quote), "quote": sup_quote, "relation": "SUPPORT"},
            ],
        }
        ok = v4_iqes_judge_schema.validate_judge_verdict_receipt(valid_abs, sealed_packet=abs_packet)
        self.assertTrue(ok["valid"])
        self.assertEqual(len(ok["validated_spans"]), 2)

        # Invalid cases MUST all be rejected!
        bad_cases = [
            # Fabricated quote
            {**valid_abs, "spans": [{**valid_abs["spans"][0], "quote": "完全编造的文字"}, valid_abs["spans"][1]]},
            # Bool offset masquerading as int
            {**valid_abs, "spans": [{**valid_abs["spans"][0], "start": False}, valid_abs["spans"][1]]},
            # Bool decision masquerading as int 1
            {**valid_abs, "decision": True},
            # Wrong task_id
            {**valid_abs, "task_id": "TASK_OTHER_9999"},
            # Missing SUPPORT span for positive factual_support
            {**valid_abs, "spans": [valid_abs["spans"][0]]},
            # ABSTAIN with non-empty spans
            {**valid_abs, "decision": "ABSTAIN", "reason_codes": ["INSUFFICIENT_EVIDENCE"]},
            # Extra unknown key (additionalProperties=false)
            {**valid_abs, "extra_field": "forbidden"},
        ]
        for bad_r in bad_cases:
            with self.assertRaises(Invalid):
                v4_iqes_judge_schema.validate_judge_verdict_receipt(bad_r, sealed_packet=abs_packet)

        # Valid ABSTAIN has 0 spans
        ok_abstain = v4_iqes_judge_schema.validate_judge_verdict_receipt(
            {**valid_abs, "decision": "ABSTAIN", "reason_codes": ["INSUFFICIENT_EVIDENCE"], "spans": []},
            sealed_packet=abs_packet,
        )
        self.assertEqual(ok_abstain["decision"], "ABSTAIN")

        # Pairwise receipt citing only LEFT without RIGHT MUST be rejected!
        pw_packet = {
            "schema_version": "iqes.packet.v1",
            "task_id": "TASK_PAIR_0001",
            "mode": "pairwise",
            "dimension": "causal_rigor",
            "rubric_version": "R1",
            "documents": [
                {"doc_id": "LEFT", "text": "左文给出明确传导链与可观察失效条件。"},
                {"doc_id": "RIGHT", "text": "右文仅重复标题无传导机制。"},
            ],
            "evidence": [],
        }
        with self.assertRaises(Invalid) as cm_pw:
            v4_iqes_judge_schema.validate_judge_verdict_receipt(
                {
                    "schema_version": "iqes.verdict.v1",
                    "task_id": "TASK_PAIR_0001",
                    "dimension": "causal_rigor",
                    "mode": "pairwise",
                    "decision": "LEFT",
                    "reason_codes": ["SUPPORTED"],
                    "spans": [{"doc_id": "LEFT", "start": 0, "end": 10, "quote": "左文给出明确传导链与", "relation": "CLAIM"}],
                },
                sealed_packet=pw_packet,
            )
        self.assertIn("pairwise_must_cite_both_sides", str(cm_pw.exception))

        # Store persistence: DeepSeek self-judging blocked, rejected receipt IS persisted with rejection_reason, duplicate vote blocked!
        with v4_iqes_store.V4IQESStore(self.v4_dir, v3_data_dir=self.v3_dir) as store:
            v4_iqes_inputs.ingest_verified_run_bundle_into_iqes(
                store=store,
                bundle=bundle,
                eval_run_id="eval_mq08_1",
                run_kind="formal_audit",
                corpus_split="prospective",
                created_at_utc="2026-12-29T10:00:00Z",
            )
            with self.assertRaises(Invalid):
                v4_iqes_judge_schema.record_judge_task_and_vote_with_audit(
                    store=store,
                    eval_run_id="eval_mq08_1",
                    sealed_packet=abs_packet,
                    packet_order="TARGET",
                    identity_map={"TARGET": "V4"},
                    judge_id="bad_self_judge",
                    judge_role="J1_INDEPENDENT_RESEARCH",
                    model_family="deepseek-chat",
                    raw_receipt=valid_abs,
                    created_at_utc="2026-12-29T10:05:00Z",
                )
            # Persist invalid receipt -> receipt_valid=False AND rejection_reason recorded in DB!
            rej = v4_iqes_judge_schema.record_judge_task_and_vote_with_audit(
                store=store,
                eval_run_id="eval_mq08_1",
                sealed_packet=abs_packet,
                packet_order="TARGET",
                identity_map={"TARGET": "V4"},
                judge_id="judge_bad_1",
                judge_role="J1_INDEPENDENT_RESEARCH",
                model_family="openai-gpt-6.3-astra",
                raw_receipt=bad_cases[0],
                created_at_utc="2026-12-29T10:06:00Z",
            )
            self.assertFalse(rej["receipt_valid"])
            self.assertIn("fabricated_or_mismatched_quote", str(rej["rejection_reason"]))
            # Duplicate vote by same judge_id on same task_id -> REJECTED!
            with self.assertRaises(Invalid) as cm_dup:
                v4_iqes_judge_schema.record_judge_task_and_vote_with_audit(
                    store=store,
                    eval_run_id="eval_mq08_1",
                    sealed_packet=abs_packet,
                    packet_order="TARGET",
                    identity_map={"TARGET": "V4"},
                    judge_id="judge_bad_1",
                    judge_role="J1_INDEPENDENT_RESEARCH",
                    model_family="openai-gpt-6.3-astra",
                    raw_receipt=valid_abs,
                    created_at_utc="2026-12-29T10:07:00Z",
                )
            self.assertIn("duplicate_judge_vote", str(cm_dup.exception))

    def test_mq12_tamper_detection_immutability_checkpoint_and_blind_readonly_bridge(self) -> None:
        """MQ12: Detect artifact/seal tampering, enforce DB immutability triggers, block early unblinding & zero sidecars."""
        run_res = self._publish_sample_formal_run(run_id="mq12_src_run")
        run_dir = Path(run_res["run_dir"])
        bundle = v4_iqes_inputs.load_verified_v4_run_bundle(run_dir, require_forward_eligible=True)

        # 1. Tampering even 1 byte of standard_brief.md in a copied run dir MUST fail!
        tampered_dir = self.root / "tampered_run"
        shutil.copytree(run_dir, tampered_dir)
        (tampered_dir / "standard_brief.md").write_text(
            (tampered_dir / "standard_brief.md").read_text(encoding="utf-8") + " ",
            encoding="utf-8",
        )
        with self.assertRaises(Invalid) as cm_t:
            v4_iqes_inputs.load_verified_v4_run_bundle(tampered_dir)
        self.assertIn("iqes_artifact_sha256_tampered", str(cm_t.exception))

        # 2. Strict JSON duplicate-key & NaN rejection
        with self.assertRaises(Invalid):
            v4_iqes_types.loads_strict_json('{"a": 1, "a": 2}')
        with self.assertRaises(Invalid):
            v4_iqes_types.loads_strict_json('{"a": NaN}')

        # 3. Setup a real V4BlindBenchmarkStore window & seal 1 pair, then close it cleanly
        bm_dir = self.v4_dir / "benchmark"
        with v4_blind.V4BlindBenchmarkStore(data_dir=self.v4_dir, v3_data_dir=self.v3_dir) as bstore:
            sched = [
                "2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04", "2026-12-07",
                "2026-12-08", "2026-12-09", "2026-12-10", "2026-12-11", "2026-12-14",
                "2026-12-15", "2026-12-16", "2026-12-17", "2026-12-18", "2026-12-21",
                "2026-12-22", "2026-12-23", "2026-12-24", "2026-12-25", "2026-12-28",
            ]
            bstore.create_window(
                window_id="win_mq12",
                competitor_name="ChatGPT Scheduled Tasks",
                competitor_config={
                    "model": "gpt-5",
                    "cutoff_rule": "17:30",
                    "prompt_version": "p1",
                    "web_search_enabled": True,
                    "memory_enabled": True,
                },
                formal_v4_version="v4.0-w01",
                scheduled_trade_dates=sched,
                created_at_utc="2026-12-01T08:00:00Z",
            )
            bstore.register_day_prerequisites(
                window_id="win_mq12",
                trade_date="2026-12-01",
                user_known_items=["央行常规逆回购"],
                reference_events=[
                    {
                        "event_key": "ref_1",
                        "title": "半导体政策发布",
                        "source_basis": "官方公告",
                        "known_before_cutoff": True,
                    }
                ],
                locked_at_utc="2026-12-01T09:00:00Z",
            )
            bstore.seal_pair_and_blind(
                window_id="win_mq12",
                trade_date="2026-12-01",
                cutoff_utc="2026-12-01T09:30:00Z",
                v4_version="v4.0-w01",
                v4_raw_text="当日31个行业分化明显，半导体政策落地推动国产替代预期升温。",
                comp_raw_text="今日市场震荡分化，科技股表现活跃。",
                sealed_at_utc="2026-12-01T09:35:00Z",
                rng_bit=lambda: 0,
            )
            # Checkpoint WAL and close cleanly so no -wal/-shm files exist!
            bstore.db.execute("PRAGMA wal_checkpoint(TRUNCATE);")

        # Remove any leftover closed WAL/SHM if Windows released them, then snapshot exact bytes of benchmark dir
        for suf in ("-wal", "-shm"):
            sf = Path(str(bm_dir / "blind_benchmark.sqlite3") + suf)
            if sf.exists():
                sf.unlink()
        bm_hashes_before = _sha256_dir_tree(bm_dir)

        # 3a. Pure read-only adapter MUST block early unblinding before subjective score lock AND create ZERO sidecar files!
        with v4_iqes_blind_bridge.V4BlindReadOnlyAdapter(self.v4_dir, v3_data_dir=self.v3_dir) as ro_bm:
            self.assertEqual(ro_bm.count_all_and_qualified_pairs("win_mq12"), {"total_pairs": 1, "qualified_pairs": 1, "invalid_pairs": 0})
            with self.assertRaises(Invalid) as cm_unb:
                ro_bm.load_pair_with_anti_unblinding("win_mq12", "2026-12-01", require_score_locked_for_identity=True)
            self.assertIn("iqes_early_unblinding_forbidden", str(cm_unb.exception))
            # Pre-unblind metadata-only mode hides v4_slot completely!
            meta_only = ro_bm.load_pair_with_anti_unblinding("win_mq12", "2026-12-01", require_score_locked_for_identity=False)
            self.assertNotIn("v4_slot", meta_only)
            self.assertFalse(meta_only["is_unblinded"])
        # Confirm ZERO bytes changed & ZERO -wal/-shm created in benchmark/!
        self.assertEqual(_sha256_dir_tree(bm_dir), bm_hashes_before)

        # 3b. Lock subjective scores, then verify IQES blind bridge links cleanly for SAME trade_date AND blocks mismatched trade_date (P1-11)!
        run_res_1201 = self._publish_sample_formal_run(trade_date="2026-12-01", run_id="mq12_src_run_1201")
        bundle_1201 = v4_iqes_inputs.load_verified_v4_run_bundle(run_res_1201["run_dir"], require_forward_eligible=True)

        with v4_blind.V4BlindBenchmarkStore(data_dir=self.v4_dir, v3_data_dir=self.v3_dir) as bstore:
            bstore.record_blind_scores(
                window_id="win_mq12",
                trade_date="2026-12-01",
                scores_a={k: 4 for k in v4_blind.CANONICAL_WEIGHTS},
                scores_b={k: 3 for k in v4_blind.CANONICAL_WEIGHTS},
                summary_seconds_a=35.0,
                brief_minutes_a=3.5,
                summary_seconds_b=45.0,
                brief_minutes_b=4.0,
                scored_at_utc="2026-12-01T10:00:00Z",
            )

        with v4_iqes_store.V4IQESStore(self.v4_dir, v3_data_dir=self.v3_dir) as store:
            v4_iqes_inputs.ingest_verified_run_bundle_into_iqes(
                store=store,
                bundle=bundle,
                eval_run_id="eval_mq12_1229",
                run_kind="formal_audit",
                corpus_split="prospective",
                created_at_utc="2026-12-29T10:00:00Z",
            )
            v4_iqes_inputs.ingest_verified_run_bundle_into_iqes(
                store=store,
                bundle=bundle_1201,
                eval_run_id="eval_mq12_1201",
                run_kind="formal_audit",
                corpus_split="prospective",
                created_at_utc="2026-12-29T10:01:00Z",
            )
            with v4_iqes_blind_bridge.V4BlindReadOnlyAdapter(self.v4_dir, v3_data_dir=self.v3_dir) as ro_bm:
                # P1-11: Mismatched trade_date (2026-12-29 run linked to 2026-12-01 blind pair) MUST fail!
                with self.assertRaises(Invalid) as cm_mm:
                    v4_iqes_blind_bridge.link_blind_pair_to_iqes(
                        store=store,
                        blind_adapter=ro_bm,
                        window_id="win_mq12",
                        trade_date="2026-12-01",
                        eval_run_id="eval_mq12_1229",
                        itemized_evidence={"matched_ref_events": ["ref_1"]},
                        linked_at_utc="2026-12-29T10:04:00Z",
                    )
                self.assertIn("trade_date_mismatch", str(cm_mm.exception))

                # Matching trade_date (2026-12-01) succeeds cleanly!
                link = v4_iqes_blind_bridge.link_blind_pair_to_iqes(
                    store=store,
                    blind_adapter=ro_bm,
                    window_id="win_mq12",
                    trade_date="2026-12-01",
                    eval_run_id="eval_mq12_1201",
                    itemized_evidence={"matched_ref_events": ["ref_1"]},
                    linked_at_utc="2026-12-29T10:05:00Z",
                )
            self.assertEqual(link["is_unblinded"], 1)
            self.assertEqual(link["link_version"], 1)
            self.assertIsNotNone(link["score_digest"])

            # 4. SQLite immutability triggers forbid UPDATE/DELETE on iq_seals AND iq_runs!
            with self.assertRaises(sqlite3.IntegrityError):
                store.db.execute("UPDATE iq_seals SET actor = 'evil' WHERE sequence_no = 1")
            with self.assertRaises(sqlite3.IntegrityError):
                store.db.execute("DELETE FROM iq_seals WHERE sequence_no = 1")
            with self.assertRaises(sqlite3.IntegrityError):
                store.db.execute("UPDATE iq_runs SET trade_date = '2026-12-02' WHERE eval_run_id = 'eval_mq12_1201'")

            # 5. Export external trusted root checkpoint, append one more seal, verify passes; then test rewrite detection!
            cp_path = self.root / "external_trusted_root.json"
            v4_iqes_integrity.export_trusted_root_checkpoint(
                store.load_seals(),
                cp_path,
                contract_fingerprint=store.contract.fingerprint,
                exported_at_utc="2026-12-29T10:06:00Z",
            )
            store.append_seal(
                input_digest="b" * 64,
                output_digest="c" * 64,
                actor="iqes_post_cp",
                created_at_utc="2026-12-29T10:07:00Z",
            )
            full_chk = store.verify_full_integrity(trusted_checkpoint_path=cp_path)
            self.assertEqual(full_chk["status"], "OK")
            self.assertEqual(full_chk["table_count"], 23)
            self.assertEqual(full_chk["trigger_count"], 18)

            # Simulate full-DB rewrite against external trusted checkpoint -> MUST fail!
            forged_chain = [
                v4_iqes_types.SealEntry(
                    sequence_no=1,
                    schema_version=1,
                    prev_seal_hash=v4_iqes_integrity.GENESIS_SEAL_HASH,
                    input_digest="9" * 64,
                    output_digest="8" * 64,
                    actor="forger",
                    created_at_utc="2026-12-29T10:00:00Z",
                    seal_hash=v4_iqes_integrity.compute_seal_hash(
                        schema_version=1,
                        sequence_no=1,
                        prev_seal_hash=v4_iqes_integrity.GENESIS_SEAL_HASH,
                        input_digest="9" * 64,
                        output_digest="8" * 64,
                        actor="forger",
                        created_at_utc="2026-12-29T10:00:00Z",
                    ),
                )
            ]
            with self.assertRaises(Invalid):
                v4_iqes_integrity.verify_against_trusted_root_checkpoint(forged_chain, cp_path)

            # Verify sidecar-free open_readonly on IQES DB itself
            store.db.execute("PRAGMA wal_checkpoint(TRUNCATE);")
        with v4_iqes_store.V4IQESStore.open_readonly(self.v4_dir, v3_data_dir=self.v3_dir) as ro_iqes:
            self.assertEqual(ro_iqes.verify_full_integrity(trusted_checkpoint_path=cp_path)["status"], "OK")
            with self.assertRaises(Invalid):
                ro_iqes.append_seal(
                    input_digest="1" * 64,
                    output_digest="2" * 64,
                    actor="should_fail",
                    created_at_utc="2026-12-29T10:08:00Z",
                )

    def test_codex_r1_adversarial_regressions_all_p0_p1_p2(self) -> None:
        """Exhaustive adversarial regression suite closing ALL Codex gpt-6.3-astra R1 findings (P0-01, P1-01..15, P2-01..03)."""
        from unittest import mock

        # --- P2-01: Contract critical-threshold mutations MUST all be rejected ---
        fake_repo = self.root / "fake_repo_p2_1"
        shutil.copytree(REPO_ROOT / "contracts", fake_repo / "contracts")
        for fname, old, new in (
            ("v4_iqes_promotion.toml", 'product_min_event_recall_exact = "17/20"', 'product_min_event_recall_exact = "0/1"'),
            ("v4_iqes_promotion.toml", 'product_max_repeat_rate_exact = "1/10"', 'product_max_repeat_rate_exact = "1/1"'),
            ("v4_iqes_promotion.toml", '"time_travel_detected"', '"dummy_condition_replacing_time_travel"'),
        ):
            fp = fake_repo / "contracts" / fname
            orig = fp.read_text(encoding="utf-8")
            self.assertIn(old, orig)
            fp.write_text(orig.replace(old, new, 1), encoding="utf-8")
            try:
                with self.assertRaises(Invalid, msg=f"P2-01 mutation should fail: {fname}: {new}"):
                    v4_iqes_contracts.load_v4_iqes_contract(fake_repo / "contracts" / "v4_iqes_contract.toml", repo_root=fake_repo)
            finally:
                fp.write_text(orig, encoding="utf-8")

        # Prepare a valid formal run on 2026-12-29 for downstream adversarial tests
        run_res = self._publish_sample_formal_run(trade_date="2026-12-29", run_id="r1_src_run")
        run_dir = Path(run_res["run_dir"])
        bundle = v4_iqes_inputs.load_verified_v4_run_bundle(run_dir, require_forward_eligible=True)

        # --- P0-01: Offline tampering of sealed business row / INSERT OR REPLACE / unsealed rogue row MUST fail under original checkpoint! ---
        p0_dir = self.root / "iqes_p0_test"
        cp_p0 = self.root / "cp_p0.json"
        with v4_iqes_store.V4IQESStore(self.v4_dir, v3_data_dir=self.v3_dir, iqes_data_dir=p0_dir) as store:
            v4_iqes_inputs.ingest_verified_run_bundle_into_iqes(
                store=store,
                bundle=bundle,
                eval_run_id="eval_p0_1",
                run_kind="formal_audit",
                corpus_split="prospective",
                created_at_utc="2026-12-29T10:00:00Z",
            )
            store.record_metric_result(
                v4_iqes_types.MetricResult(
                    eval_run_id="eval_p0_1",
                    metric_id="IQ_Q2_RECALL_GOLD",
                    metric_version="1.0",
                    slice_id="all",
                    numerator_exact="17",
                    denominator_exact="20",
                    value_exact="17/20",
                    n_eligible=20,
                    n_evaluated=20,
                    n_missing=0,
                    status="COMPUTED",
                    population_digest="1" * 64,
                    evidence_manifest_digest="2" * 64,
                    calculation_digest="3" * 64,
                    created_at_utc="2026-12-29T10:01:00Z",
                )
            )
            # Live INSERT OR REPLACE on iq_metric_results MUST raise IntegrityError (blocked by BEFORE DELETE trigger!)
            with self.assertRaises(sqlite3.IntegrityError):
                store.db.execute(
                    """
                    INSERT OR REPLACE INTO iq_metric_results (
                        eval_run_id, metric_id, metric_version, slice_id,
                        numerator_exact, denominator_exact, value_exact,
                        n_eligible, n_evaluated, n_missing, status,
                        population_digest, evidence_manifest_digest, calculation_digest, created_at_utc
                    ) VALUES ('eval_p0_1', 'IQ_Q2_RECALL_GOLD', '1.0', 'all', '20', '20', '1', 20, 20, 0, 'COMPUTED', ?, ?, ?, '2026-12-29T10:01:00Z')
                    """,
                    ("1" * 64, "2" * 64, "3" * 64),
                )
            v4_iqes_integrity.export_trusted_root_checkpoint(
                store.load_seals(),
                cp_p0,
                contract_fingerprint=store.contract.fingerprint,
                exported_at_utc="2026-12-29T10:02:00Z",
            )
            self.assertEqual(store.verify_full_integrity(trusted_checkpoint_path=cp_p0)["status"], "OK")

        # Simulate out-of-band SQLite edit on iq_runs.trade_date while preserving original checkpoint!
        raw_conn = sqlite3.connect(str(p0_dir / "iqes.sqlite3"))
        try:
            trig_sql = raw_conn.execute(
                "SELECT sql FROM sqlite_master WHERE type='trigger' AND name='trg_iq_runs_no_update'"
            ).fetchone()[0]
            raw_conn.execute("DROP TRIGGER trg_iq_runs_no_update")
            raw_conn.execute("UPDATE iq_runs SET trade_date = '2026-12-01' WHERE eval_run_id = 'eval_p0_1'")
            raw_conn.execute(trig_sql)
            raw_conn.commit()
        finally:
            raw_conn.close()
        with v4_iqes_store.V4IQESStore.open_readonly(self.v4_dir, v3_data_dir=self.v3_dir, iqes_data_dir=p0_dir) as ro_p0:
            with self.assertRaises(Invalid) as cm_p0:
                ro_p0.verify_full_integrity(trusted_checkpoint_path=cp_p0)
            self.assertIn("iqes_sealed_business_row_tampered:iq_runs:eval_p0_1", str(cm_p0.exception))

        # --- P1-01: DB file symlink / non-regular target MUST be rejected before opening SQLite ---
        p1_01_dir = self.root / "iqes_p1_01"
        p1_01_dir.mkdir(parents=True, exist_ok=True)
        (p1_01_dir / "iqes.sqlite3").mkdir()  # directory where DB file should be -> not regular file!
        with self.assertRaises(Invalid) as cm_01a:
            v4_iqes_store.V4IQESStore(self.v4_dir, v3_data_dir=self.v3_dir, iqes_data_dir=p1_01_dir)
        self.assertIn("not_regular_file", str(cm_01a.exception))
        shutil.rmtree(p1_01_dir)
        p1_01_dir.mkdir(parents=True, exist_ok=True)
        (p1_01_dir / "iqes.sqlite3").write_bytes(b"")
        with mock.patch.object(
            v4_iqes_integrity,
            "_is_symlink_or_junction",
            side_effect=lambda p: Path(p).name == "iqes.sqlite3",
        ):
            with self.assertRaises(Invalid) as cm_01b:
                v4_iqes_integrity.assert_safe_sqlite_file_targets(p1_01_dir, p1_01_dir / "iqes.sqlite3")
            self.assertIn("symlink_or_junction_forbidden", str(cm_01b.exception))

        # --- P1-02: Uncheckpointed WAL with MISSING -shm MUST yield full WAL visibility & ZERO sidecar creation! ---
        v4_p102 = self.root / "v4_p102"
        v4_p102.mkdir(parents=True, exist_ok=True)
        bm_p102 = v4_p102 / "benchmark"
        sched_20 = [
            "2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04", "2026-12-07",
            "2026-12-08", "2026-12-09", "2026-12-10", "2026-12-11", "2026-12-14",
            "2026-12-15", "2026-12-16", "2026-12-17", "2026-12-18", "2026-12-21",
            "2026-12-22", "2026-12-23", "2026-12-24", "2026-12-25", "2026-12-28",
        ]
        bstore = v4_blind.V4BlindBenchmarkStore(data_dir=v4_p102, v3_data_dir=self.v3_dir)
        # Disable auto-checkpoint so new rows live strictly in -wal!
        bstore.db.execute("PRAGMA wal_autocheckpoint = 0;")
        bstore.create_window(
            window_id="win_p102",
            competitor_name="ChatGPT Scheduled Tasks",
            competitor_config={"model": "gpt-5", "cutoff_rule": "17:30", "prompt_version": "p1", "web_search_enabled": True, "memory_enabled": True},
            formal_v4_version="v4.0-w01",
            scheduled_trade_dates=sched_20,
            created_at_utc="2026-12-01T08:00:00Z",
        )
        bstore.register_day_prerequisites(
            window_id="win_p102",
            trade_date="2026-12-01",
            user_known_items=["已知项"],
            reference_events=[{"event_key": "ref_p102", "title": "半导体政策", "source_basis": "官方", "known_before_cutoff": True}],
            locked_at_utc="2026-12-01T09:00:00Z",
        )
        bstore.seal_pair_and_blind(
            window_id="win_p102",
            trade_date="2026-12-01",
            cutoff_utc="2026-12-01T09:30:00Z",
            v4_version="v4.0-w01",
            v4_raw_text="当日半导体政策落地催化产业链预期。",
            comp_raw_text="市场分化震荡。",
            sealed_at_utc="2026-12-01T09:35:00Z",
            rng_bit=lambda: 0,
        )
        # Copy DB + non-empty -wal WITHOUT -shm into a separate WAL-only-missing-SHM directory to simulate crash/uncheckpointed state!
        v4_p102_walonly = self.root / "v4_p102_walonly"
        bm_walonly = v4_p102_walonly / "benchmark"
        bm_walonly.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(bm_p102 / "blind_benchmark.sqlite3", bm_walonly / "blind_benchmark.sqlite3")
        shutil.copyfile(bm_p102 / "blind_benchmark.sqlite3-wal", bm_walonly / "blind_benchmark.sqlite3-wal")
        bstore.close()
        self.assertFalse((bm_walonly / "blind_benchmark.sqlite3-shm").exists())
        self.assertGreater((bm_walonly / "blind_benchmark.sqlite3-wal").stat().st_size, 0)
        bm_wal_before = _sha256_dir_tree(bm_walonly)
        with v4_iqes_blind_bridge.V4BlindReadOnlyAdapter(v4_p102_walonly, v3_data_dir=self.v3_dir) as ro_wal:
            # Must read uncheckpointed WAL rows accurately!
            self.assertEqual(ro_wal.count_all_and_qualified_pairs("win_p102")["qualified_pairs"], 1)
            meta_wal = ro_wal.load_pair_with_anti_unblinding("win_p102", "2026-12-01", require_score_locked_for_identity=False)
            self.assertEqual(meta_wal["trade_date"], "2026-12-01")
        # Source directory MUST have ZERO -shm created and ZERO bytes changed!
        self.assertFalse((bm_walonly / "blind_benchmark.sqlite3-shm").exists())
        self.assertEqual(_sha256_dir_tree(bm_walonly), bm_wal_before)

        # --- P1-03 & P1-04 & P1-07 & P1-08 & P1-10: Atomicity, rollback, freeze bounds, cross-split & metric denominator ---
        p1_store_dir = self.root / "iqes_p1_tx"
        with v4_iqes_store.V4IQESStore(self.v4_dir, v3_data_dir=self.v3_dir, iqes_data_dir=p1_store_dir) as store:
            # P1-03: Seal head at 10:00:00Z, reject 09:59:59Z run -> MUST roll back so subsequent seal never commits rejected run!
            store.append_seal(input_digest="a" * 64, output_digest="b" * 64, actor="init", created_at_utc="2026-12-29T10:00:00Z")
            with self.assertRaises(Invalid) as cm_03:
                store.register_eval_run(
                    eval_run_id="eval_should_rollback",
                    v4_contract_fingerprint=bundle.v4_contract_fingerprint,
                    run_kind="dev_eval",
                    corpus_split="dev",
                    source_record_kind="drill",
                    source_replay_tag="backfill_assisted_replay",
                    eligible_for_forward_stats=False,
                    source_run_id="src_rb_1",
                    trade_date="2026-12-22",
                    as_of_utc="2026-12-22T09:30:00Z",
                    config={},
                    input_root_digest="c" * 64,
                    created_at_utc="2026-12-29T09:59:59Z",
                )
            self.assertIn("non_monotonic_timestamp", str(cm_03.exception))
            store.append_seal(input_digest="d" * 64, output_digest="e" * 64, actor="after_rb", created_at_utc="2026-12-29T10:01:00Z")
            self.assertIsNone(
                store.db.execute("SELECT 1 FROM iq_runs WHERE eval_run_id = 'eval_should_rollback'").fetchone()
            )

            # P1-04: Empty artifacts rejected AND mid-bundle failure on 2nd artifact rolls back entire transaction!
            with self.assertRaises(Invalid) as cm_empty_art:
                store.register_eval_run_with_artifacts(
                    eval_run_id="eval_empty_arts",
                    v4_contract_fingerprint=bundle.v4_contract_fingerprint,
                    run_kind="formal_audit",
                    corpus_split="prospective",
                    source_record_kind="formal",
                    source_replay_tag="point_in_time",
                    eligible_for_forward_stats=True,
                    source_run_id=bundle.run_id,
                    trade_date=bundle.trade_date,
                    as_of_utc=bundle.as_of_utc,
                    config={},
                    input_root_digest=bundle.input_root_digest,
                    artifacts=[],
                    created_at_utc="2026-12-29T10:02:00Z",
                )
            self.assertIn("empty_artifacts_forbidden", str(cm_empty_art.exception))

            bad_six = [
                {
                    "artifact_id": "art_dup_1" if i < 2 else f"art_ok_{i}",
                    "artifact_role": fname.replace(".", "_"),
                    "relative_name": fname,
                    "byte_size": 10,
                    "content_sha256": f"{i}" * 64,
                    "created_at_utc": "2026-12-29T10:02:00Z",
                }
                for i, fname in enumerate(v4_iqes_contracts.EXPECTED_PUBLISHED_ARTIFACTS)
            ]
            with self.assertRaises(Invalid):
                store.register_eval_run_with_artifacts(
                    eval_run_id="eval_atomic_retry",
                    v4_contract_fingerprint=bundle.v4_contract_fingerprint,
                    run_kind="formal_audit",
                    corpus_split="prospective",
                    source_record_kind="formal",
                    source_replay_tag="point_in_time",
                    eligible_for_forward_stats=True,
                    source_run_id=bundle.run_id,
                    trade_date=bundle.trade_date,
                    as_of_utc=bundle.as_of_utc,
                    config={},
                    input_root_digest=bundle.input_root_digest,
                    artifacts=bad_six,
                    created_at_utc="2026-12-29T10:02:00Z",
                )
            self.assertEqual(store.db.execute("SELECT COUNT(*) FROM iq_runs WHERE eval_run_id = 'eval_atomic_retry'").fetchone()[0], 0)
            self.assertEqual(store.db.execute("SELECT COUNT(*) FROM iq_artifacts WHERE eval_run_id = 'eval_atomic_retry'").fetchone()[0], 0)
            # Clean retry with exact same eval_run_id now succeeds atomically!
            v4_iqes_inputs.ingest_verified_run_bundle_into_iqes(
                store=store,
                bundle=bundle,
                eval_run_id="eval_atomic_retry",
                run_kind="formal_audit",
                corpus_split="prospective",
                created_at_utc="2026-12-29T10:02:00Z",
            )
            self.assertEqual(store.db.execute("SELECT COUNT(*) FROM iq_artifacts WHERE eval_run_id = 'eval_atomic_retry'").fetchone()[0], 6)

            # P1-07: Gold event frozen AFTER gold_set frozen_at_utc MUST fail!
            with self.assertRaises(Invalid) as cm_07:
                store.register_gold_set_and_events(
                    gold_set_id="gs_p107",
                    corpus_split="dev",
                    trade_date="2026-12-23",
                    scope_description="P1-07 test",
                    selection_rule={"mode": "test"},
                    frozen_at_utc="2026-12-23T09:00:00Z",
                    annotator_mode="single_human_gold",
                    events=[
                        {
                            "gold_event_id": "ge_p107_late",
                            "event_chain_id": "CHAIN_107",
                            "company_key": "COMP_107",
                            "policy_theme_key": "THEME_107",
                            "subject": "半导体",
                            "predicate_summary": "事后冻结事件",
                            "materiality_level": "M3",
                            "rationale_codes": ["POLICY_SCOPE_TIMING_ENFORCEMENT_CHANGE"],
                            "gold_status": "GOLD_CONFIRMED",
                            "first_public_at_utc": "2026-12-23T10:00:00Z",
                            "frozen_at_utc": "2026-12-23T10:01:00Z",
                            "source_version_ref": "src_107",
                        }
                    ],
                )
            self.assertIn("gold_event_frozen_after_set_freeze", str(cm_07.exception))

            # P1-08: Same source_run_id / input_root_digest / trade_date across dev & sealed_holdout MUST fail!
            store.register_eval_run(
                eval_run_id="eval_dev_108",
                v4_contract_fingerprint=bundle.v4_contract_fingerprint,
                run_kind="dev_eval",
                corpus_split="dev",
                source_record_kind="drill",
                source_replay_tag="backfill_assisted_replay",
                eligible_for_forward_stats=False,
                source_run_id="src_108_shared",
                trade_date="2026-12-24",
                as_of_utc="2026-12-24T09:30:00Z",
                config={},
                input_root_digest="7" * 64,
                created_at_utc="2026-12-29T10:03:00Z",
            )
            with self.assertRaises(Invalid) as cm_08:
                store.register_eval_run(
                    eval_run_id="eval_holdout_108",
                    v4_contract_fingerprint=bundle.v4_contract_fingerprint,
                    run_kind="holdout_eval",
                    corpus_split="sealed_holdout",
                    source_record_kind="drill",
                    source_replay_tag="backfill_assisted_replay",
                    eligible_for_forward_stats=False,
                    source_run_id="src_108_shared",
                    trade_date="2026-12-24",
                    as_of_utc="2026-12-24T09:30:00Z",
                    config={},
                    input_root_digest="7" * 64,
                    created_at_utc="2026-12-29T10:04:00Z",
                )
            self.assertIn("cross_split", str(cm_08.exception))

            # P1-10: Shrunk denominator & fractional count numerator on count-based metrics MUST fail!
            for n_miss in (0, 19):
                with self.assertRaises(Invalid):
                    store.record_metric_result(
                        v4_iqes_types.MetricResult(
                            eval_run_id="eval_atomic_retry",
                            metric_id="IQ_Q2_RECALL_GOLD",
                            metric_version="1.0",
                            slice_id=f"shrunk_{n_miss}",
                            numerator_exact="1",
                            denominator_exact="1",
                            value_exact="1",
                            n_eligible=20,
                            n_evaluated=1,
                            n_missing=n_miss,
                            status="COMPUTED",
                            population_digest="1" * 64,
                            evidence_manifest_digest="2" * 64,
                            calculation_digest="3" * 64,
                            created_at_utc="2026-12-29T10:05:00Z",
                        )
                    )
            # Non-integer numerator for count metric (e.g. 33/2 / 20 = 33/40) MUST fail!
            with self.assertRaises(Invalid):
                store.record_metric_result(
                    v4_iqes_types.MetricResult(
                        eval_run_id="eval_atomic_retry",
                        metric_id="IQ_Q2_RECALL_GOLD",
                        metric_version="1.0",
                        slice_id="frac_num",
                        numerator_exact="33/2",
                        denominator_exact="20",
                        value_exact="33/40",
                        n_eligible=20,
                        n_evaluated=20,
                        n_missing=0,
                        status="COMPUTED",
                        population_digest="1" * 64,
                        evidence_manifest_digest="2" * 64,
                        calculation_digest="3" * 64,
                        created_at_utc="2026-12-29T10:05:00Z",
                    )
                )
            # IQ_Q3_ENTAILMENT_E34_RATE (UNRESOLVED_counted_in_denominator) cannot drop 19 items into n_missing to claim 1/1!
            with self.assertRaises(Invalid):
                store.record_metric_result(
                    v4_iqes_types.MetricResult(
                        eval_run_id="eval_atomic_retry",
                        metric_id="IQ_Q3_ENTAILMENT_E34_RATE",
                        metric_version="1.0",
                        slice_id="shrunk_e34",
                        numerator_exact="1",
                        denominator_exact="1",
                        value_exact="1",
                        n_eligible=20,
                        n_evaluated=1,
                        n_missing=19,
                        status="COMPUTED",
                        population_digest="1" * 64,
                        evidence_manifest_digest="2" * 64,
                        calculation_digest="3" * 64,
                        created_at_utc="2026-12-29T10:05:00Z",
                    )
                )
            self.assertEqual(store.verify_full_integrity()["status"], "OK")

        # --- P1-05 & P1-06: Self-declared backfill evidence, missing/null registry entry, Layer 2 / failed guard_report ---
        def _resign_copied_bundle(mutator) -> Path:
            d = Path(tempfile.mkdtemp(dir=str(self.root), prefix="mut_bundle_"))
            shutil.copytree(run_dir, d, dirs_exist_ok=True)
            manifest = json.loads((d / "publish_manifest.json").read_text(encoding="utf-8"))
            snap = json.loads((d / "snapshot.json").read_text(encoding="utf-8"))
            rev_audit = json.loads((d / "review_audit.json").read_text(encoding="utf-8"))
            ev_rec = json.loads((d / "eval.json").read_text(encoding="utf-8"))
            mutator(manifest, snap, rev_audit, ev_rec)
            # Re-sign snapshot, review_result, eval_record, and manifest SHA-256s to simulate forged coherent bundle!
            sid, sdig = recompute_snapshot_identity(snap)
            snap["snapshot_id"] = sid
            snap["snapshot_digest"] = sdig
            manifest["snapshot_id"] = sid
            manifest["snapshot_digest"] = sdig
            rev_res = rev_audit["review_result"]
            rev_res["snapshot_id"] = sid
            rev_res["snapshot_digest"] = sdig
            rev_body = {k: v for k, v in rev_res.items() if k != "review_digest"}
            rev_res["review_digest"] = digest(rev_body)
            rev_audit["guard_report"]["snapshot_id"] = sid
            rev_audit["guard_report"]["snapshot_digest"] = sdig
            ev_rec["snapshot_id"] = sid
            ev_rec["snapshot_digest"] = sdig
            ev_rec["review_digest"] = rev_res["review_digest"]
            ev_body = {k: v for k, v in ev_rec.items() if k != "eval_digest"}
            ev_rec["eval_digest"] = digest(ev_body)

            for fname, obj in (("snapshot.json", snap), ("review_audit.json", rev_audit), ("eval.json", ev_rec)):
                raw = json.dumps(obj, ensure_ascii=False, sort_keys=True, indent=2).encode("utf-8")
                (d / fname).write_bytes(raw)
                manifest["artifacts_sha256"][fname] = hashlib.sha256(raw).hexdigest()
            (d / "publish_manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, sort_keys=True, indent=2), encoding="utf-8")
            return d

        # P1-05a: Self-declared backfill market evidence inside point_in_time formal snapshot
        d_05a = _resign_copied_bundle(
            lambda m, s, r, e: s["evidence_registry"].__setitem__(
                "EV_FAKE_BF",
                {
                    "evidence_kind": "market",
                    "replay_tag": "backfill_assisted_replay",
                    "backfill_assisted": True,
                    "published_at_utc": "2026-12-29T09:00:00Z",
                    "received_at_utc": "2026-12-30T12:00:00Z",
                },
            )
        )
        with self.assertRaises(Invalid):
            v4_iqes_inputs.load_verified_v4_run_bundle(d_05a, require_forward_eligible=True)

        # P1-05b: Missing received_at_utc & null entry
        d_05b = _resign_copied_bundle(lambda m, s, r, e: s["evidence_registry"].__setitem__("EV_NULL", None))
        with self.assertRaises(Invalid):
            v4_iqes_inputs.load_verified_v4_run_bundle(d_05b, require_forward_eligible=True)

        # P1-06a: Layer 2 eval.json sneaking into Layer 1 IQES
        d_06a = _resign_copied_bundle(lambda m, s, r, e: e.__setitem__("layer_id", "personal_directional_extension"))
        with self.assertRaises(Invalid) as cm_06a:
            v4_iqes_inputs.load_verified_v4_run_bundle(d_06a, require_forward_eligible=True)
        self.assertIn("non_layer1_eval_forbidden", str(cm_06a.exception))

        # P1-06b: eval.json guard_passed=False or record_kind=drill
        d_06b = _resign_copied_bundle(lambda m, s, r, e: e.__setitem__("guard_passed", False))
        with self.assertRaises(Invalid):
            v4_iqes_inputs.load_verified_v4_run_bundle(d_06b, require_forward_eligible=True)

        # P1-06c: guard_report sub-defense failed while top-level passed=True
        def _break_subdefense(m, s, r, e):
            r["guard_report"]["defenses"]["no_time_travel"] = {"passed": False, "errors": ["fake_tt"]}

        d_06c = _resign_copied_bundle(_break_subdefense)
        with self.assertRaises(Invalid) as cm_06c:
            v4_iqes_inputs.load_verified_v4_run_bundle(d_06c, require_forward_eligible=True)
        self.assertIn("guard_report_internal_inconsistency", str(cm_06c.exception))

        # --- P1-09: Negative funnel counts & filtered_noise duplicated in selected_radar MUST fail ---
        bad_neg = v4_iqes_inputs.thaw_frozen_mapping(bundle.snapshot)
        bad_neg["events_analysis"]["total_input_events"] = -1
        bad_neg["events_analysis"]["dedup_merged_count"] = -1
        with self.assertRaises(Invalid):
            v4_iqes_inputs.verify_denominator_conservation(bad_neg)

        bad_bucket = v4_iqes_inputs.thaw_frozen_mapping(bundle.snapshot)
        noise_cand = {"event_id": "EV_NOISE_1", "decision": "filtered_noise"}
        bad_bucket["events_analysis"]["all_candidates"] = [noise_cand]
        bad_bucket["events_analysis"]["total_evaluated_candidates"] = 1
        bad_bucket["events_analysis"]["total_input_events"] = 1
        bad_bucket["events_analysis"]["dedup_merged_count"] = 0
        bad_bucket["events_analysis"]["filtered_noise_count"] = 1
        bad_bucket["events_analysis"]["unverified_queue_count"] = 0
        bad_bucket["events_analysis"]["no_a_share_transmission_count"] = 0
        bad_bucket["events_analysis"]["selected_radar"] = [noise_cand, noise_cand]
        with self.assertRaises(Invalid):
            v4_iqes_inputs.verify_denominator_conservation(bad_bucket)

        # --- P1-12 & P2-02: Tampered option_a_masked / is_qualified_pair MUST fail; versioned append-only blind link evolution works! ---
        v4_p112 = self.root / "v4_p112"
        v4_p112.mkdir(parents=True, exist_ok=True)
        with v4_blind.V4BlindBenchmarkStore(data_dir=v4_p112, v3_data_dir=self.v3_dir) as bs12:
            bs12.create_window(
                window_id="win_p112",
                competitor_name="ChatGPT Scheduled Tasks",
                competitor_config={"model": "gpt-5", "cutoff_rule": "17:30", "prompt_version": "p1", "web_search_enabled": True, "memory_enabled": True},
                formal_v4_version="v4.0-w01",
                scheduled_trade_dates=sched_20,
                created_at_utc="2026-12-01T08:00:00Z",
            )
            bs12.register_day_prerequisites(
                window_id="win_p112",
                trade_date="2026-12-01",
                user_known_items=["已知项"],
                reference_events=[{"event_key": "ref_112", "title": "政策", "source_basis": "官方", "known_before_cutoff": True}],
                locked_at_utc="2026-12-01T09:00:00Z",
            )
            bs12.seal_pair_and_blind(
                window_id="win_p112",
                trade_date="2026-12-01",
                cutoff_utc="2026-12-01T09:30:00Z",
                v4_version="v4.0-w01",
                v4_raw_text="内容A",
                comp_raw_text="内容B",
                sealed_at_utc="2026-12-01T09:35:00Z",
                rng_bit=lambda: 0,
            )
        # Copy DB & tamper option_a_masked while preserving pair_digest -> MUST fail in BOTH load_pair AND count_all_and_qualified_pairs!
        v4_p112_tamp = self.root / "v4_p112_tamp"
        shutil.copytree(v4_p112, v4_p112_tamp)
        tc = sqlite3.connect(str(v4_p112_tamp / "benchmark" / "blind_benchmark.sqlite3"))
        try:
            tc.execute("UPDATE v4_benchmark_pairs SET option_a_masked = '这是V4系统泄密提示' WHERE window_id = 'win_p112'")
            tc.commit()
        finally:
            tc.close()
        with v4_iqes_blind_bridge.V4BlindReadOnlyAdapter(v4_p112_tamp, v3_data_dir=self.v3_dir) as ro_tamp:
            with self.assertRaises(Invalid) as cm_12a:
                ro_tamp.load_pair_with_anti_unblinding("win_p112", "2026-12-01", require_score_locked_for_identity=False)
            self.assertIn("masked_text_tampered", str(cm_12a.exception))
            with self.assertRaises(Invalid) as cm_12b:
                ro_tamp.count_all_and_qualified_pairs("win_p112")
            self.assertIn("masked_text_tampered", str(cm_12b.exception))

        # P2-02: Append-only blind link evolution (v1 pre-unblind -> v2 score-locked)
        run_1201 = self._publish_sample_formal_run(trade_date="2026-12-01", run_id="p2_02_run_1201")
        bundle_1201 = v4_iqes_inputs.load_verified_v4_run_bundle(run_1201["run_dir"], require_forward_eligible=True)
        with v4_iqes_store.V4IQESStore(v4_p112, v3_data_dir=self.v3_dir) as st_p2:
            v4_iqes_inputs.ingest_verified_run_bundle_into_iqes(
                store=st_p2,
                bundle=bundle_1201,
                eval_run_id="eval_p2_1201",
                run_kind="formal_audit",
                corpus_split="prospective",
                created_at_utc="2026-12-01T09:40:00Z",
            )
            with v4_iqes_blind_bridge.V4BlindReadOnlyAdapter(v4_p112, v3_data_dir=self.v3_dir) as ro_1:
                l1 = v4_iqes_blind_bridge.link_blind_pair_to_iqes(
                    store=st_p2,
                    blind_adapter=ro_1,
                    window_id="win_p112",
                    trade_date="2026-12-01",
                    eval_run_id="eval_p2_1201",
                    itemized_evidence={"stage": "pre_unblind"},
                    linked_at_utc="2026-12-01T09:45:00Z",
                    allow_pre_unblind_metadata_only=True,
                )
            self.assertEqual(l1["link_version"], 1)
            self.assertEqual(l1["is_unblinded"], 0)
            with v4_blind.V4BlindBenchmarkStore(data_dir=v4_p112, v3_data_dir=self.v3_dir) as bs12:
                bs12.record_blind_scores(
                    window_id="win_p112",
                    trade_date="2026-12-01",
                    scores_a={k: 4 for k in v4_blind.CANONICAL_WEIGHTS},
                    scores_b={k: 3 for k in v4_blind.CANONICAL_WEIGHTS},
                    summary_seconds_a=30.0,
                    brief_minutes_a=3.0,
                    summary_seconds_b=40.0,
                    brief_minutes_b=4.0,
                    scored_at_utc="2026-12-01T10:00:00Z",
                )
            with v4_iqes_blind_bridge.V4BlindReadOnlyAdapter(v4_p112, v3_data_dir=self.v3_dir) as ro_2:
                l2 = v4_iqes_blind_bridge.link_blind_pair_to_iqes(
                    store=st_p2,
                    blind_adapter=ro_2,
                    window_id="win_p112",
                    trade_date="2026-12-01",
                    eval_run_id="eval_p2_1201",
                    itemized_evidence={"stage": "score_locked"},
                    linked_at_utc="2026-12-01T10:05:00Z",
                )
            self.assertEqual(l2["link_version"], 2)
            self.assertEqual(l2["supersedes_link_id"], l1["link_id"])
            self.assertEqual(l2["is_unblinded"], 1)
            self.assertEqual(st_p2.verify_full_integrity()["status"], "OK")

        # --- P1-13, P1-14, P1-15: Judge self-support blocked, task binding conflict blocked, unhashable decision=[] persisted as rejected! ---
        p1_judge_dir = self.root / "iqes_p1_judge"
        pkt = {
            "schema_version": "iqes.packet.v1",
            "task_id": "TASK_R1_0001",
            "mode": "absolute",
            "dimension": "factual_support",
            "rubric_version": "R1",
            "documents": [{"doc_id": "TARGET", "text": "半导体设备招标50亿元，需求大幅增长。"}],
            "evidence": [{"evidence_id": "EV_1", "text": "官方招标公告显示晶圆厂采购额为50亿元。"}],
        }
        # P1-13: Same TARGET span acting as BOTH CLAIM and SUPPORT without any EV_* independent evidence -> MUST fail!
        self_support_receipt = {
            "schema_version": "iqes.verdict.v1",
            "task_id": "TASK_R1_0001",
            "dimension": "factual_support",
            "mode": "absolute",
            "decision": 4,
            "reason_codes": ["SUPPORTED"],
            "spans": [
                {"doc_id": "TARGET", "start": 0, "end": 11, "quote": "半导体设备招标50亿元", "relation": "CLAIM"},
                {"doc_id": "TARGET", "start": 0, "end": 11, "quote": "半导体设备招标50亿元", "relation": "SUPPORT"},
            ],
        }
        with self.assertRaises(Invalid) as cm_13:
            v4_iqes_judge_schema.validate_judge_verdict_receipt(self_support_receipt, sealed_packet=pkt)
        self.assertIn("self_referential", str(cm_13.exception))

        # Different TARGET slice used as SUPPORT (still no EV_*) -> MUST ALSO fail!
        target_only_support = {
            **self_support_receipt,
            "spans": [
                {"doc_id": "TARGET", "start": 0, "end": 11, "quote": "半导体设备招标50亿元", "relation": "CLAIM"},
                {"doc_id": "TARGET", "start": 12, "end": 18, "quote": "需求大幅增长", "relation": "SUPPORT"},
            ],
        }
        with self.assertRaises(Invalid) as cm_13b:
            v4_iqes_judge_schema.validate_judge_verdict_receipt(target_only_support, sealed_packet=pkt)
        self.assertIn("independent_ev_support", str(cm_13b.exception))

        # P1-15: Unhashable decision=[] MUST NOT raise TypeError, MUST persist as auditable rejected vote!
        unhashable_decision_receipt = {
            "schema_version": "iqes.verdict.v1",
            "task_id": "TASK_R1_0001",
            "dimension": "factual_support",
            "mode": "absolute",
            "decision": [],
            "reason_codes": ["SUPPORTED"],
            "spans": [],
        }
        with v4_iqes_store.V4IQESStore(self.v4_dir, v3_data_dir=self.v3_dir, iqes_data_dir=p1_judge_dir) as jstore:
            v4_iqes_inputs.ingest_verified_run_bundle_into_iqes(
                store=jstore,
                bundle=bundle,
                eval_run_id="eval_j_1",
                run_kind="formal_audit",
                corpus_split="prospective",
                created_at_utc="2026-12-29T10:00:00Z",
            )
            rej_list = v4_iqes_judge_schema.record_judge_task_and_vote_with_audit(
                store=jstore,
                eval_run_id="eval_j_1",
                sealed_packet=pkt,
                packet_order="TARGET",
                identity_map={"TARGET": "V4"},
                judge_id="judge_list_dec",
                judge_role="J1_INDEPENDENT_RESEARCH",
                model_family="openai-gpt-6.3-astra",
                raw_receipt=unhashable_decision_receipt,
                created_at_utc="2026-12-29T10:05:00Z",
            )
            self.assertFalse(rej_list["receipt_valid"])
            self.assertIn("invalid_decision_type", str(rej_list["rejection_reason"]))

            # P1-14: Second judge passing wrong eval_run_id OR tampered identity_map for existing task_id MUST fail!
            with self.assertRaises(Invalid) as cm_14a:
                v4_iqes_judge_schema.record_judge_task_and_vote_with_audit(
                    store=jstore,
                    eval_run_id="NON_EXISTENT_RUN",
                    sealed_packet=pkt,
                    packet_order="TARGET",
                    identity_map={"TARGET": "OTHER"},
                    judge_id="judge_2_bad_run",
                    judge_role="J2_INDEPENDENT_PROSE",
                    model_family="anthropic-claude",
                    raw_receipt=unhashable_decision_receipt,
                    created_at_utc="2026-12-29T10:06:00Z",
                )
            self.assertIn("unknown_eval_run", str(cm_14a.exception))
            with self.assertRaises(Invalid) as cm_14b:
                v4_iqes_judge_schema.record_judge_task_and_vote_with_audit(
                    store=jstore,
                    eval_run_id="eval_j_1",
                    sealed_packet=pkt,
                    packet_order="TARGET",
                    identity_map={"TARGET": "TAMPERED_COMPETITOR"},
                    judge_id="judge_2_bad_map",
                    judge_role="J2_INDEPENDENT_PROSE",
                    model_family="anthropic-claude",
                    raw_receipt=unhashable_decision_receipt,
                    created_at_utc="2026-12-29T10:06:00Z",
                )
            self.assertIn("sealed_task_binding_conflict", str(cm_14b.exception))
            self.assertEqual(jstore.verify_full_integrity()["status"], "OK")

        # --- P2-03: Capacity guard includes DB + WAL + SHM bytes & SQLite max_page_count ---
        p2_cap_dir = self.root / "iqes_p2_cap"
        with v4_iqes_store.V4IQESStore(
            self.v4_dir,
            v3_data_dir=self.v3_dir,
            iqes_data_dir=p2_cap_dir,
            max_db_bytes=512 * 1024,
        ) as cap_store:
            # 1) Pre-write budget guard catches estimated overflow
            with self.assertRaises(Invalid) as cm_cap:
                cap_store._enforce_db_size_budget(additional_estimate_bytes=600 * 1024)
            self.assertIn("capacity_limit_reached", str(cm_cap.exception))
            self.assertGreater(cap_store.total_storage_bytes(), 0)
            # 2) Engine-level PRAGMA max_page_count catches single-transaction growth beyond max_db_bytes!
            with self.assertRaises(Invalid) as cm_cap2:
                cap_store.register_eval_run(
                    eval_run_id="eval_huge_payload",
                    v4_contract_fingerprint=bundle.v4_contract_fingerprint,
                    run_kind="dev_eval",
                    corpus_split="dev",
                    source_record_kind="drill",
                    source_replay_tag="backfill_assisted_replay",
                    eligible_for_forward_stats=False,
                    source_run_id="src_huge",
                    trade_date="2026-12-25",
                    as_of_utc="2026-12-25T09:30:00Z",
                    config={"blob": "X" * (600 * 1024)},
                    input_root_digest="5" * 64,
                    created_at_utc="2026-12-29T10:10:00Z",
                )
            self.assertIn("capacity_limit_reached", str(cm_cap2.exception))

    def test_codex_r2_adversarial_regressions_all_11_p1_and_3_p2(self) -> None:
        """Close every Codex gpt-6.3-astra R2 finding (all 11 P1s + 3 P2s) with exact reproducible negative tests."""
        import os
        from unittest import mock

        # 1. R2 P2-01: Judges contract calibration thresholds cannot be weakened to 0 or 100%!
        fake_repo = self.root / "fake_repo_r2_p2"
        shutil.copytree(REPO_ROOT / "contracts", fake_repo / "contracts")
        for old, new in (
            ('min_major_fact_error_recall_exact = "19/20"', 'min_major_fact_error_recall_exact = "0/1"'),
            ('min_valid_receipt_coverage_exact = "19/20"', 'min_valid_receipt_coverage_exact = "0/1"'),
            ('max_identity_flip_rate_exact = "1/20"', 'max_identity_flip_rate_exact = "1/1"'),
        ):
            jf = fake_repo / "contracts" / "v4_iqes_judges.toml"
            orig = jf.read_text(encoding="utf-8")
            jf.write_text(orig.replace(old, new, 1), encoding="utf-8")
            try:
                with self.assertRaises(Invalid):
                    v4_iqes_contracts.load_v4_iqes_contract(fake_repo / "contracts" / "v4_iqes_contract.toml", repo_root=fake_repo)
            finally:
                jf.write_text(orig, encoding="utf-8")

        # 2. R2 P1-01: Hardlinked DB file (st_nlink > 1) MUST be rejected (real OS hardlink)!
        hl_dir = self.root / "hl_iqes"
        hl_dir.mkdir(parents=True, exist_ok=True)
        ext_target = self.root / "external_history_db.sqlite3"
        ext_target.write_bytes(b"sqlite")
        hl_db = hl_dir / "iqes.sqlite3"
        os.link(ext_target, hl_db)
        with self.assertRaises(Invalid) as cm_hl:
            v4_iqes_integrity.assert_safe_sqlite_file_targets(hl_dir, hl_db)
        self.assertIn("hardlink_forbidden", str(cm_hl.exception))

        # 3. R2 P1-02: Concurrent checkpoint mutating source WAL during copy MUST fail closed instead of opening stale snapshot!
        wal_race_dir = self.root / "wal_race"
        wal_race_dir.mkdir(parents=True, exist_ok=True)
        race_db = wal_race_dir / "test.sqlite3"
        c_init = sqlite3.connect(str(race_db))
        c_init.execute("PRAGMA journal_mode=WAL;")
        c_init.execute("CREATE TABLE t (x INTEGER);")
        c_init.execute("INSERT INTO t VALUES (1);")
        c_init.commit()
        c_init.close()
        (wal_race_dir / "test.sqlite3-wal").write_bytes(b"walbytes")
        sig_seq = [
            ((True, 4096, 1, 1, 1), (True, 8, 1, 2, 1), (False, 0, 0, 0, 0)),
            ((True, 8192, 2, 1, 1), (False, 0, 0, 0, 0), (False, 0, 0, 0, 0)),
        ] * 4
        with mock.patch.object(v4_iqes_integrity, "_sqlite_triplet_stat_sig", side_effect=sig_seq):
            with self.assertRaises(Invalid) as cm_race:
                v4_iqes_integrity.open_sqlite_zero_sidecar_readonly(race_db, allowed_root=wal_race_dir, max_snapshot_retries=2)
            self.assertIn("concurrent_mutation_unstable", str(cm_race.exception))

        # 4. R2 P1-04 & P1-06 & P1-09: FrozenRunBundle deep immutability, snapshot.layer_id, float counts, unknown/contradictory decision!
        run_res = self._publish_sample_formal_run(trade_date="2026-12-29", run_id="r2_src_run")
        run_dir = Path(run_res["run_dir"])
        bundle = v4_iqes_inputs.load_verified_v4_run_bundle(run_dir, require_forward_eligible=True)
        with self.assertRaises(TypeError):
            bundle.artifact_hashes["quick_summary.md"] = "0" * 64  # type: ignore[index]

        def _resign(mutator) -> Path:
            d = Path(tempfile.mkdtemp(dir=str(self.root), prefix="r2_mut_"))
            shutil.copytree(run_dir, d, dirs_exist_ok=True)
            manifest = json.loads((d / "publish_manifest.json").read_text(encoding="utf-8"))
            snap = json.loads((d / "snapshot.json").read_text(encoding="utf-8"))
            rev_audit = json.loads((d / "review_audit.json").read_text(encoding="utf-8"))
            ev_rec = json.loads((d / "eval.json").read_text(encoding="utf-8"))
            mutator(manifest, snap, rev_audit, ev_rec)
            sid, sdig = recompute_snapshot_identity(snap)
            snap["snapshot_id"] = sid
            snap["snapshot_digest"] = sdig
            manifest["snapshot_id"] = sid
            manifest["snapshot_digest"] = sdig
            rev_res = rev_audit["review_result"]
            rev_res["snapshot_id"] = sid
            rev_res["snapshot_digest"] = sdig
            rev_res["review_digest"] = digest({k: v for k, v in rev_res.items() if k != "review_digest"})
            rev_audit["guard_report"]["snapshot_id"] = sid
            rev_audit["guard_report"]["snapshot_digest"] = sdig
            ev_rec["snapshot_id"] = sid
            ev_rec["snapshot_digest"] = sdig
            ev_rec["review_digest"] = rev_res["review_digest"]
            ev_rec["eval_digest"] = digest({k: v for k, v in ev_rec.items() if k != "eval_digest"})
            for fname, obj in (("snapshot.json", snap), ("review_audit.json", rev_audit), ("eval.json", ev_rec)):
                raw = json.dumps(obj, ensure_ascii=False, sort_keys=True, indent=2).encode("utf-8")
                (d / fname).write_bytes(raw)
                manifest["artifacts_sha256"][fname] = hashlib.sha256(raw).hexdigest()
            (d / "publish_manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, sort_keys=True, indent=2), encoding="utf-8")
            return d

        # P1-06a: snapshot.layer_id = personal_directional_extension rejected!
        with self.assertRaises(Invalid) as cm_sl:
            v4_iqes_inputs.load_verified_v4_run_bundle(
                _resign(lambda m, s, r, e: s.__setitem__("layer_id", "personal_directional_extension")),
                require_forward_eligible=True,
            )
        self.assertIn("non_layer1_snapshot_forbidden", str(cm_sl.exception))

        # P1-06b: Float counts (-0.5 candidates, 0.9 llm_posts_used) rejected!
        with self.assertRaises(Invalid):
            v4_iqes_inputs.load_verified_v4_run_bundle(
                _resign(lambda m, s, r, e: (e.__setitem__("llm_posts_used", 0.9), r["review_result"].__setitem__("llm_posts_used", 0.9))),
                require_forward_eligible=True,
            )
        with self.assertRaises(Invalid):
            v4_iqes_inputs.load_verified_v4_run_bundle(
                _resign(lambda m, s, r, e: e.__setitem__("total_evaluated_candidates", -0.5)),
                require_forward_eligible=True,
            )

        # P1-09: Unknown/missing decision AND contradictory display-item decision rejected!
        snap_unk = v4_iqes_inputs.thaw_frozen_mapping(bundle.snapshot)
        snap_unk["events_analysis"]["all_candidates"] = [{"event_id": "E_UNK", "decision": "mystery_bucket"}]
        snap_unk["events_analysis"]["total_evaluated_candidates"] = 1
        snap_unk["events_analysis"]["total_input_events"] = 1
        snap_unk["events_analysis"]["dedup_merged_count"] = 0
        with self.assertRaises(Invalid) as cm_unk:
            v4_iqes_inputs.verify_denominator_conservation(snap_unk)
        self.assertIn("unknown_or_missing_candidate_decision", str(cm_unk.exception))

        snap_contra = v4_iqes_inputs.thaw_frozen_mapping(bundle.snapshot)
        snap_contra["events_analysis"]["all_candidates"] = [{"event_id": "E_RAD", "decision": "selected_radar"}]
        snap_contra["events_analysis"]["selected_radar"] = [{"event_id": "E_RAD", "decision": "filtered_noise"}]
        snap_contra["events_analysis"]["total_evaluated_candidates"] = 1
        snap_contra["events_analysis"]["total_input_events"] = 1
        snap_contra["events_analysis"]["dedup_merged_count"] = 0
        with self.assertRaises(Invalid) as cm_con:
            v4_iqes_inputs.verify_denominator_conservation(snap_contra)
        self.assertIn("display_bucket_decision_mismatch", str(cm_con.exception))

        # 5. R2 P1-07, P1-08, P1-10: Future-day gold event, non-ISO date 20261229, hard-veto benchmark shrinkage & UIV den!=1!
        r2_store_dir = self.root / "iqes_r2_store"
        with v4_iqes_store.V4IQESStore(self.v4_dir, v3_data_dir=self.v3_dir, iqes_data_dir=r2_store_dir) as store:
            v4_iqes_inputs.ingest_verified_run_bundle_into_iqes(
                store=store,
                bundle=bundle,
                eval_run_id="eval_r2_1229",
                run_kind="formal_audit",
                corpus_split="prospective",
                created_at_utc="2026-12-29T10:00:00Z",
            )
            # P1-07: Gold event on 2026-12-29 with first_public_at_utc on 2026-12-30 MUST fail!
            with self.assertRaises(Invalid) as cm_fut:
                store.register_gold_set_and_events(
                    gold_set_id="gs_r2_future",
                    corpus_split="prospective",
                    trade_date="2026-12-29",
                    scope_description="Future day gold",
                    selection_rule={},
                    frozen_at_utc="2026-12-30T08:00:00Z",
                    annotator_mode="single_human_gold",
                    events=[
                        {
                            "gold_event_id": "ge_r2_fut",
                            "event_chain_id": "CH_R2_FUT",
                            "company_key": "CO_R2_FUT",
                            "policy_theme_key": "TH_R2_FUT",
                            "subject": "半导体",
                            "predicate_summary": "次日才公开的未来事件",
                            "materiality_level": "M3",
                            "rationale_codes": ["POLICY_SCOPE_TIMING_ENFORCEMENT_CHANGE"],
                            "gold_status": "GOLD_CONFIRMED",
                            "first_public_at_utc": "2026-12-30T01:00:00Z",
                            "source_version_ref": "src_fut",
                        }
                    ],
                )
            self.assertIn("public_after_trade_date", str(cm_fut.exception))

            # P1-07b: Gold event public AFTER run.as_of_utc (09:30:00Z) on SAME trade_date MUST ALSO fail!
            with self.assertRaises(Invalid) as cm_aft:
                store.register_gold_set_and_events(
                    gold_set_id="gs_r2_after_cutoff",
                    corpus_split="prospective",
                    trade_date="2026-12-29",
                    scope_description="After cutoff same day",
                    selection_rule={},
                    frozen_at_utc="2026-12-29T12:00:00Z",
                    annotator_mode="single_human_gold",
                    events=[
                        {
                            "gold_event_id": "ge_r2_aft",
                            "event_chain_id": "CH_R2_AFT",
                            "company_key": "CO_R2_AFT",
                            "policy_theme_key": "TH_R2_AFT",
                            "subject": "半导体",
                            "predicate_summary": "截止后公开事件",
                            "materiality_level": "M3",
                            "rationale_codes": ["POLICY_SCOPE_TIMING_ENFORCEMENT_CHANGE"],
                            "gold_status": "GOLD_CONFIRMED",
                            "first_public_at_utc": "2026-12-29T11:00:00Z",
                            "source_version_ref": "src_aft",
                        }
                    ],
                )
            self.assertIn("public_after_run_cutoff", str(cm_aft.exception))

            # P1-08: Non-canonical date "20261229" trying to bypass cross-split isolation MUST fail!
            with self.assertRaises(Invalid) as cm_dt:
                store.register_eval_run(
                    eval_run_id="eval_bad_date_fmt",
                    v4_contract_fingerprint=bundle.v4_contract_fingerprint,
                    run_kind="dev_eval",
                    corpus_split="dev",
                    source_record_kind="drill",
                    source_replay_tag="backfill_assisted_replay",
                    eligible_for_forward_stats=False,
                    source_run_id="src_bad_dt",
                    trade_date="20261229",
                    as_of_utc="2026-12-29T09:30:00Z",
                    config={},
                    input_root_digest="6" * 64,
                    created_at_utc="2026-12-29T10:05:00Z",
                )
            self.assertIn("invalid_iso_trade_date", str(cm_dt.exception))

            # P1-10a: IQ_Q3_BENCHMARK_PRE_PUBLIC_RATE (hard_veto) cannot shrink n_eligible=20 to 1/1 COMPUTED!
            with self.assertRaises(Invalid) as cm_bm:
                store.record_metric_result(
                    v4_iqes_types.MetricResult(
                        eval_run_id="eval_r2_1229",
                        metric_id="IQ_Q3_BENCHMARK_PRE_PUBLIC_RATE",
                        metric_version="1.0",
                        slice_id="all",
                        numerator_exact="1",
                        denominator_exact="1",
                        value_exact="1",
                        n_eligible=20,
                        n_evaluated=1,
                        n_missing=19,
                        status="COMPUTED",
                        population_digest="1" * 64,
                        evidence_manifest_digest="2" * 64,
                        calculation_digest="3" * 64,
                        created_at_utc="2026-12-29T10:06:00Z",
                    )
                )
            self.assertIn("full_denominator_shrunk", str(cm_bm.exception))

            # P1-10b: IQ_Q1_UIV (denominator_rule="1") rejects denominator=10!
            with self.assertRaises(Invalid) as cm_uiv:
                store.record_metric_result(
                    v4_iqes_types.MetricResult(
                        eval_run_id="eval_r2_1229",
                        metric_id="IQ_Q1_UIV",
                        metric_version="1.0",
                        slice_id="all",
                        numerator_exact="10",
                        denominator_exact="10",
                        value_exact="1",
                        n_eligible=5,
                        n_evaluated=5,
                        n_missing=0,
                        status="COMPUTED",
                        population_digest="1" * 64,
                        evidence_manifest_digest="2" * 64,
                        calculation_digest="3" * 64,
                        created_at_utc="2026-12-29T10:07:00Z",
                    )
                )
            self.assertIn("unit_denominator_mismatch", str(cm_uiv.exception))

        # 6. R2 P1-12 & R2 P2-02->P1: Whitespace-only non-missing pair, off-schedule trade_date, AND mutated pair_digest on v2 link!
        sched_20 = [
            "2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04", "2026-12-07",
            "2026-12-08", "2026-12-09", "2026-12-10", "2026-12-11", "2026-12-14",
            "2026-12-15", "2026-12-16", "2026-12-17", "2026-12-18", "2026-12-21",
            "2026-12-22", "2026-12-23", "2026-12-24", "2026-12-25", "2026-12-28",
        ]
        v4_r2bm = self.root / "v4_r2bm"
        v4_r2bm.mkdir(parents=True, exist_ok=True)
        with v4_blind.V4BlindBenchmarkStore(data_dir=v4_r2bm, v3_data_dir=self.v3_dir) as bs:
            bs.create_window(
                window_id="win_r2",
                competitor_name="ChatGPT Scheduled Tasks",
                competitor_config={"model": "gpt-5", "cutoff_rule": "17:30", "prompt_version": "p1", "web_search_enabled": True, "memory_enabled": True},
                formal_v4_version="v4.0-w01",
                scheduled_trade_dates=sched_20,
                created_at_utc="2026-12-01T08:00:00Z",
            )
            bs.register_day_prerequisites(
                window_id="win_r2",
                trade_date="2026-12-01",
                user_known_items=["已知项"],
                reference_events=[{"event_key": "r2_ref", "title": "政策", "source_basis": "官方", "known_before_cutoff": True}],
                locked_at_utc="2026-12-01T09:00:00Z",
            )
            bs.seal_pair_and_blind(
                window_id="win_r2",
                trade_date="2026-12-01",
                cutoff_utc="2026-12-01T09:30:00Z",
                v4_version="v4.0-w01",
                v4_raw_text="原始V4文本",
                comp_raw_text="原始对手文本",
                sealed_at_utc="2026-12-01T09:35:00Z",
                rng_bit=lambda: 0,
            )
            bs.record_blind_scores(
                window_id="win_r2",
                trade_date="2026-12-01",
                scores_a={k: 4 for k in v4_blind.CANONICAL_WEIGHTS},
                scores_b={k: 3 for k in v4_blind.CANONICAL_WEIGHTS},
                summary_seconds_a=30.0,
                brief_minutes_a=3.0,
                summary_seconds_b=40.0,
                brief_minutes_b=4.0,
                scored_at_utc="2026-12-01T10:00:00Z",
            )

        # P1-12a: Whitespace-only raw text with v4_missing=0 (even with recomputed hashes) MUST fail!
        v4_r2_ws = self.root / "v4_r2_ws"
        shutil.copytree(v4_r2bm, v4_r2_ws)
        c_ws = sqlite3.connect(str(v4_r2_ws / "benchmark" / "blind_benchmark.sqlite3"))
        try:
            ws_sha = hashlib.sha256(b"   ").hexdigest()
            c_ws.execute(
                "UPDATE v4_benchmark_pairs SET v4_raw_text='   ', v4_text_sha256=?, option_a_masked='' WHERE window_id='win_r2'",
                (ws_sha,),
            )
            c_ws.commit()
        finally:
            c_ws.close()
        with v4_iqes_blind_bridge.V4BlindReadOnlyAdapter(v4_r2_ws, v3_data_dir=self.v3_dir) as ro_ws:
            with self.assertRaises(Invalid) as cm_ws:
                ro_ws.count_all_and_qualified_pairs("win_r2")
            self.assertIn("non_missing_v4_text_empty", str(cm_ws.exception))

        # P2-02->P1: Swapping v4_raw_text & recomputing pair_digest while keeping same score_digest MUST fail on v2 link!
        run_r2_1201 = self._publish_sample_formal_run(trade_date="2026-12-01", run_id="r2_1201_run")
        bundle_r2_1201 = v4_iqes_inputs.load_verified_v4_run_bundle(run_r2_1201["run_dir"], require_forward_eligible=True)
        with v4_iqes_store.V4IQESStore(v4_r2bm, v3_data_dir=self.v3_dir) as st_r2:
            v4_iqes_inputs.ingest_verified_run_bundle_into_iqes(
                store=st_r2,
                bundle=bundle_r2_1201,
                eval_run_id="eval_r2_1201",
                run_kind="formal_audit",
                corpus_split="prospective",
                created_at_utc="2026-12-01T10:05:00Z",
            )
            with v4_iqes_blind_bridge.V4BlindReadOnlyAdapter(v4_r2bm, v3_data_dir=self.v3_dir) as ro_ok:
                v4_iqes_blind_bridge.link_blind_pair_to_iqes(
                    store=st_r2,
                    blind_adapter=ro_ok,
                    window_id="win_r2",
                    trade_date="2026-12-01",
                    eval_run_id="eval_r2_1201",
                    itemized_evidence={"v": 1},
                    linked_at_utc="2026-12-01T10:10:00Z",
                )
            # Mutate blind DB pair text + pair_digest while preserving score_digest
            v4_r2_swap = self.root / "v4_r2_swap"
            shutil.copytree(v4_r2bm, v4_r2_swap)
            c_sw = sqlite3.connect(str(v4_r2_swap / "benchmark" / "blind_benchmark.sqlite3"))
            try:
                new_txt = "被替换的新评估文本"
                new_masked = v4_blind._mask_submission_text(new_txt, missing=False)
                new_sha = hashlib.sha256(new_txt.encode("utf-8")).hexdigest()
                row_p = c_sw.execute("SELECT cutoff_utc, v4_version, comp_text_sha256, v4_slot FROM v4_benchmark_pairs WHERE window_id='win_r2'").fetchone()
                new_pdig = digest(
                    {
                        "window_id": "win_r2",
                        "trade_date": "2026-12-01",
                        "cutoff_utc": row_p[0],
                        "v4_version": row_p[1],
                        "v4_text_sha256": new_sha,
                        "comp_text_sha256": row_p[2],
                        "v4_slot": row_p[3],
                        "invalid_reasons": [],
                    }
                )
                c_sw.execute(
                    "UPDATE v4_benchmark_pairs SET v4_raw_text=?, v4_text_sha256=?, option_a_masked=?, pair_digest=? WHERE window_id='win_r2'",
                    (new_txt, new_sha, new_masked, new_pdig),
                )
                c_sw.commit()
            finally:
                c_sw.close()
            with v4_iqes_blind_bridge.V4BlindReadOnlyAdapter(v4_r2_swap, v3_data_dir=self.v3_dir) as ro_sw:
                with self.assertRaises(Invalid) as cm_sw:
                    v4_iqes_blind_bridge.link_blind_pair_to_iqes(
                        store=st_r2,
                        blind_adapter=ro_sw,
                        window_id="win_r2",
                        trade_date="2026-12-01",
                        eval_run_id="eval_r2_1201",
                        itemized_evidence={"v": 2},
                        linked_at_utc="2026-12-01T10:15:00Z",
                    )
                self.assertIn("pair_digest_immutable_conflict", str(cm_sw.exception))
            self.assertEqual(st_r2.verify_full_integrity()["status"], "OK")

        # 7. R2 P1-13 & P1-15(P2): EV_* smuggled in documents[], high-score+CONTRADICTED, false missing_side_doc_ids, AND lone surrogate \ud800!
        bad_ev_in_docs = {
            "schema_version": "iqes.packet.v1",
            "task_id": "TASK_R2_0001",
            "mode": "absolute",
            "dimension": "factual_support",
            "documents": [
                {"doc_id": "TARGET", "text": "半导体设备招标50亿元。"},
                {"doc_id": "EV_1", "text": "半导体设备招标50亿元。"},
            ],
            "evidence": [],
        }
        with self.assertRaises(Invalid) as cm_role:
            v4_iqes_judge_schema.validate_judge_packet(bad_ev_in_docs)
        self.assertIn("invalid_document_role", str(cm_role.exception))

        good_pkt = {
            "schema_version": "iqes.packet.v1",
            "task_id": "TASK_R2_0002",
            "mode": "absolute",
            "dimension": "factual_support",
            "documents": [{"doc_id": "TARGET", "text": "半导体设备招标50亿元。"}],
            "evidence": [{"evidence_id": "EV_1", "text": "官方公告：本次招标金额为5亿元。"}],
        }
        # Contradiction-only high score (decision=4 + CONTRADICTED) MUST fail!
        with self.assertRaises(Invalid) as cm_pol:
            v4_iqes_judge_schema.validate_judge_verdict_receipt(
                {
                    "schema_version": "iqes.verdict.v1",
                    "task_id": "TASK_R2_0002",
                    "dimension": "factual_support",
                    "mode": "absolute",
                    "decision": 4,
                    "reason_codes": ["CONTRADICTED"],
                    "spans": [
                        {"doc_id": "TARGET", "start": 0, "end": 11, "quote": "半导体设备招标50亿元", "relation": "CLAIM"},
                        {"doc_id": "EV_1", "start": 0, "end": 16, "quote": "官方公告：本次招标金额为5亿元。", "relation": "CONTRADICTION"},
                    ],
                },
                sealed_packet=good_pkt,
            )
        self.assertIn("high_score_conflicts_with_contradicted", str(cm_pol.exception))

        # False missing_side_doc_ids when RIGHT has real non-empty text MUST fail!
        pw_pkt = {
            "schema_version": "iqes.packet.v1",
            "task_id": "TASK_R2_0003",
            "mode": "pairwise",
            "dimension": "causal_rigor",
            "documents": [
                {"doc_id": "LEFT", "text": "左文给出了完整逻辑链与失效条件。"},
                {"doc_id": "RIGHT", "text": "右文也给出了实际内容文本。"},
            ],
            "evidence": [],
        }
        with self.assertRaises(Invalid) as cm_ms:
            v4_iqes_judge_schema.validate_judge_verdict_receipt(
                {
                    "schema_version": "iqes.verdict.v1",
                    "task_id": "TASK_R2_0003",
                    "dimension": "causal_rigor",
                    "mode": "pairwise",
                    "decision": "LEFT",
                    "reason_codes": ["SUPPORTED"],
                    "spans": [{"doc_id": "LEFT", "start": 0, "end": 8, "quote": "左文给出了完整逻", "relation": "CLAIM"}],
                },
                sealed_packet=pw_pkt,
                missing_side_doc_ids=frozenset({"RIGHT"}),
            )
        self.assertIn("false_missing_side_override", str(cm_ms.exception))

        # Lone surrogate \ud800 in task_id MUST NOT crash with UnicodeEncodeError — MUST persist rejected vote cleanly!
        surr_dir = self.root / "iqes_r2_surr"
        with v4_iqes_store.V4IQESStore(self.v4_dir, v3_data_dir=self.v3_dir, iqes_data_dir=surr_dir) as sstore:
            v4_iqes_inputs.ingest_verified_run_bundle_into_iqes(
                store=sstore,
                bundle=bundle,
                eval_run_id="eval_r2_surr",
                run_kind="formal_audit",
                corpus_split="prospective",
                created_at_utc="2026-12-29T10:00:00Z",
            )
            rej_surr = v4_iqes_judge_schema.record_judge_task_and_vote_with_audit(
                store=sstore,
                eval_run_id="eval_r2_surr",
                sealed_packet=good_pkt,
                packet_order="TARGET",
                identity_map={"TARGET": "V4"},
                judge_id="judge_surr",
                judge_role="J1_INDEPENDENT_RESEARCH",
                model_family="openai-gpt-6.3-astra",
                raw_receipt={
                    "schema_version": "iqes.verdict.v1",
                    "task_id": "TASK_R2_\ud800",
                    "dimension": "factual_support",
                    "mode": "absolute",
                    "decision": 4,
                    "reason_codes": ["SUPPORTED"],
                    "spans": [],
                },
                created_at_utc="2026-12-29T10:05:00Z",
            )
            self.assertFalse(rej_surr["receipt_valid"])
            self.assertIn("surrogate", str(rej_surr["rejection_reason"]))
            self.assertEqual(sstore.verify_full_integrity()["status"], "OK")

    def test_codex_r3_adversarial_regressions_all_7_p1_and_3_p2(self) -> None:
        """Close every Codex gpt-6.3-astra R3 finding (all 7 P1s + 3 P2s) with exact reproducible negative tests."""
        import dataclasses

        run_res = self._publish_sample_formal_run(trade_date="2026-12-29", run_id="r3_src_run")
        run_dir = Path(run_res["run_dir"])
        bundle = v4_iqes_inputs.load_verified_v4_run_bundle(run_dir, require_forward_eligible=True)

        # 1. R3-P1-01: dataclasses.replace(bundle, record_kind=..., replay_tag=..., eligible_for_forward_stats=...) MUST fail!
        replay_res = v4_daily.run_v4_daily(
            trade_date="2026-12-29",
            run_id="r3_drill_run",
            as_of_utc="2026-12-29T09:30:00Z",
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            record_kind="drill",
            allow_network=False,
            allow_llm=False,
            persist=True,
            publish=True,
        )
        drill_bundle = v4_iqes_inputs.load_verified_v4_run_bundle(replay_res["run_dir"], require_forward_eligible=False)
        spoofed_bundle = dataclasses.replace(
            drill_bundle,
            record_kind="formal",
            replay_tag="point_in_time",
            eligible_for_forward_stats=True,
        )
        r3_dir = self.root / "iqes_r3_store"
        with v4_iqes_store.V4IQESStore(self.v4_dir, v3_data_dir=self.v3_dir, iqes_data_dir=r3_dir) as store:
            with self.assertRaises(Invalid) as cm_r3_01:
                v4_iqes_inputs.ingest_verified_run_bundle_into_iqes(
                    store=store,
                    bundle=spoofed_bundle,
                    eval_run_id="eval_r3_spoofed",
                    run_kind="formal_audit",
                    corpus_split="prospective",
                    created_at_utc="2026-12-29T10:00:00Z",
                )
            self.assertIn("bundle_field_mismatch", str(cm_r3_01.exception))

            # 2. R3-P1-02: Zero-artifact formal/prospective run via register_eval_run AND single-use generator exhaustion!
            with self.assertRaises(Invalid) as cm_r3_02a:
                store.register_eval_run(
                    eval_run_id="eval_r3_no_arts",
                    v4_contract_fingerprint=bundle.v4_contract_fingerprint,
                    run_kind="formal_audit",
                    corpus_split="prospective",
                    source_record_kind="formal",
                    source_replay_tag="point_in_time",
                    eligible_for_forward_stats=True,
                    source_run_id=bundle.run_id,
                    trade_date=bundle.trade_date,
                    as_of_utc=bundle.as_of_utc,
                    config={},
                    input_root_digest=bundle.input_root_digest,
                    created_at_utc="2026-12-29T10:00:00Z",
                )
            self.assertIn("requires_complete_published_artifacts", str(cm_r3_02a.exception))

            # Single-use generator passed to register_eval_run_with_artifacts MUST materialize & write ALL 6 artifacts!
            gen_arts = (
                {
                    "artifact_id": f"art_gen_{i}",
                    "artifact_role": fname.replace(".", "_"),
                    "relative_name": fname,
                    "byte_size": bundle.artifact_sizes[fname],
                    "content_sha256": bundle.artifact_hashes[fname],
                    "source_published_at_utc": bundle.as_of_utc,
                    "source_received_at_utc": bundle.as_of_utc,
                    "license_summary": {"layer_id": "intelligence_core"},
                    "created_at_utc": "2026-12-29T10:00:00Z",
                }
                for i, fname in enumerate(v4_iqes_contracts.EXPECTED_PUBLISHED_ARTIFACTS)
            )
            store.register_eval_run_with_artifacts(
                eval_run_id="eval_r3_gen_ok",
                v4_contract_fingerprint=bundle.v4_contract_fingerprint,
                run_kind="formal_audit",
                corpus_split="prospective",
                source_record_kind="formal",
                source_replay_tag="point_in_time",
                eligible_for_forward_stats=True,
                source_run_id=bundle.run_id,
                trade_date=bundle.trade_date,
                as_of_utc=bundle.as_of_utc,
                config={},
                input_root_digest=bundle.input_root_digest,
                artifacts=gen_arts,  # type: ignore[arg-type]
                created_at_utc="2026-12-29T10:00:00Z",
            )
            self.assertEqual(
                store.db.execute("SELECT COUNT(*) FROM iq_artifacts WHERE eval_run_id = 'eval_r3_gen_ok'").fetchone()[0],
                6,
            )

            # 3. R3-P2-02: IQ_Q5_AFD fractional numerator (1/2) AND contradictory non-COMPUTED values MUST fail!
            with self.assertRaises(Invalid) as cm_afd:
                store.record_metric_result(
                    v4_iqes_types.MetricResult(
                        eval_run_id="eval_r3_gen_ok",
                        metric_id="IQ_Q5_AFD",
                        metric_version="1.0",
                        slice_id="bad_afd",
                        numerator_exact="1/2",
                        denominator_exact="100",
                        value_exact="1/200",
                        n_eligible=1,
                        n_evaluated=1,
                        n_missing=0,
                        status="COMPUTED",
                        population_digest="1" * 64,
                        evidence_manifest_digest="2" * 64,
                        calculation_digest="3" * 64,
                        created_at_utc="2026-12-29T10:01:00Z",
                    )
                )
            self.assertIn("scaled_count_numerator_invalid", str(cm_afd.exception))
            with self.assertRaises(Invalid) as cm_nc:
                store.record_metric_result(
                    v4_iqes_types.MetricResult(
                        eval_run_id="eval_r3_gen_ok",
                        metric_id="IQ_Q2_RECALL_GOLD",
                        metric_version="1.0",
                        slice_id="bad_noncomp",
                        numerator_exact="1",
                        denominator_exact="2",
                        value_exact="3",
                        n_eligible=0,
                        n_evaluated=0,
                        n_missing=0,
                        status="NOT_APPLICABLE",
                        population_digest="1" * 64,
                        evidence_manifest_digest="2" * 64,
                        calculation_digest="3" * 64,
                        created_at_utc="2026-12-29T10:01:00Z",
                    )
                )
            self.assertIn("non_computed_contradictory_fraction", str(cm_nc.exception))

        # 4. R3-P2-01: llm_posts_used=-1 or 3 MUST fail!
        d_posts = Path(tempfile.mkdtemp(dir=str(self.root), prefix="r3_posts_"))
        shutil.copytree(run_dir, d_posts, dirs_exist_ok=True)
        m_p = json.loads((d_posts / "publish_manifest.json").read_text(encoding="utf-8"))
        r_p = json.loads((d_posts / "review_audit.json").read_text(encoding="utf-8"))
        e_p = json.loads((d_posts / "eval.json").read_text(encoding="utf-8"))
        r_p["review_result"]["llm_posts_used"] = 3
        r_p["review_result"]["review_digest"] = digest({k: v for k, v in r_p["review_result"].items() if k != "review_digest"})
        e_p["llm_posts_used"] = 3
        e_p["review_digest"] = r_p["review_result"]["review_digest"]
        e_p["eval_digest"] = digest({k: v for k, v in e_p.items() if k != "eval_digest"})
        for fn, obj in (("review_audit.json", r_p), ("eval.json", e_p)):
            raw = json.dumps(obj, ensure_ascii=False, sort_keys=True, indent=2).encode("utf-8")
            (d_posts / fn).write_bytes(raw)
            m_p["artifacts_sha256"][fn] = hashlib.sha256(raw).hexdigest()
        (d_posts / "publish_manifest.json").write_text(json.dumps(m_p, ensure_ascii=False, sort_keys=True, indent=2), encoding="utf-8")
        with self.assertRaises(Invalid) as cm_posts:
            v4_iqes_inputs.load_verified_v4_run_bundle(d_posts, require_forward_eligible=True)
        self.assertIn("llm_posts_out_of_range", str(cm_posts.exception))

        # 5. R3-P1-04 & R3-P1-05: Same span SUPPORT+CONTRADICTION high score, both-sides-missing win, & missing-side win MUST fail!
        pkt_04 = {
            "schema_version": "iqes.packet.v1",
            "task_id": "TASK_R3_0004",
            "mode": "absolute",
            "dimension": "factual_support",
            "documents": [{"doc_id": "TARGET", "text": "X=50亿元"}],
            "evidence": [{"evidence_id": "EV_1", "text": "X=5亿元"}],
        }
        with self.assertRaises(Invalid) as cm_04:
            v4_iqes_judge_schema.validate_judge_verdict_receipt(
                {
                    "schema_version": "iqes.verdict.v1",
                    "task_id": "TASK_R3_0004",
                    "dimension": "factual_support",
                    "mode": "absolute",
                    "decision": 4,
                    "reason_codes": ["SUPPORTED"],
                    "spans": [
                        {"doc_id": "TARGET", "start": 0, "end": 4, "quote": "X=50", "relation": "CLAIM"},
                        {"doc_id": "EV_1", "start": 0, "end": 3, "quote": "X=5", "relation": "SUPPORT"},
                        {"doc_id": "EV_1", "start": 0, "end": 3, "quote": "X=5", "relation": "CONTRADICTION"},
                    ],
                },
                sealed_packet=pkt_04,
            )
        self.assertIn("conflicting_support_and_contradiction", str(cm_04.exception))

        # Both sides missing pairwise -> substantive RIGHT vote MUST fail!
        pkt_both_empty = {
            "schema_version": "iqes.packet.v1",
            "task_id": "TASK_R3_0005",
            "mode": "pairwise",
            "dimension": "causal_rigor",
            "documents": [{"doc_id": "LEFT", "text": ""}, {"doc_id": "RIGHT", "text": ""}],
            "evidence": [{"evidence_id": "EV_1", "text": "独立背景资料"}],
        }
        with self.assertRaises(Invalid) as cm_05a:
            v4_iqes_judge_schema.validate_judge_verdict_receipt(
                {
                    "schema_version": "iqes.verdict.v1",
                    "task_id": "TASK_R3_0005",
                    "dimension": "causal_rigor",
                    "mode": "pairwise",
                    "decision": "RIGHT",
                    "reason_codes": ["SUPPORTED"],
                    "spans": [{"doc_id": "EV_1", "start": 0, "end": 4, "quote": "独立背景", "relation": "CONTEXT"}],
                },
                sealed_packet=pkt_both_empty,
                missing_side_doc_ids=frozenset({"LEFT", "RIGHT"}),
            )
        self.assertIn("both_sides_missing_must_abstain_or_na", str(cm_05a.exception))

        # Single side missing (RIGHT empty) -> voting RIGHT as winner MUST fail!
        pkt_right_empty = {
            "schema_version": "iqes.packet.v1",
            "task_id": "TASK_R3_0006",
            "mode": "pairwise",
            "dimension": "causal_rigor",
            "documents": [{"doc_id": "LEFT", "text": "左文给出了完整产业链逻辑。"}, {"doc_id": "RIGHT", "text": ""}],
            "evidence": [],
        }
        with self.assertRaises(Invalid) as cm_05b:
            v4_iqes_judge_schema.validate_judge_verdict_receipt(
                {
                    "schema_version": "iqes.verdict.v1",
                    "task_id": "TASK_R3_0006",
                    "dimension": "causal_rigor",
                    "mode": "pairwise",
                    "decision": "RIGHT",
                    "reason_codes": ["SUPPORTED"],
                    "spans": [{"doc_id": "LEFT", "start": 0, "end": 8, "quote": "左文给出了完整产", "relation": "CLAIM"}],
                },
                sealed_packet=pkt_right_empty,
                missing_side_doc_ids=frozenset({"RIGHT"}),
            )
        self.assertIn("missing_side_cannot_win", str(cm_05b.exception))

        # 6. R3-P1-03, R3-P1-06 & R3-P1-07: Non-list scheduled_dates / float flags, cross-eval_run_id pair swap, & post-cutoff run!
        sched_20 = [
            "2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04", "2026-12-07",
            "2026-12-08", "2026-12-09", "2026-12-10", "2026-12-11", "2026-12-14",
            "2026-12-15", "2026-12-16", "2026-12-17", "2026-12-18", "2026-12-21",
            "2026-12-22", "2026-12-23", "2026-12-24", "2026-12-25", "2026-12-28",
        ]
        v4_r3bm = self.root / "v4_r3bm"
        v4_r3bm.mkdir(parents=True, exist_ok=True)
        with v4_blind.V4BlindBenchmarkStore(data_dir=v4_r3bm, v3_data_dir=self.v3_dir) as bs:
            bs.create_window(
                window_id="win_r3",
                competitor_name="ChatGPT Scheduled Tasks",
                competitor_config={"model": "gpt-5", "cutoff_rule": "17:30", "prompt_version": "p1", "web_search_enabled": True, "memory_enabled": True},
                formal_v4_version="v4.0-w01",
                scheduled_trade_dates=sched_20,
                created_at_utc="2026-12-01T08:00:00Z",
            )
            bs.register_day_prerequisites(
                window_id="win_r3",
                trade_date="2026-12-01",
                user_known_items=["已知项"],
                reference_events=[{"event_key": "r3_ref", "title": "政策", "source_basis": "官方", "known_before_cutoff": True}],
                locked_at_utc="2026-12-01T09:00:00Z",
            )
            bs.seal_pair_and_blind(
                window_id="win_r3",
                trade_date="2026-12-01",
                cutoff_utc="2026-12-01T09:30:00Z",
                v4_version="v4.0-w01",
                v4_raw_text="原始第一份内容",
                comp_raw_text="原始对手内容",
                sealed_at_utc="2026-12-01T09:35:00Z",
                rng_bit=lambda: 0,
            )
            bs.record_blind_scores(
                window_id="win_r3",
                trade_date="2026-12-01",
                scores_a={k: 4 for k in v4_blind.CANONICAL_WEIGHTS},
                scores_b={k: 3 for k in v4_blind.CANONICAL_WEIGHTS},
                summary_seconds_a=30.0,
                brief_minutes_a=3.0,
                summary_seconds_b=40.0,
                brief_minutes_b=4.0,
                scored_at_utc="2026-12-01T10:00:00Z",
            )

        # R3-P1-03a: Dict scheduled_dates_json (even with recomputed window_digest) MUST fail!
        v4_r3_badwin = self.root / "v4_r3_badwin"
        shutil.copytree(v4_r3bm, v4_r3_badwin)
        c_bw = sqlite3.connect(str(v4_r3_badwin / "benchmark" / "blind_benchmark.sqlite3"))
        try:
            wr = c_bw.execute(
                "SELECT competitor_name, competitor_config_json, formal_v4_version, weights_json, initial_themes_json, created_at_utc FROM v4_benchmark_windows WHERE window_id='win_r3'"
            ).fetchone()
            bad_sched = {"2026-12-01": False}
            bad_wdig = digest(
                {
                    "window_id": "win_r3",
                    "competitor_name": wr[0],
                    "competitor_config": json.loads(wr[1]),
                    "formal_v4_version": wr[2],
                    "scheduled_trade_dates": bad_sched,
                    "weights": json.loads(wr[3]),
                    "initial_themes": json.loads(wr[4]),
                    "created_at_utc": wr[5],
                }
            )
            c_bw.execute(
                "UPDATE v4_benchmark_windows SET scheduled_dates_json=?, window_digest=? WHERE window_id='win_r3'",
                (json.dumps(bad_sched), bad_wdig),
            )
            c_bw.commit()
        finally:
            c_bw.close()
        with v4_iqes_blind_bridge.V4BlindReadOnlyAdapter(v4_r3_badwin, v3_data_dir=self.v3_dir) as ro_bw:
            with self.assertRaises(Invalid) as cm_bw:
                ro_bw.count_all_and_qualified_pairs("win_r3")
            self.assertIn("invalid_scheduled_dates", str(cm_bw.exception))

        # R3-P1-03b: Float flag v4_missing=0.5 in non-STRICT source table MUST fail!
        v4_r3_flt = self.root / "v4_r3_flt"
        shutil.copytree(v4_r3bm, v4_r3_flt)
        c_fl = sqlite3.connect(str(v4_r3_flt / "benchmark" / "blind_benchmark.sqlite3"))
        try:
            c_fl.execute("UPDATE v4_benchmark_pairs SET v4_missing=0.5 WHERE window_id='win_r3'")
            c_fl.commit()
        finally:
            c_fl.close()
        with v4_iqes_blind_bridge.V4BlindReadOnlyAdapter(v4_r3_flt, v3_data_dir=self.v3_dir) as ro_fl:
            with self.assertRaises(Invalid) as cm_fl:
                ro_fl.count_all_and_qualified_pairs("win_r3")
            self.assertIn("invalid_flag_value", str(cm_fl.exception))

        # R3-P1-06 & R3-P1-07: Cross-eval_run_id pair swap AND post-cutoff formal run (11:00Z > 09:30Z) MUST both fail!
        run_1201_ok = self._publish_sample_formal_run(trade_date="2026-12-01", run_id="r3_1201_ok")
        b_1201_ok = v4_iqes_inputs.load_verified_v4_run_bundle(run_1201_ok["run_dir"], require_forward_eligible=True)
        run_1201_late = v4_daily.run_v4_daily(
            trade_date="2026-12-01",
            run_id="r3_1201_late",
            as_of_utc="2026-12-01T11:00:00Z",  # AFTER 09:30Z blind cutoff & 10:00Z score lock!
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            record_kind="formal",
            allow_network=False,
            allow_llm=False,
            persist=True,
            publish=True,
        )
        b_1201_late = v4_iqes_inputs.load_verified_v4_run_bundle(run_1201_late["run_dir"], require_forward_eligible=True)

        with v4_iqes_store.V4IQESStore(v4_r3bm, v3_data_dir=self.v3_dir) as st_r3:
            v4_iqes_inputs.ingest_verified_run_bundle_into_iqes(
                store=st_r3, bundle=b_1201_ok, eval_run_id="e1", run_kind="formal_audit",
                corpus_split="prospective", created_at_utc="2026-12-01T10:05:00Z",
            )
            v4_iqes_inputs.ingest_verified_run_bundle_into_iqes(
                store=st_r3, bundle=b_1201_ok, eval_run_id="e2", run_kind="formal_audit",
                corpus_split="prospective", created_at_utc="2026-12-01T10:06:00Z",
            )
            v4_iqes_inputs.ingest_verified_run_bundle_into_iqes(
                store=st_r3, bundle=b_1201_late, eval_run_id="e_late", run_kind="formal_audit",
                corpus_split="prospective", created_at_utc="2026-12-01T11:05:00Z",
            )
            with v4_iqes_blind_bridge.V4BlindReadOnlyAdapter(v4_r3bm, v3_data_dir=self.v3_dir) as ro_r3:
                # R3-P1-07: Post-cutoff run e_late (11:00Z > 09:30Z) MUST be rejected!
                with self.assertRaises(Invalid) as cm_late:
                    v4_iqes_blind_bridge.link_blind_pair_to_iqes(
                        store=st_r3, blind_adapter=ro_r3, window_id="win_r3", trade_date="2026-12-01",
                        eval_run_id="e_late", itemized_evidence={"t": "late"}, linked_at_utc="2026-12-01T11:10:00Z",
                    )
                self.assertIn("as_of_after_pair_cutoff", str(cm_late.exception))

                # Valid link for e1 succeeds
                v4_iqes_blind_bridge.link_blind_pair_to_iqes(
                    store=st_r3, blind_adapter=ro_r3, window_id="win_r3", trade_date="2026-12-01",
                    eval_run_id="e1", itemized_evidence={"t": "v1"}, linked_at_utc="2026-12-01T11:11:00Z",
                )
                # R3-P1-06: Switching to e2 for SAME (win_r3, 2026-12-01) MUST be rejected!
                with self.assertRaises(Invalid) as cm_e2:
                    v4_iqes_blind_bridge.link_blind_pair_to_iqes(
                        store=st_r3, blind_adapter=ro_r3, window_id="win_r3", trade_date="2026-12-01",
                        eval_run_id="e2", itemized_evidence={"t": "swap"}, linked_at_utc="2026-12-01T11:12:00Z",
                    )
                self.assertIn("window_date_eval_run_conflict", str(cm_e2.exception))
            self.assertEqual(st_r3.verify_full_integrity()["status"], "OK")

        # 7. R3-P2-03: append_seal with 16 KiB actor near capacity limit MUST be rejected by pre-write estimate!
        r3_cap_dir = self.root / "iqes_r3_cap"
        with v4_iqes_store.V4IQESStore(self.v4_dir, v3_data_dir=self.v3_dir, iqes_data_dir=r3_cap_dir, max_db_bytes=512 * 1024) as cs:
            used = cs.total_storage_bytes()
            cs.max_db_bytes = used + 4096
            with self.assertRaises(Invalid) as cm_act:
                cs.append_seal(
                    input_digest="a" * 64,
                    output_digest="b" * 64,
                    actor="A" * (16 * 1024),
                    created_at_utc="2026-12-29T10:00:00Z",
                )
            self.assertIn("capacity_limit_reached", str(cm_act.exception))

    def test_codex_r4_adversarial_regressions_all_2_p1_and_3_p2(self) -> None:
        """Close every Codex gpt-6.3-astra R4 finding (R4-P1-01, R4-P1-02, R4-P2-01..03) with exact reproducible tests."""
        import dataclasses

        # 1. R4-P1-01: Replacing as_of_utc (11:00Z -> 09:30Z) OR swapping drill artifact hashes + recomputing root_digest MUST fail!
        run_late = self._publish_sample_formal_run(trade_date="2026-12-01", run_id="r4_1201_late")
        late_dir = Path(run_late["run_dir"])
        # Publish a genuine 11:00Z formal run on 2026-12-01
        run_1100 = v4_daily.run_v4_daily(
            trade_date="2026-12-01",
            run_id="r4_1201_1100",
            as_of_utc="2026-12-01T11:00:00Z",
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            record_kind="formal",
            allow_network=False,
            allow_llm=False,
            persist=True,
            publish=True,
        )
        b_1100 = v4_iqes_inputs.load_verified_v4_run_bundle(run_1100["run_dir"], require_forward_eligible=True)
        # Mutate in-memory copy of snapshot + top-level as_of_utc to 09:30Z and recompute snapshot_id/digest + input_root_digest
        mut_snap = v4_iqes_inputs.thaw_frozen_mapping(b_1100.snapshot)
        mut_snap["as_of_utc"] = "2026-12-01T09:30:00Z"
        msid, msdig = recompute_snapshot_identity(mut_snap)
        mut_snap["snapshot_id"] = msid
        mut_snap["snapshot_digest"] = msdig
        recomp_root_a = v4_iqes_types.sha256_canonical_json(
            {
                "run_id": b_1100.run_id,
                "trade_date": b_1100.trade_date,
                "as_of_utc": "2026-12-01T09:30:00Z",
                "record_kind": b_1100.record_kind,
                "replay_tag": b_1100.replay_tag,
                "eligible_for_forward_stats": b_1100.eligible_for_forward_stats,
                "v4_contract_fingerprint": b_1100.v4_contract_fingerprint,
                "snapshot_id": msid,
                "snapshot_digest": msdig,
                "review_digest": b_1100.review_digest,
                "eval_digest": b_1100.eval_digest,
                "artifacts_sha256": dict(b_1100.artifact_hashes),
            }
        )
        forged_time_bundle = dataclasses.replace(
            b_1100,
            as_of_utc="2026-12-01T09:30:00Z",
            snapshot_id=msid,
            snapshot_digest=msdig,
            snapshot=v4_iqes_inputs._deep_freeze(mut_snap),
            input_root_digest=recomp_root_a,
        )

        # Also construct formal bundle with drill artifact hashes swapped in + recomputed root_digest
        run_drill = v4_daily.run_v4_daily(
            trade_date="2026-12-01",
            run_id="r4_1201_drill",
            as_of_utc="2026-12-01T09:30:00Z",
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            record_kind="drill",
            allow_network=False,
            allow_llm=False,
            persist=True,
            publish=True,
        )
        b_drill = v4_iqes_inputs.load_verified_v4_run_bundle(run_drill["run_dir"], require_forward_eligible=False)
        b_0930 = v4_iqes_inputs.load_verified_v4_run_bundle(late_dir, require_forward_eligible=True)
        recomp_root_b = v4_iqes_types.sha256_canonical_json(
            {
                "run_id": b_0930.run_id,
                "trade_date": b_0930.trade_date,
                "as_of_utc": b_0930.as_of_utc,
                "record_kind": b_0930.record_kind,
                "replay_tag": b_0930.replay_tag,
                "eligible_for_forward_stats": b_0930.eligible_for_forward_stats,
                "v4_contract_fingerprint": b_0930.v4_contract_fingerprint,
                "snapshot_id": b_0930.snapshot_id,
                "snapshot_digest": b_0930.snapshot_digest,
                "review_digest": b_0930.review_digest,
                "eval_digest": b_0930.eval_digest,
                "artifacts_sha256": dict(b_drill.artifact_hashes),
            }
        )
        swapped_hashes_bundle = dataclasses.replace(
            b_0930,
            artifact_hashes=b_drill.artifact_hashes,
            artifact_sizes=b_drill.artifact_sizes,
            input_root_digest=recomp_root_b,
        )

        # Setup blind pair on 2026-12-01 for R4-P1-02 post-rejection usability assertion
        sched_20 = [
            "2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04", "2026-12-07",
            "2026-12-08", "2026-12-09", "2026-12-10", "2026-12-11", "2026-12-14",
            "2026-12-15", "2026-12-16", "2026-12-17", "2026-12-18", "2026-12-21",
            "2026-12-22", "2026-12-23", "2026-12-24", "2026-12-25", "2026-12-28",
        ]
        v4_r4 = self.root / "v4_r4_bm"
        v4_r4.mkdir(parents=True, exist_ok=True)
        with v4_blind.V4BlindBenchmarkStore(data_dir=v4_r4, v3_data_dir=self.v3_dir) as bs:
            bs.create_window(
                window_id="win_r4",
                competitor_name="ChatGPT Scheduled Tasks",
                competitor_config={"model": "gpt-5", "cutoff_rule": "17:30", "prompt_version": "p1", "web_search_enabled": True, "memory_enabled": True},
                formal_v4_version="v4.0-w01",
                scheduled_trade_dates=sched_20,
                created_at_utc="2026-12-01T08:00:00Z",
            )
            bs.register_day_prerequisites(
                window_id="win_r4",
                trade_date="2026-12-01",
                user_known_items=["已知项"],
                reference_events=[{"event_key": "r4_ref", "title": "政策", "source_basis": "官方", "known_before_cutoff": True}],
                locked_at_utc="2026-12-01T09:00:00Z",
            )
            bs.seal_pair_and_blind(
                window_id="win_r4",
                trade_date="2026-12-01",
                cutoff_utc="2026-12-01T09:30:00Z",
                v4_version="v4.0-w01",
                v4_raw_text="当日研报内容",
                comp_raw_text="当日对手内容",
                sealed_at_utc="2026-12-01T09:35:00Z",
                rng_bit=lambda: 0,
            )
            bs.record_blind_scores(
                window_id="win_r4",
                trade_date="2026-12-01",
                scores_a={k: 4 for k in v4_blind.CANONICAL_WEIGHTS},
                scores_b={k: 3 for k in v4_blind.CANONICAL_WEIGHTS},
                summary_seconds_a=30.0,
                brief_minutes_a=3.0,
                summary_seconds_b=40.0,
                brief_minutes_b=4.0,
                scored_at_utc="2026-12-01T10:00:00Z",
            )

        with v4_iqes_store.V4IQESStore(v4_r4, v3_data_dir=self.v3_dir) as store:
            with self.assertRaises(Invalid) as cm_ft:
                v4_iqes_inputs.ingest_verified_run_bundle_into_iqes(
                    store=store,
                    bundle=forged_time_bundle,
                    eval_run_id="eval_r4_forged_time",
                    run_kind="formal_audit",
                    corpus_split="prospective",
                    created_at_utc="2026-12-01T10:05:00Z",
                )
            self.assertIn("differs_from_verified_published_run_dir", str(cm_ft.exception))

            with self.assertRaises(Invalid) as cm_sh:
                v4_iqes_inputs.ingest_verified_run_bundle_into_iqes(
                    store=store,
                    bundle=swapped_hashes_bundle,
                    eval_run_id="eval_r4_swapped_hashes",
                    run_kind="formal_audit",
                    corpus_split="prospective",
                    created_at_utc="2026-12-01T10:05:00Z",
                )
            self.assertIn("differs_from_verified_published_run_dir", str(cm_sh.exception))

            # 2. R4-P1-02: Ingest clean 6-artifact formal run, then record_artifact() 7th artifact MUST fail leaving 6 artifacts, 7 seals, OK & blind link usable!
            v4_iqes_inputs.ingest_verified_run_bundle_into_iqes(
                store=store,
                bundle=b_0930,
                eval_run_id="eval_r4_clean",
                run_kind="formal_audit",
                corpus_split="prospective",
                created_at_utc="2026-12-01T10:05:00Z",
            )
            with self.assertRaises(Invalid) as cm_7th:
                store.record_artifact(
                    artifact_id="art_7th_forbidden",
                    eval_run_id="eval_r4_clean",
                    artifact_role="snapshot_json",
                    relative_name="snapshot.json",
                    byte_size=123,
                    content_sha256="9" * 64,
                    source_published_at_utc="2026-12-01T09:30:00Z",
                    source_received_at_utc="2026-12-01T09:30:00Z",
                    license_summary={},
                    created_at_utc="2026-12-01T10:06:00Z",
                )
            self.assertIn("artifacts_sealed_immutable", str(cm_7th.exception))
            self.assertEqual(store.db.execute("SELECT COUNT(*) FROM iq_artifacts WHERE eval_run_id = 'eval_r4_clean'").fetchone()[0], 6)
            self.assertEqual(len(store.load_seals()), 7)
            self.assertEqual(store.verify_full_integrity()["status"], "OK")
            with v4_iqes_blind_bridge.V4BlindReadOnlyAdapter(v4_r4, v3_data_dir=self.v3_dir) as ro_r4:
                lnk = v4_iqes_blind_bridge.link_blind_pair_to_iqes(
                    store=store,
                    blind_adapter=ro_r4,
                    window_id="win_r4",
                    trade_date="2026-12-01",
                    eval_run_id="eval_r4_clean",
                    itemized_evidence={"ok": True},
                    linked_at_utc="2026-12-01T10:07:00Z",
                )
            self.assertEqual(lnk["is_unblinded"], 1)
            self.assertEqual(store.verify_full_integrity()["status"], "OK")

            # 3. R4-P2-02: Non-COMPUTED invalid AFD values (1/200 and 100/-5=-20) MUST fail!
            for num_s, den_s, val_s in (("1", "200", "1/200"), ("100", "-5", "-20")):
                with self.assertRaises(Invalid):
                    store.record_metric_result(
                        v4_iqes_types.MetricResult(
                            eval_run_id="eval_r4_clean",
                            metric_id="IQ_Q5_AFD",
                            metric_version="1.0",
                            slice_id=f"nc_{num_s}_{den_s}",
                            numerator_exact=num_s,
                            denominator_exact=den_s,
                            value_exact=val_s,
                            n_eligible=0,
                            n_evaluated=0,
                            n_missing=0,
                            status="NOT_APPLICABLE",
                            population_digest="1" * 64,
                            evidence_manifest_digest="2" * 64,
                            calculation_digest="3" * 64,
                            created_at_utc="2026-12-01T10:08:00Z",
                        )
                    )

        # 4. R4-P2-01: ABSTAIN / NA carrying SUPPORTED + CONTRADICTED reason_codes MUST fail!
        pkt_sp = {
            "schema_version": "iqes.packet.v1",
            "task_id": "TASK_R4_0001",
            "mode": "absolute",
            "dimension": "factual_support",
            "documents": [{"doc_id": "TARGET", "text": "正文"}],
            "evidence": [{"evidence_id": "EV_1", "text": "证据"}],
        }
        for sp_dec in ("ABSTAIN", "NA"):
            with self.assertRaises(Invalid) as cm_sp:
                v4_iqes_judge_schema.validate_judge_verdict_receipt(
                    {
                        "schema_version": "iqes.verdict.v1",
                        "task_id": "TASK_R4_0001",
                        "dimension": "factual_support",
                        "mode": "absolute",
                        "decision": sp_dec,
                        "reason_codes": ["SUPPORTED", "CONTRADICTED"],
                        "spans": [],
                    },
                    sealed_packet=pkt_sp,
                )
            self.assertIn("special_decision_invalid_reason_codes", str(cm_sp.exception))

        # 5. R4-P2-03: Batch 6-artifact registration with 16 KiB actor near 64 KiB remaining budget MUST be rejected pre-write!
        r4_cap_dir = self.root / "iqes_r4_cap"
        with v4_iqes_store.V4IQESStore(self.v4_dir, v3_data_dir=self.v3_dir, iqes_data_dir=r4_cap_dir, max_db_bytes=512 * 1024) as cs:
            cs.max_db_bytes = cs.total_storage_bytes() + 64 * 1024
            with self.assertRaises(Invalid) as cm_bcap:
                v4_iqes_inputs.ingest_verified_run_bundle_into_iqes(
                    store=cs,
                    bundle=b_0930,
                    eval_run_id="eval_r4_huge_actor",
                    run_kind="formal_audit",
                    corpus_split="prospective",
                    created_at_utc="2026-12-01T10:05:00Z",
                    actor="X" * (16 * 1024),
                )
            self.assertIn("capacity_limit_reached", str(cm_bcap.exception))


if __name__ == "__main__":
    unittest.main()
