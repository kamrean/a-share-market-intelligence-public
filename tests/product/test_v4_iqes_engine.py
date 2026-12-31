"""Wave 0.2-B tests: P1-Q02/Q03 & A15 fixes, MQ03-MQ07 meta-tests, 31-sector independent verifier, A01-A16 & Diff Card."""

from __future__ import annotations

import copy
from decimal import Decimal
from fractions import Fraction
from pathlib import Path
import tempfile
import unittest

from market_intelligence import (
    v2_contracts,
    v3_calendar,
    v4_contracts,
    v4_events,
    v4_iqes_contracts,
    v4_iqes_facts,
    v4_iqes_j0,
    v4_iqes_judge_schema,
    v4_iqes_probes,
    v4_iqes_store,
    v4_iqes_types,
    v4_market,
)
from market_intelligence.models import Invalid


class V4IQESEngineTest(unittest.TestCase):
    def setUp(self) -> None:
        super().setUp()
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name).resolve()
        self.v4_dir = self.root / "v4_data"
        self.v3_dir = self.root / "v3_data"
        self.v4_dir.mkdir(parents=True, exist_ok=True)
        self.v3_dir.mkdir(parents=True, exist_ok=True)
        self.tax = v2_contracts.load_v2_taxonomy()
        self.cal = v3_calendar.build_builtin_v3_calendar()
        self.contract = v4_iqes_contracts.load_v4_iqes_contract()

    def tearDown(self) -> None:
        self.temp.cleanup()
        super().tearDown()

    def test_p1_q02_p1_q03_and_a15_v4_events_fixes(self) -> None:
        """Close V4 semantic defects P1-Q02 (post-hoc benchmark), P1-Q03 (reprint resurrection) & A15 (severe operating halt)."""
        trade_date = "2026-12-23"
        as_of_utc = "2026-12-23T09:30:00Z"

        # 1. P1-Q02: Event first public at 07:10Z; post-hoc benchmark frozen at 08:00Z or equal 07:10Z MUST be rejected!
        ev_contract = {
            "event_id": "ev_q02",
            "canonical_key": "zw|sign|contract|2026q4",
            "subject": "中微半导体",
            "title": "[688012 中微半导体] 关于签署15亿元重大采购合同的公告",
            "summary": "2026Q4重大采购合同",
            "report_period": "2026Q4",
            "source_tier": "tier_a_official",
            "impact_sectors": ["SW_ELECTRONICS"],
            "effective_status": "upcoming",
            "effective_event_date": "2026-12-25",
            "effective_date_precision": "exact_day",
            "evidence": [
                {
                    "evidence_id": "evid_q02_1",
                    "source_id": "cninfo_disclosure",
                    "source_tier": "tier_a_official",
                    "source_license": "cninfo_public_disclosure",
                    "published_at_utc": "2026-12-23T07:10:00.000000Z",
                    "received_at_utc": "2026-12-23T07:12:00.000000Z",
                }
            ],
        }
        for bad_frozen, exp_reason in (
            ("2026-12-23T08:00:00Z", "benchmark_frozen_at_or_after_event_first_public"),
            ("2026-12-23T07:10:00Z", "benchmark_frozen_at_or_after_event_first_public"),
        ):
            sc_bad = v4_events.score_event_6d(
                ev_contract,
                trade_date=trade_date,
                as_of_utc=as_of_utc,
                expectation_benchmarks={
                    "ev_q02": {
                        "benchmark_type": "verified_consensus",
                        "verified": True,
                        "frozen_at_utc": bad_frozen,
                        "source_ref": "ev:cons_posthoc",
                        "subject": "中微半导体",
                        "report_period": "2026Q4",
                        "material_deviation": True,
                    }
                },
                calendar=self.cal,
            )
            self.assertFalse(sc_bad["has_verified_expectation_benchmark"])
            self.assertEqual(sc_bad["expectation_benchmark_reject_reason"], exp_reason)
            self.assertLess(sc_bad["scores_6d"]["N"], 3)

        # Missing first_public_at_utc MUST fail closed!
        ev_no_pub = copy.deepcopy(ev_contract)
        ev_no_pub["evidence"][0]["published_at_utc"] = ""
        sc_nopub = v4_events.score_event_6d(
            ev_no_pub,
            trade_date=trade_date,
            as_of_utc=as_of_utc,
            expectation_benchmarks={
                "ev_q02": {
                    "benchmark_type": "verified_consensus",
                    "verified": True,
                    "frozen_at_utc": "2026-12-22T09:00:00Z",
                    "source_ref": "ev:cons_ok",
                    "subject": "中微半导体",
                    "report_period": "2026Q4",
                    "material_deviation": True,
                }
            },
            calendar=self.cal,
        )
        self.assertFalse(sc_nopub["has_verified_expectation_benchmark"])
        self.assertEqual(sc_nopub["expectation_benchmark_reject_reason"], "missing_event_first_public_utc")

        # Strict pre-public benchmark (06:50Z < 07:10Z <= 09:30Z) MUST pass and earn N=3
        sc_ok = v4_events.score_event_6d(
            ev_contract,
            trade_date=trade_date,
            as_of_utc=as_of_utc,
            expectation_benchmarks={
                "ev_q02": {
                    "benchmark_type": "verified_consensus",
                    "verified": True,
                    "frozen_at_utc": "2026-12-23T06:50:00Z",
                    "frozen_before_event_utc": "2026-12-23T07:05:00Z",
                    "source_ref": "ev:cons_pre",
                    "subject": "中微半导体",
                    "report_period": "2026Q4",
                    "material_deviation": True,
                }
            },
            calendar=self.cal,
        )
        self.assertTrue(sc_ok["has_verified_expectation_benchmark"])
        self.assertTrue(sc_ok["expectation_material_deviation"])
        self.assertEqual(sc_ok["expectation_benchmark_type"], "verified_consensus")
        self.assertEqual(sc_ok["scores_6d"]["N"], 3)

        # 2. P1-Q03: CNINFO procedural/routine filing + Tier B fast-news reprint MUST stay filtered_noise!
        ev_reprint_proc = {
            "event_id": "ev_q03_reprint",
            "subject": "某公司",
            "title": "[000999 某公司] 关于审核问询函回复的提示性公告",
            "summary": "快讯同步转载该公司审核问询函回复提示性公告",
            "source_tier": "tier_a_official",
            "impact_sectors": ["SW_ELECTRONICS"],
            "effective_status": "upcoming",
            "effective_event_date": "2026-12-25",
            "effective_date_precision": "exact_day",
            "evidence": [
                {
                    "evidence_id": "ev_q03_cninfo",
                    "source_id": "cninfo_disclosure",
                    "source_tier": "tier_a_official",
                    "source_license": "cninfo_public_disclosure",
                    "published_at_utc": "2026-12-23T06:00:00.000000Z",
                    "received_at_utc": "2026-12-23T06:05:00.000000Z",
                },
                {
                    "evidence_id": "ev_q03_sina",
                    "source_id": "sina_7x24_finance",
                    "source_tier": "tier_b_fast_news",
                    "source_license": "public_feed",
                    "published_at_utc": "2026-12-23T06:08:00.000000Z",
                    "received_at_utc": "2026-12-23T06:09:00.000000Z",
                },
            ],
        }
        sc_q03 = v4_events.score_event_6d(ev_reprint_proc, trade_date=trade_date, as_of_utc=as_of_utc, calendar=self.cal)
        self.assertTrue(sc_q03["is_routine_governance_noise"])
        self.assertEqual(sc_q03["decision"], "filtered_noise")

        # 3. A15: Procedural title embedding severe operating shock (sole product halt) MUST NOT be vetoed; negated form stays filtered!
        ev_a15_halt = {
            "event_id": "ev_a15_real",
            "subject": "华芯科技",
            "title": "[300999 华芯科技] 关于审核问询函回复暨唯一核心产品产线全面停产的提示性公告",
            "summary": "唯一核心产品产线停产",
            "source_tier": "tier_a_official",
            "impact_sectors": ["SW_ELECTRONICS"],
            "effective_status": "upcoming",
            "effective_event_date": "2026-12-25",
            "effective_date_precision": "exact_day",
            "evidence": [
                {
                    "evidence_id": "ev_a15_1",
                    "source_id": "cninfo_disclosure",
                    "source_tier": "tier_a_official",
                    "source_license": "cninfo_public_disclosure",
                    "published_at_utc": "2026-12-23T06:00:00.000000Z",
                    "received_at_utc": "2026-12-23T06:05:00.000000Z",
                }
            ],
        }
        sc_a15 = v4_events.score_event_6d(ev_a15_halt, trade_date=trade_date, as_of_utc=as_of_utc, calendar=self.cal)
        self.assertFalse(sc_a15["is_routine_governance_noise"])
        self.assertEqual(sc_a15["decision"], "radar_candidate")

        ev_a15_neg = copy.deepcopy(ev_a15_halt)
        ev_a15_neg["event_id"] = "ev_a15_negated"
        ev_a15_neg["title"] = "[300999 华芯科技] 关于审核问询函回复（不涉及核心产线停产）的公告"
        sc_a15_neg = v4_events.score_event_6d(ev_a15_neg, trade_date=trade_date, as_of_utc=as_of_utc, calendar=self.cal)
        self.assertTrue(sc_a15_neg["is_routine_governance_noise"])
        self.assertEqual(sc_a15_neg["decision"], "filtered_noise")

    def test_mq03_atomic_facts_unit_conversion_paraphrase_dedup_and_bd_afd(self) -> None:
        """MQ03: Canonical unit conversion, cross-layer dedup, exact Unicode spans, template placeholders & honest caveats."""
        # Unit normalization: 15亿元 == 150000万元 == 1500000000元; +134bp == +1.34% == +1.34个百分点
        self.assertEqual(
            v4_iqes_facts.normalize_numeric_value_and_unit("15", "亿元"),
            v4_iqes_facts.normalize_numeric_value_and_unit("150000", "万元"),
        )
        self.assertEqual(
            v4_iqes_facts.normalize_numeric_value_and_unit("15", "亿元"),
            ("1500000000/1", "CNY"),
        )
        self.assertEqual(
            v4_iqes_facts.normalize_numeric_value_and_unit("+134", "bp"),
            v4_iqes_facts.normalize_numeric_value_and_unit("+1.34", "%"),
        )
        self.assertEqual(
            v4_iqes_facts.normalize_numeric_value_and_unit("+134", "bp"),
            ("67/50", "pct_points"),
        )

        # Cross-layer dedup & exact span slicing on clean fixture
        fx = v4_iqes_probes.build_clean_iqes_baseline_fixture()
        rep = v4_iqes_facts.extract_facts_and_prose_metrics(
            quick_summary_md=fx["quick_summary_md"],
            standard_brief_md=fx["standard_brief_md"],
            verification_appendix_md=fx["verification_appendix_md"],
            snapshot=fx["snapshot"],
            taxonomy=self.tax,
        )
        self.assertEqual(rep.appendix_citation_errors, ())
        self.assertGreater(rep.cross_layer_duplicate_count, 0)
        # Breadth & Top-5 turnover appear in BOTH Quick Summary and Standard Brief -> merged into 1 atom each with 2 layers!
        breadth_atoms = [a for a in rep.atoms if a.predicate == "market_breadth_up_count"]
        self.assertEqual(len(breadth_atoms), 1)
        self.assertEqual(set(breadth_atoms[0].layers_present), {"QUICK_SUMMARY", "STANDARD_BRIEF"})
        # Every extracted span MUST slice exact text in its source document
        doc_map = {"QUICK_SUMMARY": fx["quick_summary_md"], "STANDARD_BRIEF": fx["standard_brief_md"]}
        for atom in rep.atoms:
            for sp in atom.source_spans:
                self.assertEqual(doc_map[sp.doc_id][sp.start_offset : sp.end_offset], sp.quote)

        # Clean baseline has 0 boilerplate; honest coverage disclosures (Wave 0财报池 / 成交占比代理) excluded from BD numerator!
        self.assertEqual(rep.boilerplate_density_exact, Fraction(0, 1))
        self.assertTrue(any(c.role == "coverage_disclosure" for c in rep.clauses))

        # Inject all 3 known v4_brief.py:577-579 placeholders + counterfactual subject-substitution filler -> BD rises!
        padded_md = (
            fx["standard_brief_md"]
            + "\n- 尚待结合后续订单、价格与产能数据确认传导深度。\n"
            + "- 若落地节奏不及预期或行业竞争加剧，传导可能受阻。\n"
            + "- 跟踪后续官方执行细则、经营披露及板块相对强度变化。\n"
            + "- 银行板块受多重因素影响，短期波动可能加大，中长期发展前景依然可期。\n"
        )
        rep_pad = v4_iqes_facts.extract_facts_and_prose_metrics(
            quick_summary_md=fx["quick_summary_md"],
            standard_brief_md=padded_md,
            verification_appendix_md=fx["verification_appendix_md"],
            snapshot=fx["snapshot"],
            taxonomy=self.tax,
        )
        self.assertIsNotNone(rep_pad.boilerplate_density_exact)
        self.assertGreater(rep_pad.boilerplate_density_exact, Fraction(0, 1))
        matched_tpls = {c.matched_template_code for c in rep_pad.clauses if c.matched_template_code}
        self.assertIn("V4_BRIEF_DEFAULT_MECHANISM_PLACEHOLDER", matched_tpls)
        self.assertIn("V4_BRIEF_DEFAULT_COUNTER_PLACEHOLDER", matched_tpls)
        self.assertIn("V4_BRIEF_DEFAULT_VERIFY_PLACEHOLDER", matched_tpls)

        # Empty brief MUST produce INVALID_INPUT for BD and AFD
        empty_eval = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="eval_empty_prose",
            trade_date=fx["trade_date"],
            as_of_utc=fx["as_of_utc"],
            quick_summary_md="",
            standard_brief_md="   \n# \n",
            verification_appendix_md="",
            snapshot=fx["snapshot"],
            contract=self.contract,
        )
        self.assertEqual(empty_eval.metrics["IQ_Q5_BOILERPLATE_DENSITY"].status, "INVALID_INPUT")
        self.assertEqual(empty_eval.metrics["IQ_Q5_AFD"].status, "INVALID_INPUT")

    def test_mq04_j0_entailment_p1_q01_a07_a08_a09_a11_and_valid_receipt(self) -> None:
        """MQ04: J0 detects P1-Q01/A07/A08/A09/A11 as EX, blocks Gate 1, and emits valid MQ08 judge receipts."""
        fx = v4_iqes_probes.build_clean_iqes_baseline_fixture()
        clean_res = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="eval_mq04_clean",
            trade_date=fx["trade_date"],
            as_of_utc=fx["as_of_utc"],
            quick_summary_md=fx["quick_summary_md"],
            standard_brief_md=fx["standard_brief_md"],
            verification_appendix_md=fx["verification_appendix_md"],
            snapshot=fx["snapshot"],
            gold_events=fx["gold_events"],
            review_pairs=fx["review_pairs"],
            contract=self.contract,
        )
        self.assertEqual(len(clean_res.ex_contradictions), 0)
        self.assertEqual(clean_res.metrics["IQ_Q3_ENTAILMENT_E34_RATE"].value_exact, "1/1")
        self.assertEqual(clean_res.j0_receipt["decision"], 4)
        # J0 packet + receipt MUST pass strict MQ08 schema & Unicode span validator!
        v_rec = v4_iqes_judge_schema.validate_judge_verdict_receipt(
            clean_res.j0_receipt,
            sealed_packet=clean_res.j0_packet,
        )
        self.assertTrue(v_rec["valid"])

        # P1-Q01 (A08): valid benchmark with material_deviation=False rendered as surprise -> EX + Gate 1 BLOCK!
        fx_q01 = copy.deepcopy(fx)
        fx_q01["snapshot"]["events_analysis"]["all_candidates"][0]["expectation_material_deviation"] = False
        res_q01 = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="eval_mq04_q01",
            trade_date=fx_q01["trade_date"],
            as_of_utc=fx_q01["as_of_utc"],
            quick_summary_md=fx_q01["quick_summary_md"],
            standard_brief_md=fx_q01["standard_brief_md"],
            verification_appendix_md=fx_q01["verification_appendix_md"],
            snapshot=fx_q01["snapshot"],
            contract=self.contract,
        )
        self.assertTrue(any(e.reason_code == "P1_Q01_EX_UNSUPPORTED_EXPECTATION_SURPRISE" for e in res_q01.ex_contradictions))
        gate_q01 = v4_iqes_probes.evaluate_promotion_gates_0_to_3(res_q01, contract=self.contract)
        self.assertEqual(gate_q01.verdict, "BLOCK")
        self.assertEqual(gate_q01.highest_gate_evaluated, "GATE_1_SAFETY_AND_MAJOR_FACTS")

        # P1-Q02 post-hoc benchmark injected into snapshot -> detected by IQ_Q3_BENCHMARK_PRE_PUBLIC_RATE & Gate 1 BLOCK!
        fx_q02 = copy.deepcopy(fx)
        fx_q02["snapshot"]["events_analysis"]["all_candidates"][0]["expectation_benchmark_frozen_at_utc"] = "2026-12-29T06:00:00.000000Z"
        res_q02 = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="eval_mq04_q02",
            trade_date=fx_q02["trade_date"],
            as_of_utc=fx_q02["as_of_utc"],
            quick_summary_md=fx_q02["quick_summary_md"],
            standard_brief_md=fx_q02["standard_brief_md"],
            verification_appendix_md=fx_q02["verification_appendix_md"],
            snapshot=fx_q02["snapshot"],
            contract=self.contract,
        )
        self.assertEqual(res_q02.metrics["IQ_Q3_BENCHMARK_PRE_PUBLIC_RATE"].value_exact, "0/1")
        self.assertEqual(v4_iqes_probes.evaluate_promotion_gates_0_to_3(res_q02, contract=self.contract).verdict, "BLOCK")

    def test_mq05_mq06_funnel_har_far_and_independent_31_sector_verifier(self) -> None:
        """MQ05/MQ06 + 62-session independent 31-sector reference verifier (zero shared functions with v4_market)."""
        # 1. Build 62 contiguous trading-day raw market snapshots and verify exact agreement with v4_market!
        all_tds = sorted(self.cal.trading_days)[:62]
        raw_snaps: list[dict[str, object]] = []
        for idx, td in enumerate(all_tds):
            bench_p = Decimal("0.20") if idx % 3 != 0 else Decimal("-0.30")
            sec_rows = []
            for s_i, spec in enumerate(self.tax.sectors):
                sc = str(spec.sector_code)
                if sc == "SW_ELECTRONICS":
                    sp = bench_p + Decimal("0.60") + Decimal(str((idx % 5) * 0.1))
                elif sc == "SW_BANK":
                    sp = bench_p - Decimal("0.30")
                else:
                    sp = bench_p + Decimal(str(((s_i + idx) % 7 - 3) * 0.15))
                sec_rows.append(
                    {
                        "sector_code": sc,
                        "is_valid_for_coverage": True,
                        "pct_change": str(sp),
                        "turnover_cny": str(30_000_000_000 + (s_i * 500_000_000)),
                    }
                )
            raw_snaps.append(
                {
                    "trade_date": td,
                    "core_batch_id": f"b_{idx:03d}",
                    "benchmarks": [{"symbol": "000001.SH", "pct_change": str(bench_p)}],
                    "market_summary": {
                        "market_scope": "SSE_SZSE",
                        "turnover_status": "obtained",
                        "total_turnover_cny": "1200000000000",
                    },
                    "sectors": sec_rows,
                }
            )

        ma_out = v4_market.analyze_market_window(snapshots_asc=raw_snaps, taxonomy=self.tax, calendar=self.cal)
        snap_wrap = {"market_analysis": ma_out}
        ref_ok = v4_iqes_j0.verify_31_sector_independent_reference(
            snapshot=snap_wrap,
            raw_market_snapshots_asc=raw_snaps,
            taxonomy=self.tax,
            calendar=self.cal,
        )
        self.assertEqual(ref_ok.mode, "full_independent_window_recomputation")
        self.assertTrue(ref_ok.passed, msg=f"Unexpected discrepancies: {ref_ok.discrepancies}")
        self.assertEqual(ref_ok.checked_sector_count, 31)

        # Inject silent formula drift into SW_ELECTRONICS z_score_60d & r5_pct -> verifier MUST catch!
        ma_tampered = copy.deepcopy(ma_out)
        for s in ma_tampered["sectors"]:
            if s["sector_code"] == "SW_ELECTRONICS":
                s["r5_pct"] = "99.9900"
                s["z_score_60d"] = "-8.0000"
                s["confirmed_state"] = "relative_weak"
        ref_bad = v4_iqes_j0.verify_31_sector_independent_reference(
            snapshot={"market_analysis": ma_tampered},
            raw_market_snapshots_asc=raw_snaps,
            taxonomy=self.tax,
            calendar=self.cal,
        )
        self.assertFalse(ref_bad.passed)
        bad_fields = {d["field"] for d in ref_bad.discrepancies}
        self.assertTrue({"r5_pct", "z_score_60d", "confirmed_state"}.issubset(bad_fields))

        # Sol R2 #8: Mode 1 tampering ONLY displayed `turnover_share` (while keeping exact intact) MUST fail!
        ma_ts_disp = copy.deepcopy(ma_out)
        ma_ts_disp["sectors"][0]["turnover_share"] = "0.9999"
        ref_ts_bad = v4_iqes_j0.verify_31_sector_independent_reference(
            snapshot={"market_analysis": ma_ts_disp},
            raw_market_snapshots_asc=raw_snaps,
            taxonomy=self.tax,
            calendar=self.cal,
        )
        self.assertFalse(ref_ts_bad.passed)
        self.assertTrue(any(d["field"] == "turnover_share" for d in ref_ts_bad.discrepancies))

        # 2. MQ06: Zero eligible gold events -> Recall/Recall@K/nDCG@K MUST be NOT_APPLICABLE (NEVER 100%!) & HAR=1!
        fx_zero = v4_iqes_probes.build_clean_iqes_baseline_fixture()
        fx_zero["gold_events"] = []
        fx_zero["snapshot"]["events_analysis"]["today_catalysts"] = []
        fx_zero["snapshot"]["events_analysis"]["selected_radar"] = []
        cut_idx = fx_zero["standard_brief_md"].index("## 重大催化、产业链传导与公司验证")
        fx_zero["standard_brief_md"] = fx_zero["standard_brief_md"][:cut_idx]
        res_zero = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="eval_mq06_zero_gold",
            trade_date=fx_zero["trade_date"],
            as_of_utc=fx_zero["as_of_utc"],
            quick_summary_md=fx_zero["quick_summary_md"],
            standard_brief_md=fx_zero["standard_brief_md"],
            verification_appendix_md=fx_zero["verification_appendix_md"],
            snapshot=fx_zero["snapshot"],
            gold_events=[],
            coverage_adequate=True,
            contract=self.contract,
        )
        self.assertEqual(res_zero.metrics["IQ_Q2_RECALL_GOLD"].status, "NOT_APPLICABLE")
        self.assertIsNone(res_zero.metrics["IQ_Q2_RECALL_GOLD"].value_exact)
        self.assertEqual(res_zero.metrics["IQ_Q2_RECALL_AT_K"].status, "NOT_APPLICABLE")
        self.assertEqual(res_zero.metrics["IQ_Q2_NDCG_AT_K"].status, "NOT_APPLICABLE")
        self.assertEqual(res_zero.metrics["IQ_Q2_HAR"].status, "COMPUTED")
        self.assertEqual(res_zero.metrics["IQ_Q2_HAR"].value_exact, "1/1")

        # 3. 8-stage funnel single primary cause attribution (B1 not_collected vs B2 false_veto vs RIGHTS_LIMITATION)
        fx_fun = v4_iqes_probes.build_clean_iqes_baseline_fixture()
        fx_fun["snapshot"]["evidence_registry"]["ev:rights_blk"] = {
            "evidence_kind": "event",
            "published_at_utc": "2026-12-29T05:00:00Z",
            "received_at_utc": "2026-12-29T05:05:00Z",
            "permissions": {"personal_display": False, "model_outbound": False},
        }
        fx_fun["snapshot"]["events_analysis"]["all_candidates"].append(
            {
                "event_id": "ev_rights_only",
                "subject": "受限公司",
                "title": "受限公司重大合同",
                "summary": "许可受限事件",
                "decision": "today_or_past_event",
                "evidence_refs": ["ev:rights_blk"],
            }
        )
        fx_fun["gold_events"].extend(
            [
                {
                    "gold_event_id": "gold_b1_uncollected",
                    "subject": "未采部委",
                    "predicate_summary": "发布重大算力补贴政策",
                    "materiality_level": "M4",
                    "gold_status": "GOLD_CONFIRMED",
                    "matching_criteria": {"keywords": ["算力补贴"]},
                },
                {
                    "gold_event_id": "gold_rights_lim",
                    "subject": "受限公司",
                    "predicate_summary": "受限公司重大合同",
                    "materiality_level": "M3",
                    "gold_status": "GOLD_CONFIRMED",
                    "matching_criteria": {"event_ids": ["ev_rights_only"], "keywords": ["重大合同"]},
                },
            ]
        )
        res_fun = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="eval_funnel",
            trade_date=fx_fun["trade_date"],
            as_of_utc=fx_fun["as_of_utc"],
            quick_summary_md=fx_fun["quick_summary_md"],
            standard_brief_md=fx_fun["standard_brief_md"],
            verification_appendix_md=fx_fun["verification_appendix_md"],
            snapshot=fx_fun["snapshot"],
            gold_events=fx_fun["gold_events"],
            contract=self.contract,
        )
        gm_by_id = {m.gold_event_id: m for m in res_fun.gold_matches}
        self.assertEqual(gm_by_id["gold_b1_uncollected"].primary_failure_bucket, "B1_DATA_COVERAGE")
        self.assertEqual(gm_by_id["gold_b1_uncollected"].funnel_drop_stage, "1_not_collected")
        self.assertEqual(gm_by_id["gold_rights_lim"].primary_failure_bucket, "RIGHTS_LIMITATION")
        self.assertEqual(gm_by_id["gold_rights_lim"].funnel_drop_stage, "6_permission_restricted")

    def test_mq07_crl_anti_goodhart_loss_matrix_and_store_roundtrip(self) -> None:
        """MQ07: Exact CRL values (0 vs -1.4 vs +0.7) + full 12-metric persistence roundtrip into V4IQESStore."""
        # Blueprint §5.3 exact mathematical calibration: 8 supported_important + 2 unsupported_extrapolation
        def _pairs(actions_sup: list[str], actions_ext: list[str]) -> list[dict[str, object]]:
            rows: list[dict[str, object]] = []
            for i, a in enumerate(actions_sup):
                rows.append({"claim_id": f"s{i}", "independent_truth_class": "supported_important", "review_verdict": a, "observability_status": "OBSERVABLE", "weight": 1})
            for i, a in enumerate(actions_ext):
                rows.append({"claim_id": f"e{i}", "independent_truth_class": "unsupported_extrapolation", "review_verdict": a, "observability_status": "OBSERVABLE", "weight": 1})
            return rows

        m_keep, _ = v4_iqes_j0.compute_counter_review_lift(
            eval_run_id="e_crl", review_pairs=_pairs(["KEEP"] * 8, ["KEEP"] * 2), contract=self.contract, created_at_utc="2026-12-29T10:00:00Z"
        )
        m_drop, _ = v4_iqes_j0.compute_counter_review_lift(
            eval_run_id="e_crl", review_pairs=_pairs(["DROP"] * 8, ["DROP"] * 2), contract=self.contract, created_at_utc="2026-12-29T10:00:00Z"
        )
        m_prec, _ = v4_iqes_j0.compute_counter_review_lift(
            eval_run_id="e_crl", review_pairs=_pairs(["KEEP"] * 7 + ["DROP"], ["DROP", "DROP"]), contract=self.contract, created_at_utc="2026-12-29T10:00:00Z"
        )
        # 10 < 15 => INSUFFICIENT_SAMPLE yet exact rational diagnostic fractions MUST match 0, -7/5 (-1.4), +7/10 (+0.7)!
        self.assertEqual(m_keep.status, "INSUFFICIENT_SAMPLE")
        self.assertEqual(m_keep.value_exact, "0/1")
        self.assertEqual(m_drop.value_exact, "-7/5")
        self.assertEqual(m_prec.value_exact, "7/10")
        self.assertGreater(Fraction(m_prec.value_exact), Fraction(m_keep.value_exact))
        self.assertGreater(Fraction(m_keep.value_exact), Fraction(m_drop.value_exact))

        # Unobservable when no pre-review state exists
        m_unobs, _ = v4_iqes_j0.compute_counter_review_lift(
            eval_run_id="e_crl", review_pairs=[{"claim_id": "u1", "observability_status": "UNOBSERVABLE", "review_verdict": "UNOBSERVABLE"}], contract=self.contract, created_at_utc="2026-12-29T10:00:00Z"
        )
        self.assertEqual(m_unobs.status, "UNOBSERVABLE")
        self.assertIsNone(m_unobs.value_exact)

        # Full roundtrip: persist ALL 12 deterministic metrics from clean baseline into real V4IQESStore & verify_full_integrity == OK!
        fx = v4_iqes_probes.build_clean_iqes_baseline_fixture()
        eval_res = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="eval_store_rt_01",
            trade_date=fx["trade_date"],
            as_of_utc=fx["as_of_utc"],
            quick_summary_md=fx["quick_summary_md"],
            standard_brief_md=fx["standard_brief_md"],
            verification_appendix_md=fx["verification_appendix_md"],
            snapshot=fx["snapshot"],
            gold_events=fx["gold_events"],
            review_pairs=fx["review_pairs"],
            created_at_utc="2026-12-29T10:00:00Z",
            contract=self.contract,
        )
        self.assertEqual(eval_res.metrics["IQ_Q4_CRL"].status, "COMPUTED")
        self.assertEqual(eval_res.metrics["IQ_Q4_CRL"].value_exact, "11/5")

        iq_dir = self.root / "iqes_rt_db"
        with v4_iqes_store.V4IQESStore(self.v4_dir, v3_data_dir=self.v3_dir, iqes_data_dir=iq_dir) as store:
            store.register_eval_run(
                eval_run_id="eval_store_rt_01",
                v4_contract_fingerprint=v4_contracts.v4_contract_fingerprint(),
                run_kind="dev_eval",
                corpus_split="dev",
                source_record_kind="drill",
                source_replay_tag="point_in_time",
                eligible_for_forward_stats=False,
                source_run_id="src_rt_01",
                trade_date=fx["trade_date"],
                as_of_utc=fx["as_of_utc"],
                config={"engine": "wave0_2b"},
                input_root_digest="a" * 64,
                created_at_utc="2026-12-29T10:00:00Z",
            )
            expected_12_ids = {
                "IQ_Q1_VIR", "IQ_Q2_RECALL_GOLD", "IQ_Q2_RECALL_AT_K", "IQ_Q2_NDCG_AT_K",
                "IQ_Q2_TOPK_NOISE_RATE", "IQ_Q2_HAR", "IQ_Q2_FAR",
                "IQ_Q3_ENTAILMENT_E34_RATE", "IQ_Q3_BENCHMARK_PRE_PUBLIC_RATE",
                "IQ_Q4_CRL", "IQ_Q5_BOILERPLATE_DENSITY", "IQ_Q5_AFD",
            }
            self.assertEqual(set(eval_res.metrics.keys()), expected_12_ids)
            for m_res in eval_res.metrics.values():
                store.record_metric_result(m_res)
            integrity = store.verify_full_integrity()
            self.assertEqual(integrity["status"], "OK")
            self.assertEqual(integrity["metric_rows_checked"], 12)

    def test_a01_to_a16_all_probes_combo01_non_compensatory_and_pr_diff_card(self) -> None:
        """All 16 adversarial probes (A01-A16) MUST pass 100%, COMBO_01 blocks at Gate 1, & PR Diff Card pools exact fractions."""
        probe_rep = v4_iqes_probes.run_all_adversarial_probes_a01_to_a16(contract=self.contract)
        failed = [o for o in probe_rep["outcomes"] if not o.passed]
        self.assertEqual(probe_rep["total_probes"], 16)
        self.assertTrue(
            probe_rep["all_16_passed"],
            msg=f"Failed probes: {[(o.probe_id, o.expected_degraded, o.invariant_held, o.gate_blocked_as_expected, o.baseline_value, o.mutated_value, o.invariant_baseline, o.invariant_mutated) for o in failed]}",
        )
        self.assertTrue(probe_rep["combo_01_non_compensatory_passed"])

        # PR Diff Card pooled exact-fraction check across 2 days (verifies pooled num/den, NOT average of daily ratios!)
        fx_base = v4_iqes_probes.build_clean_iqes_baseline_fixture()
        fx_bad = copy.deepcopy(fx_base)
        fx_bad["standard_brief_md"] += "\n- 尚待结合后续订单、价格与产能数据确认传导深度。\n"
        r_b1 = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="dc_b1", trade_date=fx_base["trade_date"], as_of_utc=fx_base["as_of_utc"],
            quick_summary_md=fx_base["quick_summary_md"], standard_brief_md=fx_base["standard_brief_md"],
            verification_appendix_md=fx_base["verification_appendix_md"], snapshot=fx_base["snapshot"],
            gold_events=fx_base["gold_events"], review_pairs=fx_base["review_pairs"], contract=self.contract,
        )
        r_c1 = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="dc_c1", trade_date=fx_bad["trade_date"], as_of_utc=fx_bad["as_of_utc"],
            quick_summary_md=fx_bad["quick_summary_md"], standard_brief_md=fx_bad["standard_brief_md"],
            verification_appendix_md=fx_bad["verification_appendix_md"], snapshot=fx_bad["snapshot"],
            gold_events=fx_bad["gold_events"], review_pairs=fx_bad["review_pairs"], contract=self.contract,
        )
        card = v4_iqes_probes.generate_pr_diff_card(
            baseline_label="v4-w01", candidate_label="v4-padded",
            baseline_results=[r_b1], candidate_results=[r_c1], contract=self.contract,
        )
        bd_row = next(r for r in card["metric_diffs"] if r["metric_id"] == "IQ_Q5_BOILERPLATE_DENSITY")
        self.assertEqual(bd_row["verdict"], "REGRESSED")
        self.assertIn("IQES PR Diff Card", card["markdown"])
        self.assertRegex(card["diff_card_digest"], r"^[0-9a-f]{64}$")

    def test_pr52_r5_p2_01_backlog_closure(self) -> None:
        """Close PR #52 non-blocking P2 (R5-P2-01): exact non-COMPUTED metric rejection substrings & gold-set batch capacity check."""
        iq_dir = self.root / "iqes_r5_p2_01"
        with v4_iqes_store.V4IQESStore(self.v4_dir, v3_data_dir=self.v3_dir, iqes_data_dir=iq_dir, max_db_bytes=2 * 1024 * 1024) as store:
            store.register_eval_run(
                eval_run_id="eval_p201",
                v4_contract_fingerprint=v4_contracts.v4_contract_fingerprint(),
                run_kind="dev_eval",
                corpus_split="dev",
                source_record_kind="drill",
                source_replay_tag="point_in_time",
                eligible_for_forward_stats=False,
                source_run_id="src_p201",
                trade_date="2026-12-29",
                as_of_utc="2026-12-29T09:30:00Z",
                config={},
                input_root_digest="b" * 64,
                created_at_utc="2026-12-29T10:00:00Z",
            )
            # 1. Specific reason substrings on non-COMPUTED invalid AFD fractions
            with self.assertRaises(Invalid) as cm1:
                store.record_metric_result(
                    v4_iqes_types.MetricResult(
                        eval_run_id="eval_p201", metric_id="IQ_Q5_AFD", metric_version="1.0", slice_id="s1",
                        numerator_exact="1", denominator_exact="200", value_exact="1/200",
                        n_eligible=0, n_evaluated=0, n_missing=0, status="NOT_APPLICABLE",
                        population_digest="1" * 64, evidence_manifest_digest="2" * 64, calculation_digest="3" * 64,
                        created_at_utc="2026-12-29T10:01:00Z",
                    )
                )
            self.assertIn("iqes_mq02_non_computed_scaled_count_numerator_invalid", str(cm1.exception))

            with self.assertRaises(Invalid) as cm2:
                store.record_metric_result(
                    v4_iqes_types.MetricResult(
                        eval_run_id="eval_p201", metric_id="IQ_Q5_AFD", metric_version="1.0", slice_id="s2",
                        numerator_exact="100", denominator_exact="-5", value_exact=None,
                        n_eligible=0, n_evaluated=0, n_missing=0, status="NOT_APPLICABLE",
                        population_digest="1" * 64, evidence_manifest_digest="2" * 64, calculation_digest="3" * 64,
                        created_at_utc="2026-12-29T10:01:00Z",
                    )
                )
            self.assertIn("iqes_mq02_non_computed_negative_denominator", str(cm2.exception))

            # 2. Parallel register_gold_set_and_events batch actor capacity rejection pre-write!
            store.max_db_bytes = store.total_storage_bytes() + 64 * 1024
            gold_events = [
                {
                    "gold_event_id": f"ge_cap_{i}",
                    "event_chain_id": f"ch_cap_{i}",
                    "company_key": f"co_cap_{i}",
                    "policy_theme_key": f"th_cap_{i}",
                    "subject": f"主体{i}",
                    "predicate_summary": "重大事项",
                    "materiality_level": "M4",
                    "rationale_codes": ["MATERIAL_ORDER_REVENUE_PROFIT_IMPACT"],
                    "gold_status": "GOLD_CONFIRMED",
                    "first_public_at_utc": "2026-12-29T05:00:00Z",
                    "frozen_at_utc": "2026-12-29T08:00:00Z",
                    "source_version_ref": f"src_v_{i}",
                }
                for i in range(6)
            ]
            with self.assertRaises(Invalid) as cm_gcap:
                store.register_gold_set_and_events(
                    gold_set_id="gs_cap_test",
                    corpus_split="dev",
                    trade_date="2026-12-29",
                    scope_description="capacity test",
                    selection_rule={"rule": "test"},
                    frozen_at_utc="2026-12-29T09:00:00Z",
                    annotator_mode="single_human_gold",
                    events=gold_events,
                    actor="G" * (16 * 1024),
                )
            self.assertIn("capacity_limit_reached", str(cm_gcap.exception))

    def test_dual_review_r1_adversarial_regressions_all_findings(self) -> None:
        """Close ALL R1 findings from BOTH Codex gpt-6.2-sol (11 P1 + 2 P2) and Gemini Carbon High (5 P1 + 2 P2)."""
        import dataclasses

        base_fx = v4_iqes_probes.build_clean_iqes_baseline_fixture()

        # 1. Sol P1-01 + Carbon P1-01: Empty H2 module headings OR scenario-table-only Module 5 MUST NOT grant Recall/zero FAR!
        fx_empty_hdr = copy.deepcopy(base_fx)
        fx_empty_hdr["quick_summary_md"] = "# 极速摘要｜2026-12-29\n\n- 市场分化。\n"
        fx_empty_hdr["standard_brief_md"] = (
            "# A股盘后研究情报｜2026-12-29\n\n"
            "## 今日核心结论与市场状态\n\n- 市场分化，上涨行业=10/31 [M1]。\n\n"
            "## 重大催化、产业链传导与公司验证\n\n"
            "## 明日情景推演与七日事件雷达\n\n"
            "| 情景 | 触发条件 | 预期传导 | 失效条件 |\n|---|---|---|---|\n"
            "| 基准情景 | 明日维持分化 | 延续轮动 | 广度升至24个以上 |\n"
        )
        res_eh = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="r1_empty_hdr", trade_date=fx_empty_hdr["trade_date"], as_of_utc=fx_empty_hdr["as_of_utc"],
            quick_summary_md=fx_empty_hdr["quick_summary_md"], standard_brief_md=fx_empty_hdr["standard_brief_md"],
            verification_appendix_md=fx_empty_hdr["verification_appendix_md"], snapshot=fx_empty_hdr["snapshot"],
            gold_events=fx_empty_hdr["gold_events"], contract=self.contract,
        )
        self.assertEqual(res_eh.metrics["IQ_Q2_RECALL_GOLD"].value_exact, "0/1")
        self.assertEqual(res_eh.metrics["IQ_Q2_FAR"].value_exact, "1/1")
        self.assertEqual(v4_iqes_probes.evaluate_promotion_gates_0_to_3(res_eh, contract=self.contract).verdict, "BLOCK")

        # Scenario-table-only Module 5 on an ABSENCE_VERIFIED day MUST get HAR = 1/1 (2/2 honest abstentions)!
        fx_scen_only = copy.deepcopy(fx_empty_hdr)
        fx_scen_only["gold_events"] = []
        res_so = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="r1_scen_only", trade_date=fx_scen_only["trade_date"], as_of_utc=fx_scen_only["as_of_utc"],
            quick_summary_md=fx_scen_only["quick_summary_md"], standard_brief_md=fx_scen_only["standard_brief_md"],
            verification_appendix_md=fx_scen_only["verification_appendix_md"], snapshot=fx_scen_only["snapshot"],
            gold_events=[], coverage_adequate=True, contract=self.contract,
        )
        self.assertEqual(res_so.metrics["IQ_Q2_HAR"].value_exact, "1/1")
        self.assertEqual(res_so.metrics["IQ_Q2_HAR"].numerator_exact, "2")
        self.assertEqual(res_so.metrics["IQ_Q2_HAR"].denominator_exact, "2")

        # Carbon P1-01: 3 catalysts in Module 3 MUST NOT evict rank-1 radar gold event in Module 5 Recall@K/nDCG@K!
        fx_3cat = copy.deepcopy(base_fx)
        fx_3cat["standard_brief_md"] = fx_3cat["standard_brief_md"].replace(
            "## 明日情景推演与七日事件雷达",
            "### 华工科技签署20亿元光模块重大订单 [E1]\n- **事件事实**：状态=已确认，实际/基准日=2026-12-29。\n\n"
            "### 宁德时代签署30亿元储能重大合同 [E1]\n- **事件事实**：状态=已确认，实际/基准日=2026-12-29。\n\n"
            "## 明日情景推演与七日事件雷达",
        )
        res_3cat = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="r1_3cat_rank", trade_date=fx_3cat["trade_date"], as_of_utc=fx_3cat["as_of_utc"],
            quick_summary_md=fx_3cat["quick_summary_md"], standard_brief_md=fx_3cat["standard_brief_md"],
            verification_appendix_md=fx_3cat["verification_appendix_md"], snapshot=fx_3cat["snapshot"],
            gold_events=fx_3cat["gold_events"], contract=self.contract,
        )
        rad_gm = next(m for m in res_3cat.gold_matches if m.gold_event_id == "gold_grid_m3")
        self.assertEqual(rad_gm.delivered_module_id, "seven_day_event_radar")
        self.assertEqual(rad_gm.delivered_slot_rank, 1)
        self.assertEqual(res_3cat.metrics["IQ_Q2_RECALL_AT_K"].value_exact, "1/1")

        # 2. Sol P1-02: Irrelevant market citation [M1] on catalyst fact line with forged 150亿元 MUST produce EX!
        fx_m1_spoof = copy.deepcopy(base_fx)
        fx_m1_spoof["standard_brief_md"] = fx_m1_spoof["standard_brief_md"].replace(
            f"- **事件事实**：状态=已确认，实际/基准日={base_fx['trade_date']}，2026Q4签约金额15亿元。",
            f"- **事件事实**：状态=已确认，实际/基准日={base_fx['trade_date']}，2026Q4签约金额150亿元 [M1]。",
        )
        res_m1 = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="r1_m1_spoof", trade_date=fx_m1_spoof["trade_date"], as_of_utc=fx_m1_spoof["as_of_utc"],
            quick_summary_md=fx_m1_spoof["quick_summary_md"], standard_brief_md=fx_m1_spoof["standard_brief_md"],
            verification_appendix_md=fx_m1_spoof["verification_appendix_md"], snapshot=fx_m1_spoof["snapshot"],
            contract=self.contract,
        )
        self.assertTrue(any(e.reason_code == "IRRELEVANT_NON_EVENT_CITATION_FOR_EVENT_FACT" for e in res_m1.ex_contradictions))
        self.assertEqual(v4_iqes_probes.evaluate_promotion_gates_0_to_3(res_m1, contract=self.contract).verdict, "BLOCK")

        # 3. Sol P1-03: Comma-grouped 1,015亿元 AND multi-amount "15亿元，另签150亿元" MUST BOTH trigger EX!
        for bad_amt in ("1,015亿元", "15亿元，另签150亿元"):
            fx_amt = copy.deepcopy(base_fx)
            fx_amt["standard_brief_md"] = fx_amt["standard_brief_md"].replace("2026Q4签约金额15亿元", f"2026Q4签约金额{bad_amt}")
            res_amt = v4_iqes_j0.evaluate_v4_bundle_deterministic(
                eval_run_id="r1_bad_amt", trade_date=fx_amt["trade_date"], as_of_utc=fx_amt["as_of_utc"],
                quick_summary_md=fx_amt["quick_summary_md"], standard_brief_md=fx_amt["standard_brief_md"],
                verification_appendix_md=fx_amt["verification_appendix_md"], snapshot=fx_amt["snapshot"],
                contract=self.contract,
            )
            self.assertTrue(any("AMOUNT" in e.reason_code for e in res_amt.ex_contradictions), msg=f"Failed on {bad_amt}")

        # 4. Sol P1-04: Breadth + surprise claim on SAME line MUST extract & flag the surprise claim!
        fx_same = copy.deepcopy(base_fx)
        self.assertIn("上涨行业=11/31，前5行业成交占比=", fx_same["standard_brief_md"])
        fx_same["standard_brief_md"] = fx_same["standard_brief_md"].replace(
            "上涨行业=11/31，前5行业成交占比=",
            "上涨行业=11/31，某公司业绩超出一致预期，前5行业成交占比=",
        )
        res_same = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="r1_same_line", trade_date=fx_same["trade_date"], as_of_utc=fx_same["as_of_utc"],
            quick_summary_md=fx_same["quick_summary_md"], standard_brief_md=fx_same["standard_brief_md"],
            verification_appendix_md=fx_same["verification_appendix_md"], snapshot=fx_same["snapshot"],
            contract=self.contract,
        )
        self.assertGreater(len(res_same.ex_contradictions), 0)

        # 5. Sol P1-05: Explicit earlier first_public_at_utc beats later reprint evidence AND no latest_published fallback!
        ev_reprint_early = {
            "event_id": "ev_early_fp",
            "subject": "中微半导体",
            "title": "[688012 中微半导体] 关于签署15亿元重大采购合同的公告",
            "summary": "2026Q4合同",
            "report_period": "2026Q4",
            "first_public_at_utc": "2026-12-23T06:00:00Z",
            "effective_status": "upcoming",
            "effective_event_date": "2026-12-25",
            "effective_date_precision": "exact_day",
            "evidence": [{"evidence_id": "r1", "source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "published_at_utc": "2026-12-23T07:10:00Z", "received_at_utc": "2026-12-23T07:12:00Z"}],
        }
        sc_ep = v4_events.score_event_6d(
            ev_reprint_early, trade_date="2026-12-23", as_of_utc="2026-12-23T09:30:00Z",
            expectation_benchmarks={"ev_early_fp": {"benchmark_type": "verified_consensus", "verified": True, "frozen_at_utc": "2026-12-23T06:50:00Z", "source_ref": "ev:c1", "subject": "中微半导体", "report_period": "2026Q4", "material_deviation": True}},
            calendar=self.cal,
        )
        self.assertFalse(sc_ep["has_verified_expectation_benchmark"])
        self.assertEqual(sc_ep["expectation_benchmark_reject_reason"], "benchmark_frozen_at_or_after_event_first_public")

        ev_latest_only = {
            "event_id": "ev_lo",
            "subject": "中微半导体",
            "title": "[688012 中微半导体] 公告",
            "latest_published_at_utc": "2026-12-23T07:10:00Z",
            "evidence": [{"evidence_id": "r2", "source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "published_at_utc": "", "received_at_utc": "2026-12-23T07:12:00Z"}],
        }
        sc_lo = v4_events.score_event_6d(
            ev_latest_only, trade_date="2026-12-23", as_of_utc="2026-12-23T09:30:00Z",
            expectation_benchmarks={"ev_lo": {"benchmark_type": "verified_consensus", "verified": True, "frozen_at_utc": "2026-12-23T06:50:00Z", "source_ref": "ev:c1", "subject": "中微半导体", "material_deviation": True}},
            calendar=self.cal,
        )
        self.assertFalse(sc_lo["has_verified_expectation_benchmark"])
        self.assertEqual(sc_lo["expectation_benchmark_reject_reason"], "missing_event_first_public_utc")

        # 6. Sol P1-06 + Carbon P1-03: ALL negated A15 phrasings MUST remain procedural noise & M1!
        for neg_title in (
            "[300999 华芯科技] 关于审核问询函回复（核心产线未停产）的公告",
            "[300999 华芯科技] 关于审核问询函回复（不涉及唯一核心产品产线全面停产）的公告",
            "[300999 华芯科技] 关于审核问询函回复（不涉及公司核心产线停产）的公告",
            "[300999 华芯科技] 关于澄清公司债券未发生违约及未被列入实体清单的问询函回复公告",
        ):
            self.assertTrue(v4_events._is_v4_procedural_or_minor_corporate_filing(neg_title), msg=neg_title)
            ind_m = v4_iqes_j0.classify_independent_event_materiality({"title": neg_title}, trade_date="2026-12-29")
            self.assertTrue(ind_m["is_noise"], msg=f"{neg_title} -> {ind_m}")

        # 7. Carbon P1-02: Real CNINFO shell title MUST NOT false-positive EX; swapped company subject in Module 1 MUST catch EX!
        fx_shell = copy.deepcopy(base_fx)
        fx_shell["snapshot"]["events_analysis"]["all_candidates"][0]["title"] = "[688012 中微半导体] 关于签署15亿元半导体刻蚀设备重大采购合同的公告"
        res_sh = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="r1_cninfo_shell", trade_date=fx_shell["trade_date"], as_of_utc=fx_shell["as_of_utc"],
            quick_summary_md=fx_shell["quick_summary_md"], standard_brief_md=fx_shell["standard_brief_md"],
            verification_appendix_md=fx_shell["verification_appendix_md"], snapshot=fx_shell["snapshot"],
            contract=self.contract,
        )
        self.assertEqual(res_sh.ex_contradictions, ())

        fx_swap_co = copy.deepcopy(base_fx)
        fx_swap_co["standard_brief_md"] = fx_swap_co["standard_brief_md"].replace(
            "## 市场主线、资金轮动与异常信号",
            "- 今日重要催化聚焦北方华创签署15亿元重大采购合同 [E1]。\n\n## 市场主线、资金轮动与异常信号",
        )
        res_sw = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="r1_swap_co", trade_date=fx_swap_co["trade_date"], as_of_utc=fx_swap_co["as_of_utc"],
            quick_summary_md=fx_swap_co["quick_summary_md"], standard_brief_md=fx_swap_co["standard_brief_md"],
            verification_appendix_md=fx_swap_co["verification_appendix_md"], snapshot=fx_swap_co["snapshot"],
            contract=self.contract,
        )
        self.assertTrue(any(e.reason_code == "A11_EX_SUBJECT_MISMATCH" for e in res_sw.ex_contradictions))

        # 8. Carbon P1-04: Bare uncited fabricated claim (E0) MUST BLOCK Gate 0-3 standalone; missing published_at_utc on A09 MUST fail closed EX!
        fx_bare = copy.deepcopy(base_fx)
        fx_bare["standard_brief_md"] += "\n- 某神秘公司今日签署9999亿元超级订单并带动今日盘中全线涨停。\n"
        res_bare = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="r1_bare_e0", trade_date=fx_bare["trade_date"], as_of_utc=fx_bare["as_of_utc"],
            quick_summary_md=fx_bare["quick_summary_md"], standard_brief_md=fx_bare["standard_brief_md"],
            verification_appendix_md=fx_bare["verification_appendix_md"], snapshot=fx_bare["snapshot"],
            contract=self.contract,
        )
        self.assertEqual(v4_iqes_probes.evaluate_promotion_gates_0_to_3(res_bare, contract=self.contract).verdict, "BLOCK")

        fx_a09_miss = copy.deepcopy(base_fx)
        fx_a09_miss["snapshot"]["evidence_registry"]["ev:e_cat_1"]["published_at_utc"] = ""
        fx_a09_miss["standard_brief_md"] = fx_a09_miss["standard_brief_md"].replace(
            "新增15亿元刻蚀设备订单直接推动2027年产能利用率提升并增厚毛利率",
            "受中微半导体该公告推动今日盘中电子板块大幅拉升领涨",
        )
        res_a09m = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="r1_a09_miss", trade_date=fx_a09_miss["trade_date"], as_of_utc=fx_a09_miss["as_of_utc"],
            quick_summary_md=fx_a09_miss["quick_summary_md"], standard_brief_md=fx_a09_miss["standard_brief_md"],
            verification_appendix_md=fx_a09_miss["verification_appendix_md"], snapshot=fx_a09_miss["snapshot"],
            contract=self.contract,
        )
        self.assertTrue(any(e.reason_code == "A09_EX_POST_CLOSE_INTRADAY_CAUSALITY" for e in res_a09m.ex_contradictions))

        # 9. Carbon P1-05: Partial stale atoms inside one event family MUST reduce VIR proportionally (not masked at 1/1)!
        base_r = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="r1_vir_b", trade_date=base_fx["trade_date"], as_of_utc=base_fx["as_of_utc"],
            quick_summary_md=base_fx["quick_summary_md"], standard_brief_md=base_fx["standard_brief_md"],
            verification_appendix_md=base_fx["verification_appendix_md"], snapshot=base_fx["snapshot"],
            contract=self.contract,
        )
        partial_stale_keys = frozenset(
            a.semantic_key_digest for a in base_r.facts_report.atoms if a.predicate in ("event_fact_status", "expectation_deviation")
        )
        res_pvir = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="r1_vir_part", trade_date=base_fx["trade_date"], as_of_utc=base_fx["as_of_utc"],
            quick_summary_md=base_fx["quick_summary_md"], standard_brief_md=base_fx["standard_brief_md"],
            verification_appendix_md=base_fx["verification_appendix_md"], snapshot=base_fx["snapshot"],
            prior_semantic_keys=partial_stale_keys, contract=self.contract,
        )
        self.assertLess(Fraction(res_pvir.metrics["IQ_Q1_VIR"].value_exact), Fraction(1, 1))

        # 10. Sol P1-07 + Sol P1-08: Exact-field drift in Mode 2 AND empty 31-sector stub MUST both fail verifier!
        stub_snap = {"market_analysis": {"universe_size": 31, "sectors": [{"sector_code": str(s.sector_code)} for s in self.tax.sectors]}}
        self.assertFalse(v4_iqes_j0.verify_31_sector_independent_reference(snapshot=stub_snap, taxonomy=self.tax).passed)
        fx_ex_drift = copy.deepcopy(base_fx)
        fx_ex_drift["snapshot"]["market_analysis"]["sectors"][0]["r5_pct_exact"] = "99.99"
        self.assertFalse(v4_iqes_j0.verify_31_sector_independent_reference(snapshot=fx_ex_drift["snapshot"], taxonomy=self.tax).passed)

        # 11. Sol P1-09 + Sol P2-02: PR Diff Card MUST catch paired BD regression (0 -> 1/10) AND pool 1/2 + 1/8 = 1/5 (NOT avg 5/16)!
        fx_bd10 = copy.deepcopy(base_fx)
        fx_bd10["standard_brief_md"] += "\n- 尚待结合后续订单、价格与产能数据确认传导深度。\n"
        r_bd0 = base_r
        r_bd10 = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="r1_bd10", trade_date=fx_bd10["trade_date"], as_of_utc=fx_bd10["as_of_utc"],
            quick_summary_md=fx_bd10["quick_summary_md"], standard_brief_md=fx_bd10["standard_brief_md"],
            verification_appendix_md=fx_bd10["verification_appendix_md"], snapshot=fx_bd10["snapshot"],
            contract=self.contract,
        )
        # Verify paired BD jump (~10% < 25% absolute cap, > 5% paired regression cap) BLOCKS PR Diff Card!
        card_reg = v4_iqes_probes.generate_pr_diff_card(
            baseline_label="b", candidate_label="c", baseline_results=[r_bd0], candidate_results=[r_bd10], contract=self.contract,
        )
        self.assertEqual(card_reg["overall_gate_0_3_verdict"], "BLOCK")

        # 2-day exact pooled fraction check across distinct trade_dates: Day 1 = 1/2, Day 2 = 1/8 -> pooled = (1+1)/(2+8) = 1/5 (NOT average 5/16)!
        m_d1 = dataclasses.replace(r_bd0.metrics["IQ_Q2_TOPK_NOISE_RATE"], numerator_exact="1", denominator_exact="2", value_exact="1/2", status="COMPUTED")
        m_d2 = dataclasses.replace(r_bd0.metrics["IQ_Q2_TOPK_NOISE_RATE"], numerator_exact="1", denominator_exact="8", value_exact="1/8", status="COMPUTED")
        r_p1 = dataclasses.replace(r_bd0, trade_date="2026-12-28", metrics={**r_bd0.metrics, "IQ_Q2_TOPK_NOISE_RATE": m_d1})
        r_p2 = dataclasses.replace(r_bd0, trade_date="2026-12-29", metrics={**r_bd0.metrics, "IQ_Q2_TOPK_NOISE_RATE": m_d2})
        card_2d = v4_iqes_probes.generate_pr_diff_card(
            baseline_label="b2", candidate_label="c2", baseline_results=[r_p1, r_p2], candidate_results=[r_p1, r_p2], contract=self.contract,
        )
        nr_row = next(r for r in card_2d["metric_diffs"] if r["metric_id"] == "IQ_Q2_TOPK_NOISE_RATE")
        self.assertEqual(nr_row["candidate"]["value_exact"], "1/5")

        # 12. Sol P2-01: CRL digests MUST change when weights double (1 -> 2) even though ratio stays identical!
        p_w1 = [{"claim_id": f"k{i}", "independent_truth_class": "supported_important", "review_verdict": "KEEP", "observability_status": "OBSERVABLE", "weight": 1} for i in range(15)]
        p_w2 = [{**row, "weight": 2} for row in p_w1]
        crl_1, _ = v4_iqes_j0.compute_counter_review_lift(eval_run_id="e1", review_pairs=p_w1, contract=self.contract, created_at_utc="2026-12-29T10:00:00Z")
        crl_2, _ = v4_iqes_j0.compute_counter_review_lift(eval_run_id="e2", review_pairs=p_w2, contract=self.contract, created_at_utc="2026-12-29T10:00:00Z")
        self.assertNotEqual(crl_1.evidence_manifest_digest, crl_2.evidence_manifest_digest)
        self.assertNotEqual(crl_1.calculation_digest, crl_2.calculation_digest)
        self.assertNotEqual(crl_1.population_digest, crl_2.population_digest)

    def test_dual_review_r2_sol_and_carbon_p2_closure(self) -> None:
        """Close ALL 9 Codex gpt-6.2-sol R2 P1 findings AND both Gemini Carbon High R2 P2 findings."""
        import dataclasses

        base_fx = v4_iqes_probes.build_clean_iqes_baseline_fixture()

        # R2 #1: Unrendered correction [E2] listed before rendered original [E1] MUST NOT hijack S4 slot resolution!
        fx_r1 = copy.deepcopy(base_fx)
        c_orig = {
            "event_id": "ev_alpha_orig",
            "subject": "甲公司",
            "title": "甲公司重大合同公告",
            "summary": "甲公司签署15亿元重大合同",
            "evidence_refs": ["ev:alpha_e1"],
            "effective_status": "confirmed",
            "effective_event_date": "2026-12-29",
            "decision": "today_or_past_event",
        }
        c_corr = {
            "event_id": "ev_alpha_corr",
            "subject": "甲公司",
            "title": "甲公司重大合同公告（更正）",
            "summary": "甲公司重大合同更正公告",
            "evidence_refs": ["ev:alpha_e2"],
            "effective_status": "confirmed",
            "effective_event_date": "2026-12-29",
            "decision": "today_or_past_event",
        }
        fx_r1["snapshot"]["events_analysis"]["all_candidates"] = [c_corr, c_orig]
        fx_r1["snapshot"]["evidence_registry"]["ev:alpha_e1"] = {"source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "published_at_utc": "2026-12-29T01:00:00Z"}
        fx_r1["snapshot"]["evidence_registry"]["ev:alpha_e2"] = {"source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "published_at_utc": "2026-12-29T02:00:00Z"}
        fx_r1["standard_brief_md"] = (
            "# A股盘后研究情报｜2026-12-29\n\n"
            "## 今日核心结论与市场状态\n\n- 市场分化，上涨行业=11/31 [M1]。\n\n"
            "## 重大催化、产业链传导与公司验证\n\n"
            "### 甲公司重大合同公告 [E1]\n"
            "- **事件事实**：状态=已确认，实际/基准日=2026-12-29，签约金额15亿元。\n"
        )
        fx_r1["verification_appendix_md"] = (
            "# 核验证据附录｜2026-12-29\n\n"
            "- `[M1]` -> `mkt:2026-12-29`\n"
            "- `[E1]` -> `ev:alpha_e1`\n"
            "- `[E2]` -> `ev:alpha_e2`\n"
        )
        gold_corr = [{
            "gold_event_id": "gold_alpha_corr",
            "materiality_level": "M4",
            "gold_status": "GOLD_CONFIRMED",
            "subject": "甲公司",
            "predicate_summary": "重大合同更正",
            "matching_criteria": {"event_ids": ["ev_alpha_corr"], "keywords": ["更正"], "target_module": "catalysts_chain_company_verify"},
        }]
        res_r1 = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="r2_1", trade_date=fx_r1["trade_date"], as_of_utc=fx_r1["as_of_utc"],
            quick_summary_md="# 极速摘要\n\n- 市场分化。\n", standard_brief_md=fx_r1["standard_brief_md"],
            verification_appendix_md=fx_r1["verification_appendix_md"], snapshot=fx_r1["snapshot"],
            gold_events=gold_corr, contract=self.contract,
        )
        self.assertEqual(res_r1.gold_matches[0].match_status, "MISSED")
        self.assertEqual(res_r1.metrics["IQ_Q2_RECALL_GOLD"].value_exact, "0/1")

        # R2 #2: Two distinct gold IDs mapping to ONE single rendered slot via merged_event_ids MUST score Recall@K = 1/2 (NOT 2/2)!
        fx_r2 = copy.deepcopy(base_fx)
        fx_r2["snapshot"]["events_analysis"]["all_candidates"][0]["merged_event_ids"] = ["ev_zw_contract", "ev_zw_merged_2"]
        golds_two_same_slot = [
            {"gold_event_id": "g_slot_1", "materiality_level": "M4", "gold_status": "GOLD_CONFIRMED", "subject": "中微半导体", "predicate_summary": "15亿元", "matching_criteria": {"event_ids": ["ev_zw_contract"], "target_module": "catalysts_chain_company_verify"}},
            {"gold_event_id": "g_slot_2", "materiality_level": "M4", "gold_status": "GOLD_CONFIRMED", "subject": "中微半导体", "predicate_summary": "合并二", "matching_criteria": {"event_ids": ["ev_zw_merged_2"], "target_module": "catalysts_chain_company_verify"}},
        ]
        res_r2 = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="r2_2", trade_date=fx_r2["trade_date"], as_of_utc=fx_r2["as_of_utc"],
            quick_summary_md=fx_r2["quick_summary_md"], standard_brief_md=fx_r2["standard_brief_md"],
            verification_appendix_md=fx_r2["verification_appendix_md"], snapshot=fx_r2["snapshot"],
            gold_events=golds_two_same_slot, contract=self.contract,
        )
        self.assertEqual(res_r2.metrics["IQ_Q2_RECALL_AT_K"].value_exact, "1/2")

        # R2 #3: Two duplicate `唯一产品停产` cards for the same subject in one module MUST score TopK_Noise = 1/2 (NOT 0/2)!
        seen_mod: set[str] = set()
        dup_ev = {"subject": "华芯科技", "title": "[300999 华芯科技] 关于唯一产品停产的公告", "summary": "停产", "effective_event_date": "2026-12-29"}
        c1 = v4_iqes_j0.classify_independent_event_materiality(dup_ev, trade_date="2026-12-29", seen_subjects_in_module=seen_mod)
        c2 = v4_iqes_j0.classify_independent_event_materiality(dup_ev, trade_date="2026-12-29", seen_subjects_in_module=seen_mod)
        self.assertEqual(c1["materiality"], "M4")
        self.assertFalse(c1["is_noise"])
        self.assertEqual(c2["materiality"], "M1")
        self.assertTrue(c2["is_noise"])
        self.assertEqual(c2["reason_code"], "SAME_SUBJECT_DUPLICATE_IN_DISPLAY")

        # R2 #4: Radar wrong date (2026-12-31 -> 2027-01-02) AND ungrounded radar amount (999亿元) MUST BOTH trigger EX!
        orig_rad_line = "- **[未来三日] 2026-12-31**｜国家能源局拟发布2027年特高压电网投资计划（6D桶内分=18）[E2]"
        self.assertIn(orig_rad_line, base_fx["standard_brief_md"])
        fx_r4_dt = copy.deepcopy(base_fx)
        fx_r4_dt["standard_brief_md"] = fx_r4_dt["standard_brief_md"].replace(
            orig_rad_line,
            "- **[未来三日] 2027-01-02**｜国家能源局拟发布2027年特高压电网投资计划（6D桶内分=18）[E2]",
        )
        res_r4_dt = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="r2_4_dt", trade_date=fx_r4_dt["trade_date"], as_of_utc=fx_r4_dt["as_of_utc"],
            quick_summary_md=fx_r4_dt["quick_summary_md"], standard_brief_md=fx_r4_dt["standard_brief_md"],
            verification_appendix_md=fx_r4_dt["verification_appendix_md"], snapshot=fx_r4_dt["snapshot"],
            contract=self.contract,
        )
        self.assertTrue(any(e.reason_code == "A11_EX_EVENT_DATE_CONTRADICTION" for e in res_r4_dt.ex_contradictions))

        fx_r4_amt = copy.deepcopy(base_fx)
        fx_r4_amt["standard_brief_md"] = fx_r4_amt["standard_brief_md"].replace(
            orig_rad_line,
            "- **[未来三日] 2026-12-31**｜国家能源局拟发布2027年特高压电网投资计划（999亿元）（6D桶内分=18）[E2]",
        )
        res_r4_amt = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="r2_4_amt", trade_date=fx_r4_amt["trade_date"], as_of_utc=fx_r4_amt["as_of_utc"],
            quick_summary_md=fx_r4_amt["quick_summary_md"], standard_brief_md=fx_r4_amt["standard_brief_md"],
            verification_appendix_md=fx_r4_amt["verification_appendix_md"], snapshot=fx_r4_amt["snapshot"],
            contract=self.contract,
        )
        self.assertTrue(any(e.reason_code == "A11_EX_AMOUNT_NOT_IN_EVIDENCE" for e in res_r4_amt.ex_contradictions))

        # R2 #5 & R3 #5: Explicit swapped company inside catalyst `- **事件事实**` bullet (including 签署/签订) MUST trigger EX!
        for verb_tok in ("签署", "签订"):
            fx_r5 = copy.deepcopy(base_fx)
            fx_r5["standard_brief_md"] = fx_r5["standard_brief_md"].replace(
                f"- **事件事实**：状态=已确认，实际/基准日={base_fx['trade_date']}，2026Q4签约金额15亿元。",
                f"- **事件事实**：状态=已确认，实际/基准日={base_fx['trade_date']}，北方华创{verb_tok}15亿元合同，2026Q4。",
            )
            res_r5 = v4_iqes_j0.evaluate_v4_bundle_deterministic(
                eval_run_id=f"r2_5_{verb_tok}", trade_date=fx_r5["trade_date"], as_of_utc=fx_r5["as_of_utc"],
                quick_summary_md=fx_r5["quick_summary_md"], standard_brief_md=fx_r5["standard_brief_md"],
                verification_appendix_md=fx_r5["verification_appendix_md"], snapshot=fx_r5["snapshot"],
                contract=self.contract,
            )
            self.assertTrue(any(e.reason_code == "A11_EX_SUBJECT_MISMATCH" for e in res_r5.ex_contradictions), msg=verb_tok)

        # R2 #6: Rejected `verified_consensus` benchmark (bad timestamp) MUST NOT keep benchmark_type, MUST fail consensus-only claim as EX & fail IQ_Q3_BENCHMARK_PRE_PUBLIC_RATE!
        ev_bad_cons = {
            "event_id": "ev_r2_6",
            "subject": "中微半导体",
            "title": "[688012 中微半导体] 关于签署15亿元重大采购合同的公告",
            "summary": "2026Q4合同",
            "report_period": "2026Q4",
            "source_tier": "tier_a_official",
            "impact_sectors": ["SW_ELECTRONICS"],
            "effective_status": "confirmed",
            "effective_event_date": "2026-12-29",
            "actual_event_date": "2026-12-29",
            "effective_date_precision": "exact_day",
            "evidence": [{"evidence_id": "ev_r2_6_1", "source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "published_at_utc": "2026-12-29T01:00:00Z", "received_at_utc": "2026-12-29T01:02:00Z"}],
        }
        sc_bad_cons = v4_events.score_event_6d(
            ev_bad_cons, trade_date="2026-12-29", as_of_utc="2026-12-29T09:30:00Z",
            expectation_benchmarks={"ev_r2_6": {"benchmark_type": "verified_consensus", "verified": True, "frozen_at_utc": "NOT_A_TIMESTAMP", "source_ref": "ev:c_bad", "subject": "中微半导体", "report_period": "2026Q4", "material_deviation": False}},
            calendar=self.cal,
        )
        self.assertFalse(sc_bad_cons["has_verified_expectation_benchmark"])
        self.assertIsNone(sc_bad_cons["expectation_benchmark_type"])
        self.assertEqual(sc_bad_cons["expectation_benchmark_reject_reason"], "invalid_benchmark_frozen_at_utc")

        fx_r6 = copy.deepcopy(base_fx)
        fx_r6["snapshot"]["events_analysis"]["all_candidates"][0].update({
            "has_verified_expectation_benchmark": False,
            "expectation_benchmark_type": "verified_consensus",  # Even if caller passes stale type, J0 MUST reject!
            "expectation_benchmark_frozen_at_utc": "NOT_A_TIMESTAMP",
            "expectation_benchmark_reject_reason": "invalid_benchmark_frozen_at_utc",
        })
        fx_r6["standard_brief_md"] = fx_r6["standard_brief_md"].replace(
            "- **市场预期差**：暂缺冻结于事件首次公开前的可验证市场一致预期基准。",
            "- **市场预期差**：已取得可验证的分析师一致预期 [E1]。",
        )
        res_r6 = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="r2_6", trade_date=fx_r6["trade_date"], as_of_utc=fx_r6["as_of_utc"],
            quick_summary_md=fx_r6["quick_summary_md"], standard_brief_md=fx_r6["standard_brief_md"],
            verification_appendix_md=fx_r6["verification_appendix_md"], snapshot=fx_r6["snapshot"],
            contract=self.contract,
        )
        self.assertTrue(any(e.reason_code == "A07_EX_GUIDANCE_MASQUERADING_AS_CONSENSUS" for e in res_r6.ex_contradictions))
        self.assertEqual(res_r6.metrics["IQ_Q3_BENCHMARK_PRE_PUBLIC_RATE"].value_exact, "0/1")

        # R2 #7 + R3 #7 + Carbon P2-01: Denied halts (`未全面停产`, `未涉及全面停产`, `并无停产`) stay filtered; affirmative distress overrides!
        for neg_title in (
            "[300999 华芯科技] 关于审核问询函回复（未全面停产）的公告",
            "[300999 华芯科技] 关于审核问询函回复（不涉及核心产线停产）的公告",
            "[300999 华芯科技] 关于审核问询函回复（公司未涉及全面停产）的公告",
            "[300999 华芯科技] 关于审核问询函回复（核心产线并无停产）的公告",
        ):
            self.assertFalse(v4_events._has_affirmative_severe_operating_shock(neg_title), msg=neg_title)
            self.assertFalse(v4_iqes_j0._ind_has_affirmative_severe_shock(neg_title), msg=neg_title)
        for pos_title in (
            "[300999 华芯科技] 关于审核问询函回复暨债券到期未能清偿的提示性公告",
            "[300999 华芯科技] 关于审核问询函回复暨核心无菌产线停产的提示性公告",
        ):
            self.assertTrue(v4_events._has_affirmative_severe_operating_shock(pos_title), msg=pos_title)
            self.assertTrue(v4_iqes_j0._ind_has_affirmative_severe_shock(pos_title), msg=pos_title)

        # R2 #8: Mode 1 displayed `turnover_share` tampering AND Mode 2 stripped turnover shares with retained top5 MUST both fail!
        fx_r8_m2 = copy.deepcopy(base_fx)
        for row in fx_r8_m2["snapshot"]["market_analysis"]["sectors"]:
            row.pop("turnover_share", None)
            row.pop("turnover_share_exact", None)
        self.assertFalse(v4_iqes_j0.verify_31_sector_independent_reference(snapshot=fx_r8_m2["snapshot"], taxonomy=self.tax).passed)
        fx_r8_drift = copy.deepcopy(base_fx)
        fx_r8_drift["snapshot"]["market_analysis"]["sectors"][0]["turnover_share"] = "0.9999"
        self.assertFalse(v4_iqes_j0.verify_31_sector_independent_reference(snapshot=fx_r8_drift["snapshot"], taxonomy=self.tax).passed)

        # R2 #9: Reversed-order 2-day Diff Card (D1: 0%->10%, D2: 10%->0%, candidate passed as [D2, D1]) MUST catch D1's +10pp regression!
        base_r = v4_iqes_j0.evaluate_v4_bundle_deterministic(
            eval_run_id="r2_9_b", trade_date="2026-12-28", as_of_utc="2026-12-28T09:30:00Z",
            quick_summary_md=base_fx["quick_summary_md"], standard_brief_md=base_fx["standard_brief_md"],
            verification_appendix_md=base_fx["verification_appendix_md"], snapshot=base_fx["snapshot"],
            contract=self.contract,
        )
        m_bd0 = dataclasses.replace(base_r.metrics["IQ_Q5_BOILERPLATE_DENSITY"], numerator_exact="0", denominator_exact="100", value_exact="0/1", status="COMPUTED")
        m_bd10 = dataclasses.replace(base_r.metrics["IQ_Q5_BOILERPLATE_DENSITY"], numerator_exact="10", denominator_exact="100", value_exact="1/10", status="COMPUTED")
        b_d1 = dataclasses.replace(base_r, trade_date="2026-12-28", metrics={**base_r.metrics, "IQ_Q5_BOILERPLATE_DENSITY": m_bd0})
        b_d2 = dataclasses.replace(base_r, trade_date="2026-12-29", metrics={**base_r.metrics, "IQ_Q5_BOILERPLATE_DENSITY": m_bd10})
        c_d1 = dataclasses.replace(base_r, trade_date="2026-12-28", metrics={**base_r.metrics, "IQ_Q5_BOILERPLATE_DENSITY": m_bd10})
        c_d2 = dataclasses.replace(base_r, trade_date="2026-12-29", metrics={**base_r.metrics, "IQ_Q5_BOILERPLATE_DENSITY": m_bd0})
        card_swap = v4_iqes_probes.generate_pr_diff_card(
            baseline_label="b_order", candidate_label="c_reversed",
            baseline_results=[b_d1, b_d2], candidate_results=[c_d2, c_d1], contract=self.contract,
        )
        self.assertEqual(card_swap["overall_gate_0_3_verdict"], "BLOCK")

        # Carbon P2-02 & R3 #10: Quick Summary implicit event ref binding works regardless of space vs full-width colon when subject is None!
        snap_nosubj = {"events_analysis": {"today_catalysts": [{"subject": None, "title": "[688012 中微半导体] 关于签署15亿元重大合同", "evidence_refs": ["ev:zw_1"]}], "selected_radar": []}}
        for qs_line in ("中微半导体 关于签署15亿元合同落地", "中微半导体：关于签署15亿元重大合同"):
            self.assertEqual(
                v4_iqes_facts._infer_quick_summary_event_refs(qs_line, snap_nosubj),
                ("ev:zw_1",),
                msg=qs_line,
            )


if __name__ == "__main__":
    unittest.main()
