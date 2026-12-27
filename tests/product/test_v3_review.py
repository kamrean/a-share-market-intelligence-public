"""Offline E2E & negative tests for V3 Stage 5a 3-LLM review pipeline, N>=15 gate, event verdicts, and F24 binding."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from market_intelligence import research
from market_intelligence.models import Invalid, instant
from market_intelligence.v2_contracts import load_v2_taxonomy, validate_v2_contracts
from market_intelligence.v3_calendar import build_builtin_v3_calendar
from market_intelligence.v3_contracts import validate_v3_contracts
from market_intelligence.v3_evaluation import V3EvaluationStore
from market_intelligence.v3_event_resolution import resolve_tier_a_events
from market_intelligence.v3_event_store import V3EventStore
from market_intelligence.v3_market_store import V3MarketStore
from market_intelligence.v3_outbound import default_v3_outbound_policy_dict
from market_intelligence.v3_review import adjudicate_v3_post_llm, run_v3_review_pipeline


def _all_sector_codes() -> tuple[str, ...]:
    return tuple(s.sector_code for s in load_v2_taxonomy().sectors)


def _make_deepseek_response(content_obj: dict[str, object], *, prompt_tok: int = 200, comp_tok: int = 80) -> tuple[int, dict[str, str], bytes]:
    env = {
        "usage": {
            "prompt_tokens": prompt_tok,
            "completion_tokens": comp_tok,
            "total_tokens": prompt_tok + comp_tok,
        },
        "choices": [
            {
                "finish_reason": "stop",
                "message": {"content": json.dumps(content_obj, ensure_ascii=False)},
            }
        ],
    }
    return 200, {"Content-Type": "application/json"}, json.dumps(env, ensure_ascii=False).encode("utf-8")


def _seed_full_v3_fixture(tmp: Path, *, include_pending_tier_b: bool = True):
    """Build 6 trading days with strong bullish sector + confirmed Tier A catalyst + constituents + optional Tier B."""
    cal = build_builtin_v3_calendar()
    days = sorted(d for d in cal.trading_days if "2026-12-01" <= d <= "2026-12-11")[-6:]
    eval_td = days[-1]
    as_of_utc = f"{eval_td}T09:00:00Z"
    m_path = tmp / "v3_market.sqlite3"
    e_path = tmp / "v3_events.sqlite3"
    b_path = tmp / "v3_budget.sqlite3"
    codes = list(_all_sector_codes())
    sc_bull = codes[0]  # SW_AGRICULTURE / first sector in taxonomy

    with V3MarketStore(m_path, clock=lambda: instant(f"{eval_td}T08:30:00Z")) as mstore:
        for i, td in enumerate(days):
            rec_ts = f"{td}T08:00:00Z"
            bench = [
                {
                    "symbol": sym,
                    "open": "3400",
                    "high": "3420",
                    "low": "3380",
                    "close": "3400",
                    "prev_close": "3400",
                    "pct_change": "0",
                    "turnover_cny": "300000000000",
                    "volume_shares": "10000000000",
                    "ohlc_status": "obtained",
                }
                for sym in ("000001.SH", "399001.SZ", "399006.SZ")
            ]
            sectors = []
            # Make sc_bull clearly bullish on F6/F7/F8/F9/F10 without stagnation:
            # Close progresses 100 -> 102 -> 104 -> 106 -> 108 -> 112 (+3.7% today, +12% 5d, turnover 2.5x)
            bull_closes = ["100", "102", "104", "106", "108", "112"]
            for sc in codes:
                if sc == sc_bull:
                    c = Decimal(bull_closes[i])
                    p = Decimal(bull_closes[i - 1]) if i > 0 else Decimal("100")
                    turn = "25000000000" if i == 5 else "10000000000"
                else:
                    c = Decimal("100")
                    p = Decimal("100")
                    turn = "10000000000"
                pct_s = str(((c / p) - Decimal("1")) * Decimal("100"))
                sectors.append(
                    {
                        "sector_code": sc,
                        "open": str(p),
                        "high": str(c),
                        "low": str(p),
                        "close": str(c),
                        "prev_close": str(p),
                        "pct_change": pct_s,
                        "turnover_cny": turn,
                        "volume_shares": "500000000",
                        "ohlc_status": "obtained",
                        "valuation_status": "missing",
                        "is_valid_for_coverage": True,
                    }
                )
            # Constituents for sc_bull (including leading-zero 000001.SZ + 600036.SH)
            c_rows = [
                {
                    "sector_code": sc_bull,
                    "ts_code": "000001.SZ",
                    "stock_name": "龙头甲",
                    "effective_from": "2021-01-01",
                    "close": str(Decimal("10") + Decimal(i) * Decimal("0.5")),
                    "prev_close": str(Decimal("10") + Decimal(max(0, i - 1)) * Decimal("0.5")),
                    "turnover_cny": "2000000000",
                    "float_mv_cny": "50000000000",
                    "is_st": False,
                    "is_suspended": False,
                },
                {
                    "sector_code": sc_bull,
                    "ts_code": "600036.SH",
                    "stock_name": "龙头乙",
                    "effective_from": "2021-01-01",
                    "close": str(Decimal("20") + Decimal(i) * Decimal("0.8")),
                    "prev_close": str(Decimal("20") + Decimal(max(0, i - 1)) * Decimal("0.8")),
                    "turnover_cny": "3000000000",
                    "float_mv_cny": "80000000000",
                    "is_st": False,
                    "is_suspended": False,
                },
            ]
            mstore.ingest_domain_batches_atomic(
                [
                    {
                        "run_id": f"core-{td}",
                        "record_kind": "formal",
                        "origin_kind": "live_capture",
                        "domain": "core_daily",
                        "provider_id": "tushare_pro",
                        "source_id": "tushare_core",
                        "source_license": "tushare_pro_personal",
                        "trade_date": td,
                        "received_at": rec_ts,
                        "market_summary": {"total_turnover_cny": "1100000000000", "turnover_status": "obtained"},
                        "benchmarks": bench,
                        "sectors": sectors,
                    },
                    {
                        "run_id": f"const-{td}",
                        "record_kind": "formal",
                        "origin_kind": "live_capture",
                        "domain": "constituents",
                        "provider_id": "tushare_pro",
                        "source_id": "tushare_const",
                        "source_license": "tushare_pro_personal",
                        "trade_date": td,
                        "received_at": rec_ts,
                        "constituents": c_rows,
                    },
                ]
            )

    # Events: one confirmed Tier A bullish catalyst for sc_bull (received on days[-2] so F13 resonance window has completed trading day)
    cat_day = days[-2]
    with V3EventStore(e_path, clock=lambda: instant(f"{cat_day}T08:10:00Z")) as estore:
        res_cat = estore.ingest_normalized_events(
            [
                {
                    "record_kind": "formal",
                    "source_tier": "tier_a_official",
                    "source_id": "cninfo_disclosure",
                    "source_license": "cninfo_public_disclosure",
                    "locator": "cninfo://item/tier-a-bull",
                    "evidence_id": "ev-tier-a-bull",
                    "run_id": "ing-cat-1",
                    "published_at": f"{cat_day}T07:00:00Z",
                    "received_at": f"{cat_day}T07:05:00Z",
                    "title": "行业协会发布年度重大利好政策实施方案",
                    "summary": "明确全年行业补贴及产能升级路线，需求景气度显著抬升。",
                    "subject": "行业协会",
                    "action": "policy_release",
                    "object_name": "板块升级方案",
                    "report_period": "2026Q4",
                    "impact_sectors": [sc_bull],
                    "impact_level": "high",
                    "direction": "positive",
                    "date_precision": "exact_day",
                    "event_date": cat_day,
                    "has_occurrence_cue": True,
                    "has_rumor_cue": False,
                }
            ],
            record_kind="formal",
        )
        eid_cat = res_cat["touched_event_ids"][0]
        resolve_tier_a_events(estore, trade_date=cat_day, as_of_utc=f"{cat_day}T08:05:00Z", record_kind="formal")

        eid_tier_b = None
        if include_pending_tier_b:
            res_tb = estore.ingest_normalized_events(
                [
                    {
                        "record_kind": "formal",
                        "source_tier": "tier_b_fast_news",
                        "source_id": "sina_7x24_finance",
                        "source_license": "sina_finance_public_feed",
                        "locator": "https://fast.example.test/tier-b-flash",
                        "evidence_id": "ev-tier-b-flash",
                        "run_id": "ing-tb-1",
                        "published_at": f"{eval_td}T06:00:00Z",
                        "received_at": f"{eval_td}T06:05:00Z",
                        "title": "午后产业链排产环比改善引发关注",
                        "summary": "市场讨论下游订单回暖节奏，待进一步官方数据核实。",
                        "subject": "产业链",
                        "action": "supply_update",
                        "object_name": "月度排产",
                        "report_period": "",
                        "impact_sectors": [sc_bull],
                        "impact_level": "medium",
                        "direction": "positive",
                        "date_precision": "exact_day",
                        "event_date": eval_td,
                    }
                ],
                record_kind="formal",
            )
            eid_tier_b = res_tb["touched_event_ids"][0]

    return m_path, e_path, b_path, cal, eval_td, as_of_utc, sc_bull, eid_cat, eid_tier_b


def _seed_eval_store_with_samples(eval_db: Path, *, sample_count: int, as_of_utc: str, future_extra: int = 0) -> None:
    """Populate formal_eval_runs/sector_rows/outcomes with `sample_count` mature T+5 L1 buy samples + optional future ones."""
    with V3EvaluationStore(eval_db) as evs:
        for i in range(sample_count + future_extra):
            rid = f"hist-run-{i:03d}"
            td = f"2026-{(i // 20) + 1:02d}-{(i % 20) + 1:02d}"
            run_as_of = f"{td}T08:00:00Z"
            settled_at = "2026-12-20T09:00:00Z" if i >= sample_count else f"{td}T10:00:00Z"
            evs.db.execute(
                """
                INSERT INTO formal_eval_runs (
                    run_id, trade_date, as_of_utc, record_kind, input_record_kind, replay_tag,
                    anchor_eligible_for_forward_stats, taxonomy_version, thresholds_sha256,
                    v3_contract_fingerprint, content_fingerprint, baseline_arm_id, candidate_arm_id,
                    top3_ranking_version, llm_posts_used, eval_artifact_sha256, status, created_at_utc, run_payload_json
                ) VALUES (?, ?, ?, 'formal', 'formal', 'point_in_time', 1, 'v2_sw_l1_2021', 'thr', 'fp', 'cfp', 'v3', NULL, 'r1', 3, 'sha', 'settled', ?, '{}')
                """,
                (rid, td, run_as_of, run_as_of),
            )
            evs.db.execute(
                """
                INSERT INTO formal_eval_sector_rows (
                    run_id, arm_id, sector_code, name_zh, status, formula_eligible, pv_strength,
                    max_allowed_level, risk_verdict, final_level, directional_side,
                    in_top3, top3_rank, buy_gate_stage, sell_gate_stage, gate_block_code,
                    event_confirmed_count, anchor_sector_close, anchor_bench_close, row_json
                ) VALUES (?, 'v3', 'SW_ELECTRONICS', '电子', 'selected', 1, 'strong_bull',
                          'L1', 'APPROVE', 'L1', 'buy', 1, 1, 'passed_selected', 'formula_not_met',
                          NULL, 1, '100', '3400', '{}')
                """,
                (rid,),
            )
            conf = "TP" if (i % 3 != 0) else "FP"
            evs.db.execute(
                """
                INSERT INTO formal_eval_outcomes (
                    run_id, arm_id, sector_code, horizon, target_trade_date, status, reason,
                    sector_return, benchmark_return, excess_return, truth_buy, truth_sell,
                    buy_confusion, sell_confusion, buy_fn_bucket, sell_fn_bucket,
                    eligible_for_forward_stats, settled_at_utc, observed_as_of_utc, outcome_json
                ) VALUES (?, 'v3', 'SW_ELECTRONICS', 5, ?, 'available', NULL,
                          '0.03', '0.01', '0.02', 1, 0, ?, 'TN', NULL, NULL, 1, ?, ?, '{}')
                """,
                (rid, td, conf, settled_at, settled_at),
            )
        evs.db.commit()


class V3ReviewPipelineTests(unittest.TestCase):
    def test_full_three_role_pipeline_31_rows_f24_watchlist_and_n15_hit_rates(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            m_path, e_path, b_path, cal, eval_td, as_of_utc, sc_bull, eid_cat, eid_tb = _seed_full_v3_fixture(
                root, include_pending_tier_b=True
            )
            assert eid_tb is not None
            eval_db = root / "v3_eval.sqlite3"
            # Seed 15 mature samples (<= as_of_utc) + 3 future samples (> as_of_utc, must be excluded!)
            _seed_eval_store_with_samples(eval_db, sample_count=15, as_of_utc=as_of_utc, future_extra=3)
            pol = default_v3_outbound_policy_dict(allow_external_model_input=True)

            seen_payloads: list[dict[str, object]] = []

            def _mock_transport(req: dict[str, object]):
                body = json.loads(req["body"].decode("utf-8"))
                user_obj = json.loads(body["messages"][1]["content"])
                seen_payloads.append(user_obj)
                if len(seen_payloads) == 1:
                    # Role 0 triage response
                    return _make_deepseek_response(
                        {
                            "triage_items": [
                                {
                                    "event_id": eid_tb,
                                    "proposed_impact_level": "medium",
                                    "proposed_direction": "positive",
                                    "proposed_sectors": [sc_bull],
                                    "rationale": "快讯提及产业链排产回暖，待官方确认。",
                                }
                            ]
                        }
                    )
                if len(seen_payloads) == 2:
                    # Role 1 response: proposes L1 for sc_bull (will be clamped to S3 cap if S3 is L2)
                    return _make_deepseek_response(
                        {
                            "today_events": [
                                {
                                    "event_id": eid_cat,
                                    "headline": "行业重大利好实施方案落地",
                                    "impact_summary": "官方明确补贴及升级路径，提振板块景气度。",
                                    "affected_sectors": [sc_bull],
                                }
                            ],
                            "sector_candidates": [
                                {
                                    "sector_code": sc_bull,
                                    "proposed_level": "L1",
                                    "thesis": "量价走强配合已确认政策催化。",
                                    "trigger_condition": "量能维持五日均额上方且延续强势。",
                                    "invalidation_condition": "跌破关键均线或政策预期反转。",
                                    "supporting_event_ids": [eid_cat],
                                    "risk_note": "短线涨幅较大需关注波动回撤。",
                                }
                            ],
                        }
                    )
                # Role 2 response: verify N=15 mature hit rate passed & future samples excluded
                return _make_deepseek_response(
                    {
                        "verdicts": [
                            {
                                "sector_code": sc_bull,
                                "decision": "APPROVE",
                                "counterargument": "需警惕连续上涨后的获利回吐风险。",
                                "risk_reason": "双证同向且未触发长上影派发陷阱。",
                            }
                        ],
                        "event_verdicts": [
                            {
                                "event_id": eid_cat,
                                "verdict": "KEEP",
                                "reason": "一手官方政策落地且方向清晰。",
                            }
                        ],
                    }
                )

            fixed_clock = lambda: datetime(2026, 12, 11, 9, 0, 0, tzinfo=timezone.utc)
            rep = run_v3_review_pipeline(
                market_store=m_path,
                event_store=e_path,
                policy=pol,
                budget_db_path=b_path,
                eval_store=eval_db,
                trade_date=eval_td,
                as_of_utc=as_of_utc,
                run_id="e2e-full-3role",
                record_kind="formal",
                min_avg_daily_turnover_cny="500000000",
                calendar=cal,
                transport=_mock_transport,
                clock=fixed_clock,
            )

            self.assertEqual(rep["execution_mode"], "v3_three_role_adjudicated")
            self.assertEqual(rep["llm_posts_used"], 3)
            self.assertTrue(rep["full_three_role_eligible"])
            self.assertEqual(len(seen_payloads), 3)

            # Verify Role 2 payload received N=15 mature hit rate (not 18 -> future 3 excluded)
            r2_in = seen_payloads[2]
            hr = r2_in["v3_mature_hit_rate"]
            self.assertEqual(hr["by_level"]["T+5:L1"]["status"], "sufficient")
            self.assertEqual(hr["by_level"]["T+5:L1"]["sample_count"], 15)
            self.assertEqual(hr["by_level"]["T+1:L1"]["status"], "insufficient_sample")
            self.assertNotIn("hit_rate", hr["by_level"]["T+1:L1"])

            # Verify all 31 sector rows explicitly emitted
            self.assertEqual(len(rep["sector_rows_31"]), 31)
            bull_row = next(r for r in rep["sector_rows_31"] if r["sector_code"] == sc_bull)
            self.assertTrue(bull_row["in_top3"])
            self.assertEqual(bull_row["top3_rank"], 1)
            self.assertIn(bull_row["final_level"], ("L1", "L2"))

            # Verify deterministic F24 watchlist attached for approved directional Top 3
            wl = rep["watchlist"]
            self.assertEqual(wl["mode"], "observe_only")
            self.assertEqual(wl["status"], "ok")
            self.assertEqual(len(wl["rendered_blocks"]), 1)
            codes_6 = [it["stock_code_6"] for it in wl["rendered_blocks"][0]["items"]]
            self.assertIn("000001", codes_6)  # Leading zero preserved

            # Verify Tier B event was NOT confirmed by Role 0
            with V3EventStore.open_readonly(e_path) as estore_ro:
                evs_after = {e["event_id"]: e for e in estore_ro.load_events_as_of(as_of_utc, record_kind="formal")}
                self.assertNotEqual(evs_after[eid_tb]["effective_status"], "confirmed")

    def test_empty_role0_skips_zero_post_and_flags_not_full_three_role_eligible(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            m_path, e_path, b_path, cal, eval_td, as_of_utc, sc_bull, eid_cat, _ = _seed_full_v3_fixture(
                root, include_pending_tier_b=False
            )
            pol = default_v3_outbound_policy_dict(allow_external_model_input=True)
            calls = {"n": 0}

            def _mock_transport(_req):
                calls["n"] += 1
                if calls["n"] == 1:
                    return _make_deepseek_response({"today_events": [], "sector_candidates": []})
                return _make_deepseek_response({"verdicts": [], "event_verdicts": []})

            fixed_clock = lambda: datetime(2026, 12, 11, 9, 0, 0, tzinfo=timezone.utc)
            rep = run_v3_review_pipeline(
                market_store=m_path,
                event_store=e_path,
                policy=pol,
                budget_db_path=b_path,
                trade_date=eval_td,
                as_of_utc=as_of_utc,
                run_id="e2e-empty-r0",
                record_kind="formal",
                min_avg_daily_turnover_cny=None,
                calendar=cal,
                transport=_mock_transport,
                clock=fixed_clock,
            )
            self.assertEqual(rep["execution_mode"], "v3_three_role_adjudicated")
            self.assertEqual(calls["n"], 2)
            self.assertEqual(rep["llm_posts_used"], 2)
            self.assertTrue(rep["budget_summary"]["role0_skipped_zero_post"])
            self.assertFalse(rep["full_three_role_eligible"])
            self.assertEqual(len(rep["sector_rows_31"]), 31)
            self.assertEqual(rep["watchlist"]["rendered_blocks"], [])

    def test_role2_event_verdict_downgrade_and_drop_clamp_sector_to_l3_observe(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            m_path, e_path, b_path, cal, eval_td, as_of_utc, sc_bull, eid_cat, _ = _seed_full_v3_fixture(
                root, include_pending_tier_b=False
            )
            pol = default_v3_outbound_policy_dict(allow_external_model_input=True)

            for verdict_mode in ("DOWNGRADE", "DROP"):
                calls = {"n": 0}

                def _mock_transport(_req, vm=verdict_mode):
                    calls["n"] += 1
                    if calls["n"] == 1:
                        return _make_deepseek_response(
                            {
                                "today_events": [
                                    {
                                        "event_id": eid_cat,
                                        "headline": "行业重大利好实施方案落地",
                                        "impact_summary": "官方政策出台。",
                                        "affected_sectors": [sc_bull],
                                    }
                                ],
                                "sector_candidates": [
                                    {
                                        "sector_code": sc_bull,
                                        "proposed_level": "L2",
                                        "thesis": "量价与政策共振。",
                                        "trigger_condition": "量能保持高位。",
                                        "invalidation_condition": "跌破短期支撑。",
                                        "supporting_event_ids": [eid_cat],
                                        "risk_note": "关注波动风险。",
                                    }
                                ],
                            }
                        )
                    return _make_deepseek_response(
                        {
                            "verdicts": [
                                {
                                    "sector_code": sc_bull,
                                    "decision": "APPROVE",
                                    "counterargument": "若催化强度不及预期易回落。",
                                    "risk_reason": "仅观察催化落地后持续性。",
                                }
                            ],
                            "event_verdicts": [
                                {
                                    "event_id": eid_cat,
                                    "verdict": vm,
                                    "reason": "实质增量不及预期，移除方向性催化资格。",
                                }
                            ],
                        }
                    )

                rep = run_v3_review_pipeline(
                    market_store=m_path,
                    event_store=e_path,
                    policy=pol,
                    budget_db_path=root / f"budget_{verdict_mode}.sqlite3",
                    trade_date=eval_td,
                    as_of_utc=as_of_utc,
                    run_id=f"e2e-ev-{verdict_mode}",
                    record_kind="formal",
                    min_avg_daily_turnover_cny="500000000",
                    calendar=cal,
                    transport=_mock_transport,
                    clock=lambda: datetime(2026, 12, 11, 9, 0, 0, tzinfo=timezone.utc),
                )
                # Removing the only qualified bullish catalyst MUST force sector to L3 observe & empty watchlist!
                self.assertEqual(rep["approved_cards"], [])
                bull_row = next(r for r in rep["sector_rows_31"] if r["sector_code"] == sc_bull)
                self.assertEqual(bull_row["final_level"], "L3")
                self.assertEqual(bull_row["directional_side"], "observe")
                self.assertFalse(bull_row["in_top3"])
                self.assertEqual(bull_row["gate_stage"], "risk_downgraded_or_rejected")
                self.assertEqual(rep["watchlist"]["rendered_blocks"], [])
                if verdict_mode == "DOWNGRADE":
                    self.assertEqual(len(rep["downgraded_background_events"]), 1)
                    self.assertEqual(rep["approved_today_events"], [])
                else:
                    self.assertEqual(len(rep["dropped_today_events"]), 1)
                    self.assertEqual(rep["downgraded_background_events"], [])
                    self.assertEqual(rep["approved_today_events"], [])

    def test_role2_failure_degrades_all31_to_local_observe_only_and_n14_withholds_percent(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            m_path, e_path, b_path, cal, eval_td, as_of_utc, sc_bull, eid_cat, _ = _seed_full_v3_fixture(
                root, include_pending_tier_b=False
            )
            eval_db = root / "v3_eval_14.sqlite3"
            _seed_eval_store_with_samples(eval_db, sample_count=14, as_of_utc=as_of_utc)
            pol = default_v3_outbound_policy_dict(allow_external_model_input=True)

            r2_seen: list[dict[str, object]] = []
            calls = {"n": 0}

            def _mock_fail_r2(req):
                calls["n"] += 1
                body = json.loads(req["body"].decode("utf-8"))
                user_obj = json.loads(body["messages"][1]["content"])
                if calls["n"] == 1:
                    return _make_deepseek_response(
                        {
                            "today_events": [],
                            "sector_candidates": [
                                {
                                    "sector_code": sc_bull,
                                    "proposed_level": "L2",
                                    "thesis": "量价走强。",
                                    "trigger_condition": "量能保持。",
                                    "invalidation_condition": "跌破支撑。",
                                    "supporting_event_ids": [eid_cat],
                                    "risk_note": "关注波动。",
                                }
                            ],
                        }
                    )
                r2_seen.append(user_obj)
                # Return HTTP 500 unbilled failure on both attempts -> Role 2 fails
                return 500, {}, b"internal_error"

            rep = run_v3_review_pipeline(
                market_store=m_path,
                event_store=e_path,
                policy=pol,
                budget_db_path=b_path,
                eval_store=eval_db,
                trade_date=eval_td,
                as_of_utc=as_of_utc,
                run_id="e2e-r2-fail",
                record_kind="formal",
                min_avg_daily_turnover_cny="500000000",
                calendar=cal,
                transport=_mock_fail_r2,
                clock=lambda: datetime(2026, 12, 11, 9, 0, 0, tzinfo=timezone.utc),
            )
            # N=14 -> Role 2 must NOT have received any hit_rate percentage
            self.assertTrue(r2_seen)
            hr = r2_seen[0]["v3_mature_hit_rate"]
            self.assertEqual(hr["by_level"]["T+5:L1"]["status"], "insufficient_sample")
            self.assertEqual(hr["by_level"]["T+5:L1"]["label"], "insufficient_sample(14)")
            self.assertNotIn("hit_rate", hr["by_level"]["T+5:L1"])

            # Role 2 failure -> local_observe_only, all 31 L3, empty watchlist
            self.assertEqual(rep["execution_mode"], "local_observe_only")
            self.assertEqual(rep["approved_cards"], [])
            self.assertEqual(len(rep["sector_rows_31"]), 31)
            self.assertTrue(all(r["final_level"] == "L3" and not r["in_top3"] for r in rep["sector_rows_31"]))
            self.assertEqual(rep["watchlist"]["rendered_blocks"], [])

    def test_shadow_default_zero_post_and_ci_network_fail_closed_and_v1_v2_intact(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            m_path, e_path, b_path, cal, eval_td, as_of_utc, sc_bull, _, _ = _seed_full_v3_fixture(
                root, include_pending_tier_b=True
            )
            pol = default_v3_outbound_policy_dict(allow_external_model_input=True)

            def _bomb_transport(_req):
                raise AssertionError("shadow default MUST NOT invoke transport")

            rep = run_v3_review_pipeline(
                market_store=m_path,
                event_store=e_path,
                policy=pol,
                budget_db_path=None,
                trade_date=eval_td,
                as_of_utc=as_of_utc,
                run_id="shadow-zero-post",
                record_kind="shadow",
                shadow_with_llm=False,
                min_avg_daily_turnover_cny=None,
                calendar=cal,
                transport=_bomb_transport,
            )
            self.assertEqual(rep["execution_mode"], "shadow_zero_llm_deterministic")
            self.assertEqual(rep["llm_posts_used"], 0)
            self.assertFalse(b_path.exists())
            self.assertEqual(len(rep["sector_rows_31"]), 31)
            # min_avg_daily_turnover_cny=None -> watchlist safely omitted without raising
            self.assertEqual(rep["watchlist"]["rendered_blocks"], [])

            # CI fail-closed when allow_network=True & transport=None
            with patch.dict(os.environ, {"CI": "true", "GITHUB_ACTIONS": "true"}, clear=False):
                with self.assertRaises(Invalid):
                    run_v3_review_pipeline(
                        market_store=m_path,
                        event_store=e_path,
                        policy=pol,
                        budget_db_path=b_path,
                        trade_date=eval_td,
                        as_of_utc=as_of_utc,
                        run_id="ci-blocked",
                        record_kind="formal",
                        calendar=cal,
                        transport=None,
                        allow_network=True,
                    )

            # V1/V2/V3 frozen red lines remain untouched
            with self.assertRaises(Invalid):
                research.safe_text("建议买入", "claim")
            validate_v2_contracts()
            validate_v3_contracts()

    def test_p1_2_unreviewed_second_catalyst_cannot_save_card_after_cited_catalyst_dropped(self):
        tax = load_v2_taxonomy()
        sc_bull = tax.sectors[0].sector_code
        s3_adjs = []
        for sec in tax.sectors:
            if sec.sector_code == sc_bull:
                s3_adjs.append(
                    {
                        "sector_code": sec.sector_code,
                        "name_zh": sec.name_zh,
                        "max_allowed_level": "L2",
                        "directional_side": "buy",
                        "price_volume_dimension": {"f10_composite_score": "1.5"},
                        "event_dimension": {
                            "qualified_bull_events": [
                                {"event_id": "ev3-000000000000000a"},
                                {"event_id": "ev3-000000000000000b"},
                            ],
                            "qualified_bear_events": [],
                            "excluded_events": [],
                        },
                        "lock_reasons": [],
                        "tier_downgrade_reasons": [],
                        "risk_flags": [],
                    }
                )
            else:
                s3_adjs.append(
                    {
                        "sector_code": sec.sector_code,
                        "name_zh": sec.name_zh,
                        "max_allowed_level": "L3",
                        "directional_side": "observe",
                        "price_volume_dimension": {"f10_composite_score": "0"},
                        "event_dimension": {
                            "qualified_bull_events": [],
                            "qualified_bear_events": [],
                            "excluded_events": [],
                        },
                        "lock_reasons": ["formula_not_met"],
                        "tier_downgrade_reasons": [],
                        "risk_flags": [],
                    }
                )
        s3_report = {"sector_adjudications": s3_adjs}
        ev_map = {
            "ev3-000000000000000a": {
                "event_id": "ev3-000000000000000a",
                "effective_status": "confirmed",
                "effective_direction": "positive",
                "impact_sectors": [sc_bull],
                "was_partially_stripped": False,
            },
            "ev3-000000000000000b": {
                "event_id": "ev3-000000000000000b",
                "effective_status": "confirmed",
                "effective_direction": "positive",
                "impact_sectors": [sc_bull],
                "was_partially_stripped": False,
            },
        }
        # Role 1 cites ONLY catalyst A; Role 2 DROPs A (unreviewed B must NOT keep card directional!)
        r1 = {
            "today_events": [],
            "sector_candidates": [
                {
                    "sector_code": sc_bull,
                    "proposed_level": "L2",
                    "thesis": "量价配合催化。",
                    "trigger_condition": "量能保持高位。",
                    "invalidation_condition": "跌破关键支撑。",
                    "supporting_event_ids": ["ev3-000000000000000a"],
                    "risk_note": "关注波动风险。",
                }
            ],
        }
        r2 = {
            "verdicts_by_sector": {
                sc_bull: {
                    "sector_code": sc_bull,
                    "decision": "APPROVE",
                    "counterargument": "需警惕回调风险。",
                    "risk_reason": "板块量价维持强势。",
                }
            },
            "event_verdicts_by_id": {
                "ev3-000000000000000a": {
                    "event_id": "ev3-000000000000000a",
                    "verdict": "DROP",
                    "reason": "该催化已兑现完毕，移出支撑。",
                }
            },
        }
        out = adjudicate_v3_post_llm(
            stage3_report=s3_report,
            role1_data=r1,
            role2_data=r2,
            event_id_map=ev_map,
        )
        self.assertEqual(out["approved_cards"], [])
        row = next(r for r in out["sector_rows_31"] if r["sector_code"] == sc_bull)
        self.assertEqual(row["final_level"], "L3")
        self.assertFalse(row["in_top3"])
        self.assertEqual(row["gate_stage"], "risk_downgraded_or_rejected")

    def test_v31_role1_key_diff_diagnostics_upcoming_zh_zero_extra_post_and_outbound_key_alignment(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            m_path, e_path, b_path, cal, eval_td, as_of_utc, sc_bull, eid_cat, _ = _seed_full_v3_fixture(
                root, include_pending_tier_b=False
            )
            future_td = sorted(d for d in cal.trading_days if d > eval_td)[1]
            # Seed two English upcoming events:
            # 1) Non-deterministic custom English headline needing Layer-2 Role 1 translation
            # 2) Second custom English headline where Role 1 returns invalid year-dropped translation (must degrade gracefully!)
            with V3EventStore(e_path, clock=lambda: instant(f"{eval_td}T08:20:00Z")) as estore:
                res_en = estore.ingest_normalized_events(
                    [
                        {
                            "record_kind": "formal",
                            "source_tier": "tier_a_official",
                            "source_id": "hkex_news",
                            "source_license": "hkex_public_official",
                            "locator": "https://hkex.example.test/consult-2027",
                            "evidence_id": "ev-en-up-1",
                            "run_id": "ing-en-up-1",
                            "published_at": f"{eval_td}T06:00:00Z",
                            "received_at": f"{eval_td}T06:05:00Z",
                            "title": "Exchange publishes consultation roadmap on cross-border clearing reforms for 2027",
                            "summary": "Consultation schedule for cross-border settlement enhancements.",
                            "subject": "交易所",
                            "action": "consultation",
                            "object_name": "跨境结算改革",
                            "report_period": "2027",
                            "impact_sectors": [sc_bull],
                            "impact_level": "high",
                            "direction": "unknown",
                            "date_precision": "exact_day",
                            "event_date": future_td,
                        },
                        {
                            "record_kind": "formal",
                            "source_tier": "tier_a_official",
                            "source_id": "hkex_news",
                            "source_license": "hkex_public_official",
                            "locator": "https://hkex.example.test/margin-2027",
                            "evidence_id": "ev-en-up-2",
                            "run_id": "ing-en-up-2",
                            "published_at": f"{eval_td}T06:01:00Z",
                            "received_at": f"{eval_td}T06:06:00Z",
                            "title": "Clearing house schedules derivatives collateral haircut adjustment of 5% for 2027",
                            "summary": "Scheduled collateral rule update.",
                            "subject": "结算所",
                            "action": "rule_update",
                            "object_name": "抵押品折算率",
                            "report_period": "2027",
                            "impact_sectors": [sc_bull],
                            "impact_level": "high",
                            "direction": "unknown",
                            "date_precision": "exact_day",
                            "event_date": future_td,
                        },
                    ],
                    record_kind="formal",
                )
                eid_en_ok, eid_en_bad = res_en["touched_event_ids"][0], res_en["touched_event_ids"][1]

            pol = default_v3_outbound_policy_dict(allow_external_model_input=True)
            cache_file = root / "brief_zh_cache.json"

            # Part A: Role 1 returns mismatched today_events keys -> audit records sanitized key diff
            def _bad_keys_transport(_req):
                return _make_deepseek_response(
                    {
                        "today_events": [
                            {
                                "event_id": eid_cat,
                                "title": "误抄输入字段名",
                                "impact_summary": "测试诊断。",
                                "affected_sectors": [sc_bull],
                            }
                        ],
                        "sector_candidates": [],
                    }
                )

            rep_bad = run_v3_review_pipeline(
                market_store=m_path,
                event_store=e_path,
                policy=pol,
                budget_db_path=root / "b_bad.sqlite3",
                translation_cache_path=cache_file,
                trade_date=eval_td,
                as_of_utc=as_of_utc,
                run_id="r-bad-keys",
                record_kind="formal",
                calendar=cal,
                transport=_bad_keys_transport,
                clock=lambda: datetime(2026, 12, 11, 9, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_bad["execution_mode"], "local_observe_only")
            self.assertIn("missing=headline|extra=title", rep_bad["audit"]["degraded_reason"])

            # Part B: Role 1 translates upcoming titles in the SAME POST (0 extra POSTs) & outbound F21/F22 keys are non-None
            r1_seen: list[dict[str, object]] = []
            calls = {"n": 0}

            def _ok_tx_transport(req):
                calls["n"] += 1
                body = json.loads(req["body"].decode("utf-8"))
                user_obj = json.loads(body["messages"][1]["content"])
                if calls["n"] == 1:
                    r1_seen.append(user_obj)
                    return _make_deepseek_response(
                        {
                            "today_events": [],
                            "sector_candidates": [],
                            "upcoming_titles_zh": {
                                eid_en_ok: "跨境结算改革2027年咨询路线图安排",
                                # Deliberately drop year 2027 and add premature realized wording -> rejected without failing Role 1!
                                eid_en_bad: "衍生品抵押品折算率调整已正式落地",
                            },
                        }
                    )
                return _make_deepseek_response({"verdicts": [], "event_verdicts": []})

            rep_ok = run_v3_review_pipeline(
                market_store=m_path,
                event_store=e_path,
                policy=pol,
                budget_db_path=b_path,
                translation_cache_path=cache_file,
                trade_date=eval_td,
                as_of_utc=as_of_utc,
                run_id="r-tx-ok",
                record_kind="formal",
                calendar=cal,
                transport=_ok_tx_transport,
                clock=lambda: datetime(2026, 12, 11, 9, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_ok["execution_mode"], "v3_three_role_adjudicated")
            self.assertEqual(rep_ok["llm_posts_used"], 2)  # 0 extra POSTs for translation!
            self.assertEqual(rep_ok["upcoming_titles_zh"].get(eid_en_ok), "跨境结算改革2027年咨询路线图安排")
            self.assertNotIn(eid_en_bad, rep_ok["upcoming_titles_zh"])
            self.assertEqual(len(rep_ok["audit"]["upcoming_translation_rejected"]), 1)
            self.assertEqual(rep_ok["audit"]["upcoming_translation_rejected"][0]["event_id"], eid_en_bad)
            self.assertTrue(cache_file.is_file())

            # Verify outbound F21 & F22 key alignment (no longer None!) & P0: upcoming_translation_items has NO unstripped event_date
            bf = r1_seen[0]["v3_breadth_flow"]
            self.assertEqual(bf["f21_market_breadth"]["advancing_sectors"], 1)
            self.assertEqual(bf["f21_market_breadth"]["declining_sectors"], 0)
            self.assertEqual(bf["f21_market_breadth"]["flat_sectors"], 30)
            self.assertIsNotNone(bf["f21_market_breadth"]["top5_turnover_share"])
            self.assertIsNotNone(bf["f22_constituent_dispersion"][sc_bull]["advancing_ratio"])
            self.assertIsNotNone(bf["f22_constituent_dispersion"][sc_bull]["return_dispersion"])
            for tx_item in r1_seen[0]["upcoming_translation_items"]:
                self.assertEqual(set(tx_item.keys()), {"event_id", "title"})

            # P2-1: Unknown extra key names are counted (extra_unknown=1), NOT echoed verbatim
            def _unknown_key_transport(_req):
                return _make_deepseek_response(
                    {
                        "today_events": [
                            {
                                "event_id": eid_cat,
                                "headline": "正常标题",
                                "impact_summary": "正常摘要",
                                "affected_sectors": [sc_bull],
                                "secret_custom_key_xyz": "x",
                            }
                        ],
                        "sector_candidates": [],
                    }
                )

            rep_unk = run_v3_review_pipeline(
                market_store=m_path,
                event_store=e_path,
                policy=pol,
                budget_db_path=root / "b_unk.sqlite3",
                trade_date=eval_td,
                as_of_utc=as_of_utc,
                run_id="r-unk-keys",
                record_kind="formal",
                calendar=cal,
                transport=_unknown_key_transport,
                clock=lambda: datetime(2026, 12, 11, 9, 0, 0, tzinfo=timezone.utc),
            )
            self.assertIn("extra_unknown=1", rep_unk["audit"]["degraded_reason"])
            self.assertNotIn("secret_custom_key_xyz", rep_unk["audit"]["degraded_reason"])

            # Live DeepSeek regression: omitting supporting_event_ids on an observe/no-catalyst candidate normalizes to []
            # and remains strictly fail-closed (L2 without catalyst is clamped to L3 observe by post-LLM adjudicator!)
            calls_omit = {"n": 0}

            def _omit_supp_transport(_req):
                calls_omit["n"] += 1
                if calls_omit["n"] == 1:
                    return _make_deepseek_response(
                        {
                            "today_events": [
                                {
                                    "event_id": eid_cat,
                                    "headline": "全市场宏观政策落地",
                                    "impact_summary": "对整体流动性预期构成阶段性影响。",
                                    "affected_sectors": [],
                                }
                            ],
                            "sector_candidates": [
                                {
                                    "sector_code": sc_bull,
                                    "proposed_level": "L2",
                                    "thesis": "短线量价转强但缺乏支撑事件。",
                                    "trigger_condition": "等待明确催化落地。",
                                    "invalidation_condition": "量能回落跌破支撑。",
                                    "risk_note": "无事件确认须保持观望。",
                                }
                            ],
                        }
                    )
                return _make_deepseek_response(
                    {
                        "verdicts": [
                            {
                                "sector_code": sc_bull,
                                "decision": "APPROVE",
                                "counterargument": "缺乏已确认催化支撑。",
                                "risk_reason": "仅维持观察。",
                            }
                        ],
                        "event_verdicts": [
                            {
                                "event_id": eid_cat,
                                "verdict": "KEEP",
                                "reason": "重要全市场宏观事件保留展示。",
                            }
                        ],
                    }
                )

            rep_omit = run_v3_review_pipeline(
                market_store=m_path,
                event_store=e_path,
                policy=pol,
                budget_db_path=root / "b_omit.sqlite3",
                trade_date=eval_td,
                as_of_utc=as_of_utc,
                run_id="r-omit-supp",
                record_kind="formal",
                calendar=cal,
                transport=_omit_supp_transport,
                clock=lambda: datetime(2026, 12, 11, 9, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_omit["execution_mode"], "v3_three_role_adjudicated")
            self.assertEqual(rep_omit["approved_cards"], [])
            self.assertEqual(len(rep_omit["approved_today_events"]), 1)
            self.assertEqual(rep_omit["approved_today_events"][0]["affected_sectors"], [])
            bull_omit_row = next(r for r in rep_omit["sector_rows_31"] if r["sector_code"] == sc_bull)
            self.assertEqual(bull_omit_row["final_level"], "L3")

    def test_v31_non_formal_pending_tier_b_role0_reuses_three_role_reservation(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            m_path, e_path, _, cal, eval_td, as_of_utc, sc_bull, eid_cat, _ = _seed_full_v3_fixture(
                root, include_pending_tier_b=False
            )
            # Seed a pending Tier B event under record_kind='drill'
            with V3EventStore(e_path, clock=lambda: instant(f"{eval_td}T08:10:00Z")) as estore:
                res_tb = estore.ingest_normalized_events(
                    [
                        {
                            "record_kind": "drill",
                            "source_tier": "tier_b_fast_news",
                            "source_id": "sina_7x24_finance",
                            "source_license": "sina_finance_public_feed",
                            "locator": "https://fast.example.test/drill-tier-b",
                            "evidence_id": "ev-drill-tb-1",
                            "run_id": "ing-drill-tb",
                            "published_at": f"{eval_td}T06:00:00Z",
                            "received_at": f"{eval_td}T06:05:00Z",
                            "title": "演练快讯提及订单景气改善",
                            "summary": "待官方确认的演练快讯。",
                            "subject": "行业产业链",
                            "action": "order_update",
                            "object_name": "订单景气",
                            "report_period": "",
                            "impact_sectors": [sc_bull],
                            "impact_level": "medium",
                            "direction": "positive",
                            "date_precision": "exact_day",
                            "event_date": eval_td,
                        }
                    ],
                    record_kind="drill",
                )
                eid_drill_tb = res_tb["touched_event_ids"][0]
            pol = default_v3_outbound_policy_dict(allow_external_model_input=True)
            calls = {"n": 0}

            def _mock_drill_3role(_req):
                calls["n"] += 1
                if calls["n"] == 1:
                    return _make_deepseek_response(
                        {
                            "triage_items": [
                                {
                                    "event_id": eid_drill_tb,
                                    "proposed_impact_level": "medium",
                                    "proposed_direction": "positive",
                                    "proposed_sectors": [sc_bull],
                                    "rationale": "演练待核实快讯。",
                                }
                            ]
                        }
                    )
                if calls["n"] == 2:
                    return _make_deepseek_response({"today_events": [], "sector_candidates": []})
                return _make_deepseek_response({"verdicts": [], "event_verdicts": []})

            rep = run_v3_review_pipeline(
                market_store=m_path,
                event_store=e_path,
                policy=pol,
                budget_db_path=root / "b_drill.sqlite3",
                trade_date=eval_td,
                as_of_utc=as_of_utc,
                run_id="e2e-drill-tierb",
                record_kind="drill",
                input_record_kind="formal",
                calendar=cal,
                transport=_mock_drill_3role,
                clock=lambda: datetime(2026, 12, 11, 9, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep["execution_mode"], "v3_three_role_adjudicated")
            self.assertEqual(rep["llm_posts_used"], 3)


if __name__ == "__main__":
    unittest.main()
