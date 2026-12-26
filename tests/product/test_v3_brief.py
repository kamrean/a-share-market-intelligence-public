"""Offline tests for V3 Stage 5b 7-block renderer, zh/en zero-source guard, Block 5 watchlist slot & ACK."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import tempfile
import unittest

from market_intelligence import research
from market_intelligence.models import Invalid, instant
from market_intelligence.v2_contracts import load_v2_taxonomy, validate_v2_contracts
from market_intelligence.v3_brief import (
    publish_v3_brief,
    render_v3_brief,
    translate_official_title_deterministic,
    update_zh_translation_cache,
    validate_translated_upcoming_title,
    verify_committed_v3_brief,
    zh_translation_cache_key,
)
from market_intelligence.v3_brief_guard import (
    V3BriefGuardFailed,
    V3_WATCHLIST_LINE_PREFIX,
    scan_v3_brief_text,
    validate_v3_brief_markdown,
)
from market_intelligence.v3_calendar import build_builtin_v3_calendar
from market_intelligence.v3_contracts import validate_v3_contracts
from market_intelligence.v3_event_resolution import resolve_tier_a_events
from market_intelligence.v3_event_store import V3EventStore
from market_intelligence.v3_market_store import V3MarketStore
from market_intelligence.v3_outbound import default_v3_outbound_policy_dict
from market_intelligence.v3_review import run_v3_review_pipeline


def _all_sector_codes() -> tuple[str, ...]:
    return tuple(s.sector_code for s in load_v2_taxonomy().sectors)


def _make_deepseek_response(content_obj: dict[str, object]) -> tuple[int, dict[str, str], bytes]:
    env = {
        "usage": {"prompt_tokens": 200, "completion_tokens": 80, "total_tokens": 280},
        "choices": [
            {"finish_reason": "stop", "message": {"content": json.dumps(content_obj, ensure_ascii=False)}}
        ],
    }
    return 200, {"Content-Type": "application/json"}, json.dumps(env, ensure_ascii=False).encode("utf-8")


def _seed_v3_brief_fixture(tmp: Path, *, include_upcoming: bool = True):
    cal = build_builtin_v3_calendar()
    days = sorted(d for d in cal.trading_days if "2026-12-01" <= d <= "2026-12-11")[-6:]
    eval_td = days[-1]
    cat_day = days[-2]
    future_td = sorted(d for d in cal.trading_days if d > eval_td)[1]
    as_of_utc = f"{eval_td}T09:00:00Z"
    m_path = tmp / "v3_market.sqlite3"
    e_path = tmp / "v3_events.sqlite3"
    b_path = tmp / "v3_budget.sqlite3"
    codes = list(_all_sector_codes())
    sc_bull = codes[0]
    sc_other = codes[1]

    with V3MarketStore(m_path, clock=lambda: instant(f"{eval_td}T08:30:00Z")) as mstore:
        bull_closes = ["100", "102", "104", "106", "108", "112"]
        for i, td in enumerate(days):
            rec_ts = f"{td}T08:00:00Z"
            bench = [
                {
                    "symbol": sym,
                    "open": "3400",
                    "high": "3420",
                    "low": "3380",
                    "close": "3410",
                    "prev_close": "3400",
                    "pct_change": "0.29",
                    "turnover_cny": "300000000000",
                    "volume_shares": "10000000000",
                    "ohlc_status": "obtained",
                }
                for sym in ("000001.SH", "399001.SZ", "399006.SZ")
            ]
            sectors = []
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
                        "market_summary": {"total_turnover_cny": "1150000000000", "turnover_status": "obtained"},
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

    with V3EventStore(e_path, clock=lambda: instant(f"{eval_td}T08:10:00Z")) as estore:
        res_cat = estore.ingest_normalized_events(
            [
                {
                    "record_kind": "formal",
                    "source_tier": "tier_a_official",
                    "source_id": "cninfo_disclosure",
                    "source_license": "cninfo_public_disclosure",
                    "locator": "cninfo://item/bull-1",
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

        eid_up_high = None
        eid_up_low = None
        if include_upcoming:
            res_up = estore.ingest_normalized_events(
                [
                    {
                        "record_kind": "formal",
                        "source_tier": "tier_a_official",
                        "source_id": "fed_press",
                        "source_license": "fed_public_official",
                        "locator": "https://fed.example.test/fomc-schedule",
                        "evidence_id": "ev-up-high",
                        "run_id": "ing-up-1",
                        "published_at": f"{eval_td}T05:00:00Z",
                        "received_at": f"{eval_td}T05:05:00Z",
                        "title": "美联储将公布最新利率决议",
                        "summary": "市场关注议息会议对全球流动性指引。",
                        "subject": "美联储",
                        "action": "rate_decision",
                        "object_name": "基准利率",
                        "report_period": "2026-12",
                        "impact_sectors": [sc_other],
                        "impact_level": "high",
                        "direction": "unknown",
                        "date_precision": "exact_day",
                        "event_date": future_td,
                    },
                    {
                        "record_kind": "formal",
                        "source_tier": "tier_b_fast_news",
                        "source_id": "sina_7x24_finance",
                        "source_license": "sina_finance_public_feed",
                        "locator": "https://fast.example.test/low-impact",
                        "evidence_id": "ev-up-low",
                        "run_id": "ing-up-2",
                        "published_at": f"{eval_td}T05:10:00Z",
                        "received_at": f"{eval_td}T05:15:00Z",
                        "title": "常规行业交流会日程预告",
                        "summary": "低影响常规交流日程。",
                        "subject": "行业论坛",
                        "action": "conference",
                        "object_name": "常规交流",
                        "report_period": "2026-12",
                        "impact_sectors": [sc_other],
                        "impact_level": "low",
                        "direction": "neutral",
                        "date_precision": "exact_day",
                        "event_date": future_td,
                    },
                ],
                record_kind="formal",
            )
            eid_up_high, eid_up_low = res_up["touched_event_ids"][0], res_up["touched_event_ids"][1]

    return m_path, e_path, b_path, cal, eval_td, as_of_utc, sc_bull, eid_cat, eid_up_high, eid_up_low


def _run_review_for_brief(
    *,
    m_path: Path,
    e_path: Path,
    b_path: Path,
    cal,
    eval_td: str,
    as_of_utc: str,
    sc_bull: str,
    eid_cat: str,
    include_today_event: bool = True,
    record_kind: str = "formal",
    run_id: str = "pub-run-1",
    r1_thesis: str = "量价走强配合已确认政策催化。",
    r1_headline: str = "行业重大利好实施方案落地",
    shadow_zero: bool = False,
):
    pol = default_v3_outbound_policy_dict(allow_external_model_input=True)
    if shadow_zero:
        return run_v3_review_pipeline(
            market_store=m_path,
            event_store=e_path,
            policy=pol,
            budget_db_path=None,
            trade_date=eval_td,
            as_of_utc=as_of_utc,
            run_id=run_id,
            record_kind="shadow",
            shadow_with_llm=False,
            min_avg_daily_turnover_cny="500000000",
            calendar=cal,
            transport=lambda _r: (_ for _ in ()).throw(AssertionError("zero-post shadow")),
        )

    calls = {"n": 0}

    def _mock_transport(req):
        calls["n"] += 1
        body = json.loads(req["body"].decode("utf-8"))
        sys_p = body["messages"][0]["content"]
        if "Role 0" in sys_p:
            user_obj = json.loads(body["messages"][1]["content"])
            items = [
                {
                    "event_id": ev["event_id"],
                    "proposed_impact_level": "low",
                    "proposed_direction": "neutral",
                    "proposed_sectors": [sc_bull],
                    "rationale": "常规快讯预告，待核实。",
                }
                for ev in user_obj["events"]
            ]
            return _make_deepseek_response({"triage_items": items})
        if "Role 1" in sys_p:
            today_evs = (
                [
                    {
                        "event_id": eid_cat,
                        "headline": r1_headline,
                        "impact_summary": "官方政策明确升级路径，提振板块景气度。",
                        "affected_sectors": [sc_bull],
                    }
                ]
                if include_today_event
                else []
            )
            return _make_deepseek_response(
                {
                    "today_events": today_evs,
                    "sector_candidates": [
                        {
                            "sector_code": sc_bull,
                            "proposed_level": "L1",
                            "thesis": r1_thesis,
                            "trigger_condition": "量能维持五日均额上方且延续强势。",
                            "invalidation_condition": "跌破关键支撑或政策预期反转。",
                            "supporting_event_ids": [eid_cat],
                            "risk_note": "短线涨幅较大需关注波动回撤。",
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

    return run_v3_review_pipeline(
        market_store=m_path,
        event_store=e_path,
        policy=pol,
        budget_db_path=b_path,
        trade_date=eval_td,
        as_of_utc=as_of_utc,
        run_id=run_id,
        record_kind=record_kind,
        min_avg_daily_turnover_cny="500000000",
        calendar=cal,
        transport=_mock_transport,
        clock=lambda: datetime(2026, 12, 11, 9, 0, 0, tzinfo=timezone.utc),
    )


class V3BriefAndGuardTests(unittest.TestCase):
    def test_english_attribution_guard_and_normal_subject_allowed(self):
        # Normal subject narration allowed (no attribution context)
        self.assertEqual(
            scan_v3_brief_text("美联储宣布维持基准利率不变，市场关注后续表态。", block_name="block_3_today_events"),
            [],
        )
        # English attributions MUST be blocked
        for bad in (
            "According to Reuters, liquidity remains ample.",
            "Source: Bloomberg terminal update",
            "Per Federal Reserve press release, rates stay unchanged.",
            "Reported by WSJ earlier today.",
            "Citing official data from BLS.",
            "Fetched via Tushare API for daily closes.",
        ):
            diags = scan_v3_brief_text(bad, block_name="block_2_macro_risk")
            self.assertTrue(len(diags) > 0, f"expected violation for {bad!r}")

    def test_7block_publish_watchlist_slot_rendered_only_ack_and_idempotency(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            out_dir = root / "v3_out"
            m_path, e_path, b_path, cal, eval_td, as_of_utc, sc_bull, eid_cat, eid_up_high, eid_up_low = _seed_v3_brief_fixture(
                root, include_upcoming=True
            )
            rep = _run_review_for_brief(
                m_path=m_path,
                e_path=e_path,
                b_path=b_path,
                cal=cal,
                eval_td=eval_td,
                as_of_utc=as_of_utc,
                sc_bull=sc_bull,
                eid_cat=eid_cat,
                include_today_event=True,
                run_id="formal-brief-1",
            )
            pub = publish_v3_brief(
                review_report=rep,
                market_store=m_path,
                event_store=e_path,
                output_dir=out_dir,
                calendar=cal,
            )
            self.assertEqual(pub["status"], "COMMITTED")
            self.assertFalse(pub["block3_omitted"])
            # Only the rendered high-impact upcoming event gets ACK; low-impact unrendered one gets 0 ACKs!
            self.assertEqual(pub["rendered_upcoming_event_ids"], [eid_up_high])
            self.assertEqual(pub["reminder_acks_written"], 1)

            md_text = Path(pub["brief_path"]).read_text(encoding="utf-8")
            self.assertIn("## 大盘数据", md_text)
            self.assertIn("## 宏观与风险环境", md_text)
            self.assertIn("## 今日重要事件", md_text)
            self.assertIn("## 板块数据", md_text)
            self.assertIn("## Top 3 板块研判与分级建议", md_text)
            self.assertIn("## 即将发生的重大事件", md_text)
            self.assertIn("## 近期追踪与更正速览", md_text)
            # Controlled Block 5 watchlist slot preserves leading-zero 6-digit code
            self.assertIn(f"{V3_WATCHLIST_LINE_PREFIX}龙头甲（000001）｜", md_text)

            # Verify event store ACK rows strictly match rendered_upcoming_event_ids
            with V3EventStore.open_readonly(e_path) as estore_ro:
                ack_eids = [
                    r["event_id"]
                    for r in estore_ro.db.execute("SELECT event_id FROM v3_event_reminder_acks").fetchall()
                ]
            self.assertEqual(ack_eids, [eid_up_high])
            self.assertNotIn(eid_up_low, ack_eids)

            # Verify committed integrity & idempotent replay without overwriting immutable files
            ver = verify_committed_v3_brief(pub["run_dir"])
            self.assertTrue(ver["verified"])
            replay = publish_v3_brief(
                review_report=rep,
                market_store=m_path,
                event_store=e_path,
                output_dir=out_dir,
                calendar=cal,
            )
            self.assertTrue(replay.get("idempotent_replay"))

            # Tampering or conflicting re-publish for same run_id MUST fail closed
            rep_conflict = dict(rep)
            rep_conflict["approved_today_events"] = []
            with self.assertRaises(Invalid):
                publish_v3_brief(
                    review_report=rep_conflict,
                    market_store=m_path,
                    event_store=e_path,
                    output_dir=out_dir,
                    calendar=cal,
                )

    def test_block3_omitted_without_renumbering_and_shadow_never_writes_formal_ack(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            out_dir = root / "v3_out"
            m_path, e_path, b_path, cal, eval_td, as_of_utc, sc_bull, eid_cat, eid_up_high, _ = _seed_v3_brief_fixture(
                root, include_upcoming=True
            )
            # Shadow run omits Block 3 and MUST write 0 formal reminder ACKs
            rep_shadow = _run_review_for_brief(
                m_path=m_path,
                e_path=e_path,
                b_path=b_path,
                cal=cal,
                eval_td=eval_td,
                as_of_utc=as_of_utc,
                sc_bull=sc_bull,
                eid_cat=eid_cat,
                record_kind="shadow",
                run_id="shadow-brief-1",
                shadow_zero=True,
            )
            pub = publish_v3_brief(
                review_report=rep_shadow,
                market_store=m_path,
                event_store=e_path,
                output_dir=out_dir,
                calendar=cal,
            )
            self.assertTrue(pub["block3_omitted"])
            self.assertEqual(pub["reminder_acks_written"], 0)
            md = Path(pub["brief_path"]).read_text(encoding="utf-8")
            self.assertNotIn("## 今日重要事件", md)
            with V3EventStore.open_readonly(e_path) as estore_ro:
                cnt = int(estore_ro.db.execute("SELECT COUNT(*) FROM v3_event_reminder_acks").fetchone()[0])
            self.assertEqual(cnt, 0)

    def test_guard_blocks_stock_code_outside_block5_and_uncertified_or_rated_watchlist(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            m_path, e_path, b_path, cal, eval_td, as_of_utc, sc_bull, eid_cat, _, _ = _seed_v3_brief_fixture(
                root, include_upcoming=False
            )
            rep = _run_review_for_brief(
                m_path=m_path,
                e_path=e_path,
                b_path=b_path,
                cal=cal,
                eval_td=eval_td,
                as_of_utc=as_of_utc,
                sc_bull=sc_bull,
                eid_cat=eid_cat,
                run_id="guard-base-1",
            )
            rendered = render_v3_brief(
                review_report=rep,
                market_store=m_path,
                event_store=e_path,
                calendar=cal,
            )
            valid_md = rendered["markdown"]
            wl = rep["watchlist"]
            self.assertTrue(validate_v3_brief_markdown(valid_md, expected_watchlist=wl)["passed"])

            # 1. Inject 6-digit stock code into Block 2 free text -> BLOCKED
            bad_b2 = valid_md.replace("## 宏观与风险环境\n", "## 宏观与风险环境\n- 关注 600519 走势\n")
            res_b2 = validate_v3_brief_markdown(bad_b2, expected_watchlist=wl)
            self.assertFalse(res_b2["passed"])

            # 2. Inject 6-digit stock code into Block 5 free text (outside controlled slot) -> BLOCKED
            bad_b5_free = valid_md.replace("核心依据：", "核心依据：600519强势领涨，")
            self.assertFalse(validate_v3_brief_markdown(bad_b5_free, expected_watchlist=wl)["passed"])

            # 3. Inject uncertified stock code into Block 5 watchlist slot -> BLOCKED
            bad_wl_uncert = valid_md.replace("龙头甲（000001）", "未认证股（600519）")
            self.assertFalse(validate_v3_brief_markdown(bad_wl_uncert, expected_watchlist=wl)["passed"])

            # 4. Inject individual stock rating / target price / CJK-adjacent L1 into Block 5 watchlist slot -> BLOCKED
            bad_wl_rate = valid_md.replace("龙头甲（000001）｜", "龙头甲（000001）｜目标价50元L1买入，")
            self.assertNotEqual(bad_wl_rate, valid_md)
            self.assertFalse(validate_v3_brief_markdown(bad_wl_rate, expected_watchlist=wl)["passed"])
            bad_wl_cjk_l1 = valid_md.replace(
                wl["rendered_blocks"][0]["items"][0]["objective_note"],
                "该股L1信号明确",
            )
            self.assertNotEqual(bad_wl_cjk_l1, valid_md)
            self.assertFalse(validate_v3_brief_markdown(bad_wl_cjk_l1, expected_watchlist=wl)["passed"])

            # 4b. Markdown inline emphasis split (`600**519**`, `According **to** Alpha`) & indented H2 -> BLOCKED
            bad_md_code = valid_md.replace("## 宏观与风险环境\n", "## 宏观与风险环境\n- 关注 600**519** 走势\n")
            self.assertFalse(validate_v3_brief_markdown(bad_md_code, expected_watchlist=wl)["passed"])
            bad_md_en = valid_md.replace("## 宏观与风险环境\n", "## 宏观与风险环境\n- According **to** Alpha Research, stable.\n")
            self.assertFalse(validate_v3_brief_markdown(bad_md_en, expected_watchlist=wl)["passed"])
            bad_indented_h2 = valid_md.replace(
                f"{V3_WATCHLIST_LINE_PREFIX}龙头甲",
                f" ## 额外板块\n\n{V3_WATCHLIST_LINE_PREFIX}龙头甲",
            )
            self.assertFalse(validate_v3_brief_markdown(bad_indented_h2, expected_watchlist=wl)["passed"])

            # 5. English source leak inside Block 3 prevents publishing with 0 disk files & 0 ACKs
            bad_rep = dict(rep)
            bad_rep["approved_today_events"] = [
                {
                    **rep["approved_today_events"][0],
                    "headline": "According to Reuters, policy update announced",
                }
            ]
            out_leak = root / "v3_out_leak"
            with self.assertRaises(V3BriefGuardFailed):
                publish_v3_brief(
                    review_report=bad_rep,
                    market_store=m_path,
                    event_store=e_path,
                    output_dir=out_leak,
                    calendar=cal,
                )
            self.assertEqual(list(out_leak.rglob("brief.md")), [])

    def test_fault_recovery_after_staging_resumes_ack_without_mutating_immutable_brief(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            out_dir = root / "v3_out_fault"
            m_path, e_path, b_path, cal, eval_td, as_of_utc, sc_bull, eid_cat, eid_up_high, _ = _seed_v3_brief_fixture(
                root, include_upcoming=True
            )
            rep = _run_review_for_brief(
                m_path=m_path,
                e_path=e_path,
                b_path=b_path,
                cal=cal,
                eval_td=eval_td,
                as_of_utc=as_of_utc,
                sc_bull=sc_bull,
                eid_cat=eid_cat,
                run_id="fault-resume-1",
            )

            def _crash_before_ack(stage: str):
                if stage == "before_ack":
                    raise RuntimeError("simulated_crash_before_ack")

            with self.assertRaises(RuntimeError):
                publish_v3_brief(
                    review_report=rep,
                    market_store=m_path,
                    event_store=e_path,
                    output_dir=out_dir,
                    calendar=cal,
                    fault_hook=_crash_before_ack,
                )

            # Brief files staged on disk, manifest is PENDING_ACK, 0 ACKs yet
            with V3EventStore.open_readonly(e_path) as estore_ro:
                self.assertEqual(
                    int(estore_ro.db.execute("SELECT COUNT(*) FROM v3_event_reminder_acks").fetchone()[0]),
                    0,
                )

            # Retry cleanly resumes from PENDING_ACK, writes ACK, commits without rewriting brief.md
            resumed = publish_v3_brief(
                review_report=rep,
                market_store=m_path,
                event_store=e_path,
                output_dir=out_dir,
                calendar=cal,
            )
            self.assertEqual(resumed["status"], "COMMITTED")
            self.assertTrue(resumed.get("resumed_from_pending_ack"))
            self.assertEqual(resumed["reminder_acks_written"], 1)

            # L2 P1 regressions:
            # (a) Event-store clock <= as_of_utc with omitted acked_at_utc MUST fail closed
            out_clock = root / "v3_out_clock"
            with V3EventStore(e_path, clock=lambda: instant(as_of_utc)) as e_at_cutoff:
                with self.assertRaises(Invalid):
                    publish_v3_brief(
                        review_report={**rep, "run_id": "clock-at-cutoff"},
                        market_store=m_path,
                        event_store=e_at_cutoff,
                        output_dir=out_clock,
                        calendar=cal,
                    )
            # (b) Tampering pending_ack_items before recovery MUST fail closed
            out_tamper = root / "v3_out_tamper_ack"
            rep_t = {**rep, "run_id": "tamper-ack-1"}
            with self.assertRaises(RuntimeError):
                publish_v3_brief(
                    review_report=rep_t,
                    market_store=m_path,
                    event_store=e_path,
                    output_dir=out_tamper,
                    calendar=cal,
                    fault_hook=_crash_before_ack,
                )
            mpath = next(out_tamper.rglob("publish_manifest.json"))
            mdata = json.loads(mpath.read_text(encoding="utf-8"))
            mdata["pending_ack_items"] = [{"event_id": "ev3-0000000000000000", "revision": 1, "trigger_reasons": ["fake"]}]
            mpath.write_text(json.dumps(mdata, ensure_ascii=False), encoding="utf-8")
            with self.assertRaises(Invalid):
                publish_v3_brief(
                    review_report=rep_t,
                    market_store=m_path,
                    event_store=e_path,
                    output_dir=out_tamper,
                    calendar=cal,
                )

            # V1/V2/V3 frozen red lines remain intact
            with self.assertRaises(Invalid):
                research.safe_text("建议买入", "claim")
            validate_v2_contracts()
            validate_v3_contracts()

    def test_v31_full_chinese_brief_f21_f9_f20_f22_top5_top3_and_margin_macro_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cal = build_builtin_v3_calendar()
            days = sorted(d for d in cal.trading_days if "2026-12-01" <= d <= "2026-12-11")[-6:]
            eval_td = days[-1]
            prev_td = days[-2]
            future_td = sorted(d for d in cal.trading_days if d > eval_td)[1]
            as_of_utc = f"{eval_td}T09:00:00Z"
            m_path = root / "v3_market_31.sqlite3"
            e_path = root / "v3_events_31.sqlite3"
            b_path = root / "v3_budget_31.sqlite3"
            cache_path = root / "brief_zh_cache.json"
            codes = list(_all_sector_codes())
            # 8 gainers (codes[0..7]), 5 losers (codes[8..12]), 1 missing pct_change (codes[13]), rest flat
            gainer_pcts = [Decimal("4.50"), Decimal("3.80"), Decimal("3.10"), Decimal("2.40"), Decimal("1.90"), Decimal("1.20"), Decimal("0.80"), Decimal("0.40")]
            loser_pcts = [Decimal("-3.20"), Decimal("-2.50"), Decimal("-1.80"), Decimal("-1.10"), Decimal("-0.50")]

            with V3MarketStore(m_path, clock=lambda: instant(f"{eval_td}T08:30:00Z")) as mstore:
                for i, td in enumerate(days):
                    rec_ts = f"{td}T08:00:00Z"
                    bench = [
                        {
                            "symbol": sym,
                            "open": "3400",
                            "high": "3420",
                            "low": "3380",
                            "close": "3410",
                            "prev_close": "3400",
                            "pct_change": "0.29",
                            "turnover_cny": "300000000000",
                            "volume_shares": "10000000000",
                            "ohlc_status": "obtained",
                        }
                        for sym in ("000001.SH", "399001.SZ", "399006.SZ")
                    ]
                    sectors = []
                    for idx, sc in enumerate(codes):
                        if i == 5 and idx < 8:
                            pct = gainer_pcts[idx]
                            c = (Decimal("100") * (Decimal("1") + pct / Decimal("100"))).quantize(Decimal("0.01"))
                            # Give codes[0] a volume surge + long upper shadow trap (amplitude >= 3%, upper shadow >= 50%)
                            if idx == 0:
                                o, h, l, turn = "100", "112", "100", "28000000000"
                            else:
                                o, h, l, turn = "100", str(c), "100", "12000000000"
                            pct_str = str(pct)
                            valid_cov = True
                        elif i == 5 and 8 <= idx < 13:
                            pct = loser_pcts[idx - 8]
                            c = (Decimal("100") * (Decimal("1") + pct / Decimal("100"))).quantize(Decimal("0.01"))
                            o, h, l, turn = "100", "100", str(c), "10000000000"
                            pct_str = str(pct)
                            valid_cov = True
                        elif i == 5 and idx == 13:
                            # Invalid coverage row (even with extreme pct_change=-12!) must NEVER enter losers (P2-2)!
                            c = Decimal("88")
                            o, h, l, turn = "100", "100", "88", "9000000000"
                            pct_str = "-12"
                            valid_cov = False
                        else:
                            c = Decimal("100")
                            o, h, l, turn = "100", "100", "100", "10000000000"
                            pct_str = "0"
                            valid_cov = True
                        sectors.append(
                            {
                                "sector_code": sc,
                                "open": o,
                                "high": h,
                                "low": l,
                                "close": str(c),
                                "prev_close": "100",
                                "pct_change": pct_str,
                                "turnover_cny": turn,
                                "volume_shares": "500000000",
                                "ohlc_status": "obtained",
                                "valuation_status": "missing",
                                "is_valid_for_coverage": valid_cov,
                            }
                        )
                    batches = [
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
                            "market_summary": {"total_turnover_cny": "1150000000000", "turnover_status": "obtained"},
                            "benchmarks": bench,
                            "sectors": sectors,
                        }
                    ]
                    if i == 5:
                        batches.append(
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
                                "constituents": [
                                    {
                                        "sector_code": codes[0],
                                        "ts_code": "000001.SZ",
                                        "stock_name": "成分甲",
                                        "effective_from": "2021-01-01",
                                        "close": "10.60",
                                        "prev_close": "10.00",
                                        "turnover_cny": "2000000000",
                                        "float_mv_cny": "50000000000",
                                        "is_st": False,
                                        "is_suspended": False,
                                    },
                                    {
                                        "sector_code": codes[0],
                                        "ts_code": "600036.SH",
                                        "stock_name": "成分乙",
                                        "effective_from": "2021-01-01",
                                        "close": "20.20",
                                        "prev_close": "20.00",
                                        "turnover_cny": "2500000000",
                                        "float_mv_cny": "60000000000",
                                        "is_st": False,
                                        "is_suspended": False,
                                    },
                                ],
                            }
                        )
                    if td in (prev_td, eval_td):
                        delta = Decimal("0") if td == prev_td else Decimal("-719000000")
                        buy_delta = Decimal("0") if td == prev_td else Decimal("-8211000000")
                        batches.append(
                            {
                                "run_id": f"flow-{td}",
                                "record_kind": "formal",
                                "origin_kind": "live_capture",
                                "domain": "flow",
                                "provider_id": "akshare_isolated",
                                "source_id": "akshare_flow",
                                "source_license": "akshare_public_market",
                                "trade_date": td,
                                "received_at": rec_ts,
                                "flows": [
                                    {"flow_kind": "market_margin_balance", "disclosure_tag": "exchange_official", "value_cny": str(Decimal("1800000000000") + delta), "status": "obtained"},
                                    {"flow_kind": "market_margin_buy", "disclosure_tag": "exchange_official", "value_cny": str(Decimal("120000000000") + buy_delta), "status": "obtained"},
                                    {"flow_kind": "sse_margin_balance", "disclosure_tag": "exchange_official", "value_cny": str(Decimal("950000000000") + delta), "status": "obtained"},
                                    {"flow_kind": "szse_margin_balance", "disclosure_tag": "exchange_official", "value_cny": "850000000000", "status": "obtained"},
                                ],
                            }
                        )
                        batches.append(
                            {
                                "run_id": f"macro-{td}",
                                "record_kind": "formal",
                                "origin_kind": "live_capture",
                                "domain": "macro",
                                "provider_id": "akshare_isolated",
                                "source_id": "akshare_macro",
                                "source_license": "akshare_public_market",
                                "trade_date": td,
                                "received_at": rec_ts,
                                "macro_observations": [
                                    {"series_id": "CES0000000001", "region": "US", "period_key": "2026-10" if td == prev_td else "2026-11", "observation_date": td, "value": "159000" if td == prev_td else "158994", "unit": "thousands_persons", "released_at": f"{td}T03:30:00Z"},
                                    {"series_id": "CUUR0000SA0", "region": "US", "period_key": "2026-10" if td == prev_td else "2026-11", "observation_date": td, "value": "320" if td == prev_td else "321", "unit": "index_1982_84_100", "released_at": f"{td}T03:30:00Z"},
                                    {"series_id": "CN_LPR_1Y", "region": "CN", "period_key": td, "observation_date": td, "value": "3.10", "unit": "pct", "released_at": f"{td}T03:30:00Z"},
                                    {"series_id": "CN_SHIBOR_3M", "region": "CN", "period_key": td, "observation_date": td, "value": "1.65" if td == prev_td else "1.60", "unit": "pct", "released_at": f"{td}T03:30:00Z"},
                                    {"series_id": "CN_SHIBOR_1W", "region": "CN", "period_key": td, "observation_date": td, "value": "1.50" if td == prev_td else "1.4844", "unit": "pct", "released_at": f"{td}T03:30:00Z"},
                                    {"series_id": "CN_SHIBOR_ON", "region": "CN", "period_key": td, "observation_date": td, "value": "1.40" if td == prev_td else "1.48", "unit": "pct", "released_at": f"{td}T03:30:00Z"},
                                ],
                            }
                        )
                    mstore.ingest_domain_batches_atomic(batches)

            # Seed 3 English upcoming events covering Layer 1 (deterministic), Layer 2 (cache/LLM), Layer 3 (fallback)
            cached_raw = "Global semiconductor forum announces wafer supply outlook workshop for 2027"
            update_zh_translation_cache(
                cache_path,
                {zh_translation_cache_key(cached_raw): "全球半导体行业2027年晶圆供应展望研讨日程"},
            )
            with V3EventStore(e_path, clock=lambda: instant(f"{eval_td}T08:10:00Z")) as estore:
                estore.ingest_normalized_events(
                    [
                        {
                            "record_kind": "formal",
                            "source_tier": "tier_a_official",
                            "source_id": "fed_press",
                            "source_license": "fed_public_official",
                            "locator": "https://fed.example.test/pay-2027",
                            "evidence_id": "ev-up-l1",
                            "run_id": "ing-up-31",
                            "published_at": f"{eval_td}T05:00:00Z",
                            "received_at": f"{eval_td}T05:05:00Z",
                            "title": "Federal Reserve Board announces pricing, effective January 1, 2027, for payment services the Federal Reserve Banks provide to banks and credit unions, and changes to streamline and adjust their check services",
                            "summary": "Pricing schedule update.",
                            "subject": "美联储",
                            "action": "pricing_update",
                            "object_name": "支付服务定价",
                            "report_period": "2027",
                            "impact_sectors": [codes[0]],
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
                            "locator": "https://hkex.example.test/semi-2027",
                            "evidence_id": "ev-up-l2",
                            "run_id": "ing-up-31",
                            "published_at": f"{eval_td}T05:01:00Z",
                            "received_at": f"{eval_td}T05:06:00Z",
                            "title": cached_raw,
                            "summary": "Industry outlook schedule.",
                            "subject": "行业论坛",
                            "action": "workshop",
                            "object_name": "晶圆供应展望",
                            "report_period": "2027",
                            "impact_sectors": [codes[1]],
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
                            "locator": "https://hkex.example.test/other-2027",
                            "evidence_id": "ev-up-l3",
                            "run_id": "ing-up-31",
                            "published_at": f"{eval_td}T05:02:00Z",
                            "received_at": f"{eval_td}T05:07:00Z",
                            "title": "Overseas exchange sets annual derivatives symposium agenda for market participants",
                            "summary": "Annual agenda.",
                            "subject": "海外交易所",
                            "action": "symposium",
                            "object_name": "年度会议",
                            "report_period": "2027",
                            "impact_sectors": [codes[2]],
                            "impact_level": "high",
                            "direction": "unknown",
                            "date_precision": "exact_day",
                            "event_date": future_td,
                        },
                    ],
                    record_kind="formal",
                )

            pol = default_v3_outbound_policy_dict(allow_external_model_input=True)
            rep = run_v3_review_pipeline(
                market_store=m_path,
                event_store=e_path,
                policy=pol,
                budget_db_path=None,
                translation_cache_path=cache_path,
                trade_date=eval_td,
                as_of_utc=as_of_utc,
                run_id="shadow-31-zh",
                record_kind="shadow",
                shadow_with_llm=False,
                calendar=cal,
            )
            rendered = render_v3_brief(
                review_report=rep,
                market_store=m_path,
                event_store=e_path,
                translation_cache_path=cache_path,
                calendar=cal,
            )
            md = rendered["markdown"]

            # Block 1: truthful Chinese margin labels, hidden sse/szse splits, no 000001.SH or x suffix
            self.assertNotIn("000001.SH", md)
            self.assertIn("5日均额比", md)
            self.assertIn("倍", md)
            self.assertIn("沪深两市融资余额较前日变动 -7.19亿元", md)
            self.assertIn("沪深两市当日融资额较前日变动 -82.11亿元", md)
            for banned in ("market_margin_balance", "sse_margin_balance", "szse_margin_balance", "上交所融资余额"):
                self.assertNotIn(banned, md)

            # Block 2: Chinese macro names & units (incl. index_1982_84_100 -> 点), hide 0-delta LPR / SHIBOR_3M / minor SHIBOR_1W, show anomaly SHIBOR_ON, no ATR
            self.assertIn("美国非农就业人数两期变动 -6千人", md)
            self.assertIn("美国消费者物价指数两期变动 +1点", md)
            self.assertIn("银行间隔夜同业拆借利率两期变动 +0.08个百分点", md)
            for banned in ("CES0000000001", "CUUR0000SA0", "index_1982_84_100", "thousands_persons", "CN_LPR_1Y", "CN_SHIBOR_3M", "CN_SHIBOR_1W", "1周同业拆借利率", "ATR"):
                self.assertNotIn(banned, md)

            # Block 4: Top 5 gainers + Top 3 losers only (max 8 rows), missing sector excluded, F9/F20/F22 real values shown, no boilerplate
            b4_section = md.split("## 板块数据\n", 1)[1].split("\n\n## ", 1)[0]
            b4_rows = [ln for ln in b4_section.splitlines() if ln.startswith("- ")]
            self.assertEqual(len(b4_rows), 8)
            self.assertEqual(sum(1 for ln in b4_rows if ln.startswith("- 领涨｜")), 5)
            self.assertEqual(sum(1 for ln in b4_rows if ln.startswith("- 领跌｜")), 3)
            tax_names = {s.sector_code: s.name_zh for s in load_v2_taxonomy().sectors}
            self.assertNotIn(tax_names[codes[13]], b4_section)  # Missing pct_change must NOT appear in losers
            self.assertNotIn("暂无可核验状态", b4_section)
            self.assertNotIn("估值分位不足", b4_section)
            self.assertNotIn("暂无成分宽度", b4_section)
            self.assertNotIn("成交占比 +", b4_section)
            self.assertIn("长上影预警", b4_rows[0])
            self.assertIn("成分上涨比100.00%", b4_rows[0])
            # Underlying eval_payload MUST still preserve all 31 sectors!
            self.assertEqual(len(rendered["eval_payload"]["sector_rows_31"]), 31)

            # Block 6: all 3 English headlines rendered cleanly in Chinese (Layer 1 + Layer 2 cache + Layer 3 fallback)
            b6_section = md.split("## 即将发生的重大事件\n", 1)[1].split("\n\n## ", 1)[0]
            self.assertIn("美联储调整对银行及信用社支付服务定价与支票结算安排（拟自2027年1月1日起生效）", b6_section)
            self.assertIn("全球半导体行业2027年晶圆供应展望研讨日程", b6_section)
            self.assertIn(f"{tax_names[codes[2]]}相关海外重要日程事项", b6_section)
            self.assertNotIn("Federal Reserve Board", b6_section)
            self.assertNotIn("Overseas exchange", b6_section)
            self.assertEqual(len(rendered["eval_payload"]["rendered_upcoming_titles_zh"]), 3)

            # P1-1 Replay immutability: mutating external cache AFTER review_report was frozen MUST NOT change brief hash!
            update_zh_translation_cache(
                cache_path,
                {
                    zh_translation_cache_key(
                        "Overseas exchange sets annual derivatives symposium agenda for market participants"
                    ): "海外交易所年度衍生品研讨会议程安排"
                },
            )
            rerendered = render_v3_brief(
                review_report=rep,
                market_store=m_path,
                event_store=e_path,
                translation_cache_path=cache_path,
                calendar=cal,
            )
            self.assertEqual(rerendered["brief_sha256"], rendered["brief_sha256"])

    def test_v31_translation_validator_rejects_bad_numbers_premature_realized_and_source_leaks(self):
        # Deterministic Layer 1 checks: Fed capital requirement + US-scoped CPI (UK CPI MUST NOT become US CPI!)
        det = translate_official_title_deterministic(
            "Federal Reserve Board announces that its additional capital requirement for the largest and most complex banks will be maintained at 2026 levels through December 31, 2027"
        )
        self.assertEqual(det, "美联储拟将大型复杂银行额外资本要求维持在2026年水平至2027年12月31日")
        self.assertIsNone(translate_official_title_deterministic("UK Consumer Price Index release for December 2026"))
        self.assertEqual(
            translate_official_title_deterministic("U.S. Consumer Price Index release for December 2026"),
            "美国2026年12月消费者物价指数月度数据发布",
        )
        self.assertEqual(
            translate_official_title_deterministic("U.S. CPI release on January 8, 2027"),
            "美国2027年1月8日消费者物价指数月度数据发布",
        )

        # P1-4 Short pure-English single word MUST trigger Chinese translation
        from market_intelligence.v3_brief import load_zh_translation_cache, needs_chinese_translation

        self.assertTrue(needs_chinese_translation("Earnings"))
        self.assertFalse(needs_chinese_translation("AI算力产业链景气度提升"))

        raw = "Consultation on a 5% margin adjustment on January 8, 2027"
        ok_good, _ = validate_translated_upcoming_title(raw, "结算所拟于2027年1月8日就5%保证金调整开展咨询", event_status="upcoming")
        self.assertTrue(ok_good)
        # Swapped year/month-day (2027 vs 2026) -> rejected
        ok_swap, why_swap = validate_translated_upcoming_title(
            "January 8, 2027 deadline for 2026 filing",
            "2027年报告须于2026年1月8日提交",
            event_status="upcoming",
        )
        self.assertFalse(ok_swap)
        self.assertIn("date_mismatch", why_swap)
        # Missing year -> rejected
        ok_yr, why_yr = validate_translated_upcoming_title(raw, "结算所拟于1月8日就5%保证金调整开展咨询", event_status="upcoming")
        self.assertFalse(ok_yr)
        self.assertIn("missing_year", why_yr)
        # Wrong day (Jan 9 instead of Jan 8) -> rejected
        ok_day, why_day = validate_translated_upcoming_title(raw, "结算所拟于2027年1月9日将保证金提高至5%", event_status="upcoming")
        self.assertFalse(ok_day)
        self.assertIn("date_mismatch", why_day)
        # Wrong percent (15% or -5% vs 5%) -> rejected
        for bad_pct in (
            "结算所拟于2027年1月8日将保证金提高至15%",
            "结算所拟于2027年1月8日将保证金下调-5%",
        ):
            ok_pct, why_pct = validate_translated_upcoming_title(raw, bad_pct, event_status="upcoming")
            self.assertFalse(ok_pct)
            self.assertEqual(why_pct, "percent_value_mismatch")
        # Premature realized wording ('已于' / '已经落地' / '已正式生效' / '已正式落地') -> rejected
        for bad_realized in (
            "结算所已于2027年1月8日将保证金提高至5%",
            "2027年1月8日5%保证金调整已正式落地",
            "2027年1月8日5%保证金调整已经落地",
            "2027年1月8日5%保证金调整已正式生效",
        ):
            ok_prem, why_prem = validate_translated_upcoming_title(raw, bad_realized, event_status="upcoming")
            self.assertFalse(ok_prem)
            self.assertEqual(why_prem, "premature_realized_wording")
        # Source leak -> rejected
        ok_src, why_src = validate_translated_upcoming_title(raw, "据路透社报道2027年1月8日拟调整5%保证金", event_status="upcoming")
        self.assertFalse(ok_src)
        self.assertIn("brief_guard_blocked", why_src)
        # Stock code leak -> rejected
        ok_stk, why_stk = validate_translated_upcoming_title(raw, "2027年1月8日拟调整5%保证金涉及600519相关安排", event_status="upcoming")
        self.assertFalse(ok_stk)
        self.assertIn("brief_guard_blocked", why_stk)

        # P1-5 Cache update preserves prior-version & unversioned entries and refuses overwriting corrupt / non-UTF-8 files
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfile = root / "zh_cache.json"
            old_key = "a" * 64
            cfile.write_text(
                json.dumps({"schema_version": 1, "version": "legacy_v0", "entries": {old_key: "历史旧版本中文标题"}}, ensure_ascii=False),
                encoding="utf-8",
            )
            new_key = zh_translation_cache_key("Earnings")
            added = update_zh_translation_cache(cfile, {new_key: "海外重点企业季度业绩日程"})
            self.assertEqual(added, 1)
            saved = json.loads(cfile.read_text(encoding="utf-8"))
            self.assertEqual(saved["entries"][new_key], "海外重点企业季度业绩日程")
            self.assertEqual(saved["archived_versions"]["legacy_v0"][old_key], "历史旧版本中文标题")

            unver_file = root / "unver_cache.json"
            unver_file.write_text(
                json.dumps({"entries": {old_key: "无版本号历史中文标题"}}, ensure_ascii=False),
                encoding="utf-8",
            )
            self.assertEqual(update_zh_translation_cache(unver_file, {new_key: "海外重点企业季度业绩日程"}), 1)
            saved_uv = json.loads(unver_file.read_text(encoding="utf-8"))
            self.assertEqual(saved_uv["archived_versions"]["unversioned"][old_key], "无版本号历史中文标题")

            corrupt_file = root / "corrupt_cache.json"
            corrupt_file.write_text("{not valid json", encoding="utf-8")
            self.assertEqual(update_zh_translation_cache(corrupt_file, {new_key: "海外重点企业季度业绩日程"}), 0)
            self.assertEqual(corrupt_file.read_text(encoding="utf-8"), "{not valid json")

            non_utf8_file = root / "non_utf8_cache.json"
            non_utf8_file.write_bytes(b"\xff\xfe\x00\x80")
            self.assertEqual(load_zh_translation_cache(non_utf8_file), {})
            self.assertEqual(update_zh_translation_cache(non_utf8_file, {new_key: "海外重点企业季度业绩日程"}), 0)
            self.assertEqual(non_utf8_file.read_bytes(), b"\xff\xfe\x00\x80")


if __name__ == "__main__":
    unittest.main()
