"""End-to-end Stage 6 offline negative matrix, T+1/3/5 backfill, signoff, and CLI tests."""

from __future__ import annotations

from contextlib import redirect_stdout
from datetime import date, timedelta
from decimal import Decimal
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from market_intelligence import (
    research,
    v2_brief_store,
    v2_contracts,
    v2_daily,
    v2_event_ingest,
    v2_market_ingest,
)
from market_intelligence.models import Invalid
from market_intelligence.v2_event_store import TradingCalendar, V2EventStore
from market_intelligence.v2_market_store import V2MarketStore

_DEC = Decimal


def _weekday_days(start_iso: str, end_iso: str) -> list[str]:
    cur = date.fromisoformat(start_iso)
    end = date.fromisoformat(end_iso)
    days: list[str] = []
    while cur <= end:
        if cur.weekday() < 5:
            days.append(cur.isoformat())
        cur += timedelta(days=1)
    return days


def _build_policy(*, allow_all: bool = True) -> dict:
    fields = [
        "market_short_core",
        "sector_short_core",
        "sector_max_allowed_level",
        "sector_risk_flags",
        "event_summary",
        "role1_draft_projection",
        "long_window_aux",
        "macro_delta",
    ]
    return {
        "schema_version": 1,
        "purpose": "personal_local_research",
        "recipient": "deepseek_api",
        "licenses": {
            lic: {
                "allow_external_model_input": allow_all,
                "allowed_roles": ["role1_analyst_llm", "role2_risk_reviewer_llm"],
                "allowed_fields": fields,
            }
            for lic in ("personal_local_table", "public_feed", "public_official", "public_disclosure")
        },
    }


def _ds_envelope(content_obj: dict) -> tuple[int, dict, bytes]:
    env = {
        "id": "chatcmpl-s6-test",
        "choices": [
            {
                "index": 0,
                "finish_reason": "stop",
                "message": {"role": "assistant", "content": json.dumps(content_obj, ensure_ascii=False)},
            }
        ],
        "usage": {"prompt_tokens": 500, "completion_tokens": 200, "total_tokens": 700},
    }
    return 200, {}, json.dumps(env, ensure_ascii=False).encode("utf-8")


class V2Stage6Test(unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.temp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self.temp.name).resolve()
        self.out_dir = self.tmp_dir / "s6_output"
        self.cal = TradingCalendar(
            start_date="2026-11-01",
            end_date="2026-12-31",
            trading_days=frozenset(_weekday_days("2026-11-01", "2026-12-31")),
        )
        self.cal_path = self.tmp_dir / "calendar.json"
        self.cal_path.write_text(
            json.dumps(
                {
                    "start_date": self.cal.start_date,
                    "end_date": self.cal.end_date,
                    "trading_days": sorted(self.cal.trading_days),
                }
            ),
            encoding="utf-8",
        )
        # Pick trading days spanning November & December (22 consecutive trading days)
        self.tdays = [d for d in sorted(self.cal.trading_days) if "2026-11-16" <= d <= "2026-12-22"]
        self.m_db = self.tmp_dir / "s6_market.sqlite3"
        self.e_db = self.tmp_dir / "s6_events.sqlite3"
        self.b_db = self.tmp_dir / "s6_budget.sqlite3"
        self.policy_path = self.tmp_dir / "policy.json"
        self.policy_path.write_text(json.dumps(_build_policy(allow_all=True)), encoding="utf-8")

    def tearDown(self):
        self.temp.cleanup()
        super().tearDown()

    def _seed_market_days(self, dates: list[str], *, custom_fn=None) -> None:
        tax = v2_contracts.load_v2_taxonomy()
        with V2MarketStore(self.m_db, taxonomy=tax) as m_store:
            prev_sec: dict[str, Decimal] = {}
            for i, td in enumerate(dates):
                benches = []
                for sym, base_c in (("000001.SH", "3000"), ("399001.SZ", "10000"), ("399006.SZ", "2000")):
                    c_val = _DEC(base_c) + (_DEC(i) if sym != "399006.SZ" else _DEC(i * 2))
                    if custom_fn is not None:
                        c_val = custom_fn(f"bench:{sym}", td, i, c_val)
                    benches.append(
                        {
                            "trade_date": td,
                            "symbol": sym,
                            "close": str(c_val),
                            "prev_close": str(c_val),
                            "pct_change": "0",
                            "turnover": None,
                            "turnover_unit": None,
                            "volume": None,
                            "volume_unit": None,
                        }
                    )
                secs = []
                for entry in tax.sectors:
                    sc = entry.sector_code
                    c_sec = _DEC("100")
                    t_sec = _DEC("300")
                    if custom_fn is not None:
                        c_sec, t_sec = custom_fn(sc, td, i, c_sec, t_sec)
                    pct_s = ((c_sec / prev_sec[sc]) - _DEC("1")) * _DEC("100") if sc in prev_sec else _DEC("0")
                    prev_sec[sc] = c_sec
                    secs.append(
                        {
                            "trade_date": td,
                            "sector": sc,
                            "close": str(c_sec),
                            "pct_change": f"{pct_s:.6f}",
                            "turnover": str(t_sec),
                            "turnover_unit": "亿元",
                            "volume": None,
                            "volume_unit": None,
                        }
                    )
                batch = v2_market_ingest.parse_market_json(
                    json.dumps(
                        {
                            "run_id": f"seed-m-{td}",
                            "source_id": "local_daily_table",
                            "source_license": "personal_local_table",
                            "requested_date": td,
                            "received_at": f"{td}T08:15:00Z",
                            "taxonomy_version": tax.taxonomy_version,
                            "market_summary": {
                                "trade_date": td,
                                "market_scope": "A_SHARE_ALL",
                                "turnover": "14000",
                                "turnover_unit": "亿元",
                                "volume": None,
                                "volume_unit": None,
                            },
                            "benchmarks": benches,
                            "sectors": secs,
                        },
                        ensure_ascii=False,
                    )
                )
                self.assertIn(m_store.ingest_batch(batch)["status"], ("ACCEPTED", "IDEMPOTENT_SKIP"))

    def test_e2e_negative_matrix_single_evidence_l3_cold_start_and_intraday_f13(self):
        # Cold-start: only 6 trading days (short core ok, long-window 20d/21d missing).
        # - SW_DEFENSE: +10% 5d + vol surge + pre-open confirmed event -> L1 allowed.
        # - SW_UTILITIES: Top 1 (+12% 1d + vol surge) WITHOUT verified event (plus only a future reminder) -> locked L3!
        # - SW_ELECTRONICS: +8% 1d, event received INTRADAY at 13:30+08 (05:30Z) -> F13 pending_window, cannot upgrade L2->L1!
        days_6 = self.tdays[:6]
        d_ev_def = days_6[4]
        d_today = days_6[5]

        def custom(key: str, td: str, i: int, c_val: Decimal, t_val: Decimal | None = None):
            if t_val is None:
                return c_val
            if key == "SW_DEFENSE":
                return (_DEC("110") if i == 5 else (_DEC("104") if i == 4 else _DEC("100"))), (
                    _DEC("450") if i >= 4 else _DEC("300")
                )
            if key == "SW_UTILITIES":
                return (_DEC("112") if i == 5 else _DEC("100")), (_DEC("450") if i == 5 else _DEC("300"))
            if key == "SW_ELECTRONICS":
                return (_DEC("108") if i == 5 else _DEC("100")), (_DEC("450") if i == 5 else _DEC("300"))
            return c_val, t_val

        self._seed_market_days(days_6, custom_fn=custom)

        d_future = (date.fromisoformat(d_today) + timedelta(days=5)).isoformat()
        with V2EventStore(self.e_db) as es:
            cands = v2_event_ingest.parse_events_json(
                json.dumps(
                    [
                        {
                            "source_id": "wallstreetcn_lives",
                            "source_license": "public_feed",
                            "locator": "https://example.invalid/def",
                            "title": "军工重点型号获批实质利好超预期",
                            "summary": "批量交付带来景气确认",
                            "published_at": f"{d_ev_def}T09:40:00+08:00",
                            "received_at": f"{d_ev_def}T01:45:00Z",
                            "date_precision": "exact_day",
                            "raw_time_span": d_ev_def,
                            "event_date": d_ev_def,
                            "impact_sectors": ["SW_DEFENSE"],
                            "impact_level": "high",
                            "subject": "军工型号",
                            "action": "获批",
                            "object_name": "国防军工",
                            "report_period": "2026Q4",
                        },
                        {
                            "source_id": "sina_7x24_finance",
                            "source_license": "public_feed",
                            "locator": "https://example.invalid/util-fut",
                            "title": "电力市场机制改革方案预计下周审议",
                            "summary": "核实未来会议审议进程",
                            "published_at": f"{d_today}T08:00:00+08:00",
                            "received_at": f"{d_today}T00:10:00Z",
                            "date_precision": "exact_day",
                            "raw_time_span": d_future,
                            "event_date": d_future,
                            "impact_sectors": ["SW_UTILITIES"],
                            "impact_level": "high",
                            "subject": "电力改革",
                            "action": "审议",
                            "object_name": "公用事业",
                            "report_period": d_future,
                        },
                        {
                            "source_id": "eastmoney_fast_news",
                            "source_license": "public_feed",
                            "locator": "https://example.invalid/elec-intraday",
                            "title": "半导体技术突破获批重大利好",
                            "summary": "盘中突发催化验证观察",
                            "published_at": f"{d_today}T13:20:00+08:00",
                            "received_at": f"{d_today}T05:30:00Z",
                            "date_precision": "exact_day",
                            "raw_time_span": d_today,
                            "event_date": d_today,
                            "impact_sectors": ["SW_ELECTRONICS"],
                            "impact_level": "high",
                            "subject": "半导体工艺",
                            "action": "突破",
                            "object_name": "电子",
                            "report_period": "2026Q4",
                        },
                    ],
                    ensure_ascii=False,
                )
            )
            ing = es.ingest_candidates(cands)
            ev_def, ev_util_fut, ev_elec_intraday = ing["touched_event_ids"]
            es.resolve_event(ev_def, final_status="confirmed", impact_level="high", effective_at=f"{d_ev_def}T02:00:00Z")
            es.resolve_event(
                ev_elec_intraday,
                final_status="confirmed",
                impact_level="high",
                effective_at=f"{d_today}T06:00:00Z",
            )

        # LLM proposes BUY on Defense, Utilities (wrongly using future reminder), and Electronics (intraday F13):
        # Code pre-lock & Step 1 MUST permit Defense only and withdraw/lock Utilities & Electronics!
        r1 = {
            "today_events": [
                {
                    "event_id": ev_def,
                    "headline": "军工重点型号获批实质利好",
                    "impact_summary": "催化板块放量上行",
                    "affected_sectors": ["SW_DEFENSE"],
                }
            ],
            "sector_candidates": [
                {
                    "sector_code": "SW_DEFENSE",
                    "proposed_level": "L1",
                    "supporting_event_ids": [ev_def],
                    "thesis": "冷启动短窗放量超额与已核验催化同向",
                    "trigger_condition": "量能维持均额以上",
                    "invalidation_condition": "放量跌破均线",
                    "risk_note": "警惕兑现震荡",
                },
                {
                    "sector_code": "SW_UTILITIES",
                    "proposed_level": "L1",
                    "supporting_event_ids": [ev_util_fut],
                    "thesis": "涨幅居前尝试借用未来提醒升级",
                    "trigger_condition": "放量突破",
                    "invalidation_condition": "缩量回调",
                    "risk_note": "无已兑现催化",
                },
                {
                    "sector_code": "SW_ELECTRONICS",
                    "proposed_level": "L1",
                    "supporting_event_ids": [ev_elec_intraday],
                    "thesis": "盘中突发消息同日涨幅尝试计入共振",
                    "trigger_condition": "放量延续",
                    "invalidation_condition": "跌破关键位",
                    "risk_note": "盘中窗口未满",
                },
            ],
        }
        r2 = {
            "verdicts": [
                {
                    "sector_code": "SW_DEFENSE",
                    "decision": "APPROVE",
                    "counterargument": "获利盘较多需防分歧",
                    "risk_reason": "短窗量价与催化双证齐全",
                },
                {
                    "sector_code": "SW_UTILITIES",
                    "decision": "APPROVE",
                    "counterargument": "单维强涨缺已兑现新闻",
                    "risk_reason": "仅作检验",
                },
                {
                    "sector_code": "SW_ELECTRONICS",
                    "decision": "APPROVE",
                    "counterargument": "盘中收件窗口未满",
                    "risk_reason": "仅作检验",
                },
            ],
            "event_audit_notes": [],
        }
        queue = [_ds_envelope(r1), _ds_envelope(r2)]
        res = v2_daily.run_daily_pipeline(
            market_db_path=self.m_db,
            event_db_path=self.e_db,
            calendar=self.cal,
            policy=self.policy_path,
            budget_db_path=self.b_db,
            output_dir=self.out_dir,
            trade_date=d_today,
            as_of_utc=f"{d_today}T08:30:00Z",
            run_id="s6-neg-matrix-1",
            advance_lifecycle=False,
            transport=lambda _req: queue.pop(0),
        )
        self.assertEqual(res["publication"]["status"], "COMMITTED")
        lkp = v2_brief_store.lookup_published_run(event_db_path=self.e_db, run_id="s6-neg-matrix-1")
        assert lkp is not None
        approved_pairs = [(c["sector_code"], c["final_level"]) for c in lkp["private_ledger"]["approved_cards"]]
        self.assertEqual(approved_pairs, [("SW_DEFENSE", "L1"), ("SW_ELECTRONICS", "L2")])
        s3_adj = {a["sector_code"]: a for a in lkp["private_ledger"]["stage4_audit"]["s3_sector_adjudications"]}
        self.assertEqual(s3_adj["SW_UTILITIES"]["max_allowed_level"], "L3")
        self.assertEqual(s3_adj["SW_ELECTRONICS"]["max_allowed_level"], "L2")
        self.assertIn("f13_l1_blocked:pending_window", s3_adj["SW_ELECTRONICS"]["tier_downgrade_reasons"])
        md_text = Path(res["publication"]["markdown_path"]).read_text(encoding="utf-8")
        self.assertIn("【L1 强买入倾向｜国防军工】", md_text)
        self.assertIn("【L2 买入倾向｜电子】", md_text)
        self.assertNotIn("【L1 强买入倾向｜公用事业】", md_text)
        self.assertNotIn("【L1 强买入倾向｜电子】", md_text)

    def test_e2e_dual_timeline_fuzzy_reprint_cooldown_weekend_overdue_zombie_archive(self):
        # Roll across 9 trading days + weekends:
        # - Fuzzy date ("本月中下旬") excluded from Block 5 reminders
        # - 3 reprints from sina/eastmoney/wallstreetcn merged into 1 canonical event
        # - Day 1 broadcast (initial_broadcast -> ACK)
        # - Day 2 & Day 3 suppressed (within 3-calendar-day cooldown)
        # - Friday->Monday cooldown catches weekend deferral and reminds once
        # - Future exact_day expires >5 trading days after event_date -> expired_unverified + cold archive!
        days_20 = self.tdays[:20]
        self._seed_market_days(days_20)
        mon_idx = next(i for i in range(6, len(days_20) - 8) if date.fromisoformat(days_20[i]).weekday() == 0)
        d_mon = days_20[mon_idx]
        d_tue = days_20[mon_idx + 1]
        d_thu = days_20[mon_idx + 3]  # +3 calendar days from Monday
        d_target = days_20[mon_idx + 1]  # exact_day on Tuesday -> expires >5 trading days after Tuesday!

        d_fri = days_20[mon_idx + 4]
        d_expire_run = days_20[mon_idx + 7]  # 6 trading days after d_tue!

        with V2EventStore(self.e_db) as es:
            cands = v2_event_ingest.parse_events_json(
                json.dumps(
                    [
                        {
                            "source_id": "sina_7x24_finance",
                            "source_license": "public_feed",
                            "locator": "https://example.invalid/reprint1",
                            "title": f"行业峰会将于{d_fri}召开",
                            "summary": "跟踪重要政策释放",
                            "published_at": f"{d_mon}T08:00:00+08:00",
                            "received_at": f"{d_mon}T00:10:00Z",
                            "date_precision": "exact_day",
                            "raw_time_span": d_fri,
                            "event_date": d_fri,
                            "impact_sectors": ["SW_COMPUTER"],
                            "impact_level": "high",
                            "subject": "科技部",
                            "action": "召开峰会",
                            "object_name": "算力产业",
                            "report_period": d_fri,
                        },
                        {
                            "source_id": "eastmoney_fast_news",
                            "source_license": "public_feed",
                            "locator": "https://example.invalid/reprint2",
                            "title": f"转载：行业峰会定档{d_fri}举行",
                            "summary": "同事件转载佐证",
                            "published_at": f"{d_mon}T08:05:00+08:00",
                            "received_at": f"{d_mon}T00:15:00Z",
                            "date_precision": "exact_day",
                            "raw_time_span": d_fri,
                            "event_date": d_fri,
                            "impact_sectors": ["SW_COMPUTER"],
                            "impact_level": "high",
                            "subject": "科技部",
                            "action": "召开峰会",
                            "object_name": "算力产业",
                            "report_period": d_fri,
                        },
                        {
                            "source_id": "wallstreetcn_lives",
                            "source_license": "public_feed",
                            "locator": "https://example.invalid/reprint3",
                            "title": f"快讯：算力产业峰会{d_fri}启幕",
                            "summary": "第三源转载同事件",
                            "published_at": f"{d_mon}T08:10:00+08:00",
                            "received_at": f"{d_mon}T00:20:00Z",
                            "date_precision": "exact_day",
                            "raw_time_span": d_fri,
                            "event_date": d_fri,
                            "impact_sectors": ["SW_COMPUTER"],
                            "impact_level": "high",
                            "subject": "科技部",
                            "action": "召开峰会",
                            "object_name": "算力产业",
                            "report_period": d_fri,
                        },
                        {
                            "source_id": "cninfo_disclosure",
                            "source_license": "public_disclosure",
                            "locator": "https://example.invalid/fuzzy",
                            "title": "新规预计本月中下旬出台",
                            "summary": "模糊日期仅入待跟踪池不进单日提醒",
                            "published_at": f"{d_mon}T08:15:00+08:00",
                            "received_at": f"{d_mon}T00:25:00Z",
                            "date_precision": "date_range",
                            "raw_time_span": "本月中下旬",
                            "event_date": None,
                            "impact_sectors": ["SW_ELECTRONICS"],
                            "impact_level": "high",
                            "subject": "工信部",
                            "action": "出台新规",
                            "object_name": "电子标准",
                            "report_period": "2026-12",
                        },
                        {
                            "source_id": "sina_7x24_finance",
                            "source_license": "public_feed",
                            "locator": "https://example.invalid/due-tue",
                            "title": f"项目评审结果定于{d_target}公布",
                            "summary": "核实评审公告披露",
                            "published_at": f"{d_mon}T08:20:00+08:00",
                            "received_at": f"{d_mon}T00:30:00Z",
                            "date_precision": "exact_day",
                            "raw_time_span": d_target,
                            "event_date": d_target,
                            "impact_sectors": ["SW_STEEL"],
                            "impact_level": "medium",
                            "subject": "协会评审",
                            "action": "公布结果",
                            "object_name": "钢铁项目",
                            "report_period": d_target,
                        },
                    ],
                    ensure_ascii=False,
                )
            )
            ing = es.ingest_candidates(cands)
            self.assertEqual(ing["created_events"], 3)
            self.assertEqual(ing["merged_evidence"], 2)
            ev_fri_id = ing["touched_event_ids"][0]
            ev_fuzzy_id = ing["touched_event_ids"][1]
            ev_tue_id = ing["touched_event_ids"][2]
            self.assertEqual(len(es.db.execute("SELECT * FROM v2_event_evidence WHERE event_id = ?", (ev_fri_id,)).fetchall()), 3)

        local_policy = self.tmp_dir / "local_only_policy.json"
        local_policy.write_text(json.dumps(_build_policy(allow_all=False)), encoding="utf-8")

        # Day 1 (Monday): both ev_fri_id and ev_tue_id remind once; fuzzy event stays out of Block 5
        r_mon = v2_daily.run_daily_pipeline(
            market_db_path=self.m_db,
            event_db_path=self.e_db,
            calendar=self.cal,
            policy=local_policy,
            budget_db_path=self.b_db,
            output_dir=self.out_dir,
            trade_date=d_mon,
            as_of_utc=f"{d_mon}T08:30:00Z",
            run_id="s6-roll-mon",
            transport=lambda _r: _ds_envelope({}),
        )
        acked_mon = {a["event_id"] for a in r_mon["publication"]["acked_reminders"]}
        self.assertEqual(acked_mon, {ev_fri_id, ev_tue_id})
        self.assertNotIn(ev_fuzzy_id, acked_mon)
        mon_md = Path(r_mon["publication"]["markdown_path"]).read_text(encoding="utf-8")
        self.assertNotIn("新规预计本月中下旬出台", mon_md)

        # Day 2 (Tuesday): ev_fri_id suppressed by cooldown (0 acks); ev_tue_id is due_today_verification
        r_tue = v2_daily.run_daily_pipeline(
            market_db_path=self.m_db,
            event_db_path=self.e_db,
            calendar=self.cal,
            policy=local_policy,
            budget_db_path=self.b_db,
            output_dir=self.out_dir,
            trade_date=d_tue,
            as_of_utc=f"{d_tue}T08:30:00Z",
            run_id="s6-roll-tue",
            transport=lambda _r: _ds_envelope({}),
        )
        self.assertEqual(r_tue["publication"]["acked_reminders"], [])
        self.assertIn(ev_tue_id, r_tue["lifecycle"]["moved_to_awaiting"])

        # Day 4 (Thursday, +3 calendar days from Monday AND last trading day before Friday): ev_fri_id reminds again
        r_thu = v2_daily.run_daily_pipeline(
            market_db_path=self.m_db,
            event_db_path=self.e_db,
            calendar=self.cal,
            policy=local_policy,
            budget_db_path=self.b_db,
            output_dir=self.out_dir,
            trade_date=d_thu,
            as_of_utc=f"{d_thu}T08:30:00Z",
            run_id="s6-roll-thu",
            transport=lambda _r: _ds_envelope({}),
        )
        self.assertEqual([a["event_id"] for a in r_thu["publication"]["acked_reminders"]], [ev_fri_id])

        # Day +7 (6 trading days after d_tue): ev_tue_id expires to expired_unverified & moves into v2_cold_archive
        r_exp = v2_daily.run_daily_pipeline(
            market_db_path=self.m_db,
            event_db_path=self.e_db,
            calendar=self.cal,
            policy=local_policy,
            budget_db_path=self.b_db,
            output_dir=self.out_dir,
            trade_date=d_expire_run,
            as_of_utc=f"{d_expire_run}T08:30:00Z",
            run_id="s6-roll-exp",
            transport=lambda _r: _ds_envelope({}),
        )
        self.assertIn(ev_tue_id, r_exp["lifecycle"]["expired_unverified"])
        self.assertIn(ev_tue_id, r_exp["lifecycle"]["cold_archived"])

        # Cold archive remains traceable from historical run_id s6-roll-mon!
        lkp = v2_brief_store.lookup_published_run(
            event_db_path=self.e_db,
            run_id="s6-roll-mon",
            event_id=ev_tue_id,
        )
        assert lkp is not None
        self.assertEqual(len(lkp["event_provenance"]["cold_archive_records"]), 1)
        self.assertEqual(lkp["event_provenance"]["cold_archive_records"][0]["final_status"], "expired_unverified")

    def test_e2e_risk_absent_4d_denied_zero_source_guard_and_zero_ack_rollback(self):
        days_6 = self.tdays[:6]
        self._seed_market_days(days_6)
        d_today = days_6[5]
        d_fut = (date.fromisoformat(d_today) + timedelta(days=4)).isoformat()

        with V2EventStore(self.e_db) as es:
            ing = es.ingest_candidates(
                v2_event_ingest.parse_events_json(
                    json.dumps(
                        [
                            {
                                "source_id": "sina_7x24_finance",
                                "source_license": "public_feed",
                                "locator": "https://example.invalid/f1",
                                "title": f"美联储议息发布会将于{d_fut}举行",
                                "summary": "跟踪利率指引",
                                "published_at": f"{d_today}T08:00:00+08:00",
                                "received_at": f"{d_today}T00:10:00Z",
                                "date_precision": "exact_day",
                                "raw_time_span": d_fut,
                                "event_date": d_fut,
                                "impact_sectors": ["SW_BANK"],
                                "impact_level": "high",
                                "subject": "美联储",
                                "action": "召开发布会",
                                "object_name": "银行",
                                "report_period": d_fut,
                            }
                        ],
                        ensure_ascii=False,
                    )
                )
            )
            ev_id = ing["touched_event_ids"][0]

        # Risk absent -> risk_absent_observe_only (blocks directional output, allows allowed event subject)
        q_risk_fail = [
            _ds_envelope({"today_events": [{"event_id": ev_id, "headline": "美联储议息动态受关注", "impact_summary": "中性跟踪", "affected_sectors": ["SW_BANK"]}], "sector_candidates": []}),
            (500, {}, b"{}"),
        ]
        res_ra = v2_daily.run_daily_pipeline(
            market_db_path=self.m_db,
            event_db_path=self.e_db,
            calendar=self.cal,
            policy=self.policy_path,
            budget_db_path=self.b_db,
            output_dir=self.out_dir,
            trade_date=d_today,
            as_of_utc=f"{d_today}T08:30:00Z",
            run_id="s6-risk-absent",
            transport=lambda _req: q_risk_fail.pop(0),
        )
        self.assertEqual(res_ra["stage4_execution_mode"], "risk_absent_observe_only")
        md_ra = Path(res_ra["publication"]["markdown_path"]).read_text(encoding="utf-8")
        self.assertIn("今日仅作 L3 观察", md_ra)
        self.assertIn("美联储议息动态受关注", md_ra)

        # Attribution leak ("据美联储官网") fails S5 guard -> BriefGuardFailed, 0 ACKs for new run
        d_next = self.tdays[6]
        self._seed_market_days(self.tdays[:7])
        q_leak = [
            _ds_envelope({"today_events": [{"event_id": ev_id, "headline": "据美联储官网显示利率决议延后", "impact_summary": "署名泄露", "affected_sectors": ["SW_BANK"]}], "sector_candidates": []}),
            _ds_envelope({"verdicts": [], "event_audit_notes": []}),
        ]
        with self.assertRaises(v2_brief_store.BriefGuardFailed):
            v2_daily.run_daily_pipeline(
                market_db_path=self.m_db,
                event_db_path=self.e_db,
                calendar=self.cal,
                policy=self.policy_path,
                budget_db_path=self.tmp_dir / "s6_budget_leak.sqlite3",
                output_dir=self.out_dir,
                trade_date=d_next,
                as_of_utc=f"{d_next}T08:30:00Z",
                run_id="s6-leak-blocked",
                advance_lifecycle=False,
                transport=lambda _req: q_leak.pop(0),
            )
        self.assertIsNone(v2_brief_store.lookup_published_run(event_db_path=self.e_db, run_id="s6-leak-blocked"))

    def test_stage6_horizon_backfill_missing_no_rollover_conflict_tamper_and_idempotent_run(self):
        # Seed Days 0..7 (T = index 5, T+1 = index 6, T+2 = index 7); leave T+3 (index 8) MISSING!
        days_12 = self.tdays[:12]
        d_t = days_12[5]
        d_t1 = days_12[6]
        d_t3 = days_12[8]
        d_t4 = days_12[9]
        d_t5 = days_12[10]
        d_ev = days_12[3]

        def custom_t(key: str, td: str, i: int, c_val: Decimal, t_val: Decimal | None = None):
            if t_val is None:
                # 000001.SH flat at 3000 so benchmark_return = 0 across horizons
                return _DEC("3000") if "000001.SH" in key else c_val
            if key == "SW_DEFENSE":
                # day4=104, day5(T)=110, day6(T+1)=121 (+10% -> buy hit!), day8(T+3)=115.5 (+5%), day10(T+5)=99 (-10% -> buy miss!)
                table = {4: _DEC("104"), 5: _DEC("110"), 6: _DEC("121"), 7: _DEC("118"), 8: _DEC("115.5"), 9: _DEC("105"), 10: _DEC("99")}
                return table.get(i, _DEC("100")), (_DEC("450") if i in (4, 5) else _DEC("300"))
            return c_val, t_val

        # First ingest up to index 7 (T+2); T+3 does not exist yet
        self._seed_market_days(days_12[:8], custom_fn=custom_t)
        with V2EventStore(self.e_db) as es:
            ing = es.ingest_candidates(
                v2_event_ingest.parse_events_json(
                    json.dumps(
                        [
                            {
                                "source_id": "wallstreetcn_lives",
                                "source_license": "public_feed",
                                "locator": "https://example.invalid/d-t",
                                "title": "军工重点订单获批实质利好落地",
                                "summary": "催化板块需求",
                                "published_at": f"{d_ev}T09:00:00+08:00",
                                "received_at": f"{d_ev}T01:00:00Z",
                                "date_precision": "exact_day",
                                "raw_time_span": d_ev,
                                "event_date": d_ev,
                                "impact_sectors": ["SW_DEFENSE"],
                                "impact_level": "high",
                                "subject": "军工订单",
                                "action": "获批",
                                "object_name": "国防军工",
                                "report_period": "2026Q4",
                            }
                        ],
                        ensure_ascii=False,
                    )
                )
            )
            ev_id = ing["touched_event_ids"][0]
            es.resolve_event(ev_id, final_status="confirmed", impact_level="high", effective_at=f"{d_ev}T01:30:00Z")

        r1 = {
            "today_events": [{"event_id": ev_id, "headline": "军工重要订单获批落地", "impact_summary": "放量突破", "affected_sectors": ["SW_DEFENSE"]}],
            "sector_candidates": [
                {
                    "sector_code": "SW_DEFENSE",
                    "proposed_level": "L1",
                    "supporting_event_ids": [ev_id],
                    "thesis": "超额显著且获批订单落地",
                    "trigger_condition": "量能保持",
                    "invalidation_condition": "跌破支撑",
                    "risk_note": "高位波动",
                }
            ],
        }
        r2 = {"verdicts": [{"sector_code": "SW_DEFENSE", "decision": "APPROVE", "counterargument": "关注估值", "risk_reason": "双证通过"}], "event_audit_notes": []}
        transport_calls = 0

        def tracking_transport(_req: dict):
            nonlocal transport_calls
            transport_calls += 1
            return _ds_envelope(r1 if transport_calls == 1 else r2)

        run_id = "s6-eval-track-001"
        res_t = v2_daily.run_daily_pipeline(
            market_db_path=self.m_db,
            event_db_path=self.e_db,
            calendar=self.cal,
            policy=self.policy_path,
            budget_db_path=self.b_db,
            output_dir=self.out_dir,
            trade_date=d_t,
            as_of_utc=f"{d_t}T08:30:00Z",
            run_id=run_id,
            advance_lifecycle=False,
            transport=tracking_transport,
        )
        self.assertEqual(transport_calls, 2)
        eval_path = Path(res_t["publication"]["eval_json_path"])
        eval_sha_orig = res_t["publication"]["eval_json_sha256"]

        # 1. Backfill as of T+1: T+1 filled (hit=True, +0.10), T+3 & T+5 remain pending, eval.json UNCHANGED!
        bf1 = v2_daily.backfill_eval_outcomes(
            event_db_path=self.e_db,
            market_db_path=self.m_db,
            calendar=self.cal,
            as_of_trade_date=d_t1,
        )
        self.assertEqual(bf1["horizons_filled"], 1)
        self.assertEqual(bf1["horizons_pending"], 2)
        self.assertEqual(eval_sha_orig, v2_daily._verify_file_bytes_sha(str(eval_path), eval_sha_orig, "eval_json") and eval_sha_orig)

        out_file = eval_path.parent / "eval_outcomes.json"
        card_key = f"{run_id}:SW_DEFENSE"
        doc1 = json.loads(out_file.read_text(encoding="utf-8"))
        self.assertEqual(doc1["card_outcomes"][card_key]["horizons"]["T+1"]["status"], "available")
        self.assertEqual(doc1["card_outcomes"][card_key]["horizons"]["T+1"]["sector_return"], "0.1")
        self.assertEqual(doc1["card_outcomes"][card_key]["horizons"]["T+1"]["excess_return"], "0.1")
        self.assertTrue(doc1["card_outcomes"][card_key]["horizons"]["T+1"]["directional_hit"])
        self.assertEqual(doc1["card_outcomes"][card_key]["horizons"]["T+3"]["status"], "pending")

        # 2. Re-running run_daily_pipeline with SAME run_id on d_t skips duplicate S4/S5 & runs backfill!
        res_replay = v2_daily.run_daily_pipeline(
            market_db_path=self.m_db,
            event_db_path=self.e_db,
            calendar=self.cal,
            policy=self.policy_path,
            budget_db_path=self.b_db,
            output_dir=self.out_dir,
            trade_date=d_t,
            as_of_utc=f"{d_t}T08:30:00Z",
            run_id=run_id,
            advance_lifecycle=False,
            transport=tracking_transport,
        )
        self.assertEqual(transport_calls, 2)  # Zero extra LLM calls!
        self.assertEqual(res_replay["publication"]["status"], "IDEMPOTENT_SKIPPED_ALREADY_COMMITTED")
        with self.assertRaisesRegex(Invalid, "run_id_trade_date_mismatch"):
            v2_daily.run_daily_pipeline(
                market_db_path=self.m_db,
                event_db_path=self.e_db,
                calendar=self.cal,
                policy=self.policy_path,
                budget_db_path=self.b_db,
                output_dir=self.out_dir,
                trade_date=d_t1,
                as_of_utc=f"{d_t1}T08:30:00Z",
                run_id=run_id,
                advance_lifecycle=True,
                transport=tracking_transport,
            )

        # 3. Missing T+3 even when T+4 & T+5 ARE present -> T+3 stays unavailable (NEVER rolls over to T+4!)
        # Ingest only d_t4 and d_t5 (skipping d_t3!)
        self._seed_market_days([d_t4, d_t5], custom_fn=lambda k, td, i, cv, tv=None: (_DEC("3000") if (tv is None and "000001.SH" in k) else cv) if tv is None else (_DEC("99") if (k == "SW_DEFENSE" and td == d_t5) else (_DEC("105") if (k == "SW_DEFENSE" and td == d_t4) else cv), _DEC("300")))
        bf_miss = v2_daily.backfill_eval_outcomes(
            event_db_path=self.e_db,
            market_db_path=self.m_db,
            calendar=self.cal,
            as_of_trade_date=d_t5,
        )
        doc2 = json.loads(out_file.read_text(encoding="utf-8"))
        self.assertEqual(doc2["card_outcomes"][card_key]["horizons"]["T+3"]["target_trade_date"], d_t3)
        self.assertEqual(doc2["card_outcomes"][card_key]["horizons"]["T+3"]["status"], "unavailable")
        self.assertEqual(doc2["card_outcomes"][card_key]["horizons"]["T+3"]["reason"], "missing_target_market_day")
        self.assertEqual(doc2["card_outcomes"][card_key]["horizons"]["T+5"]["status"], "available")
        self.assertFalse(doc2["card_outcomes"][card_key]["horizons"]["T+5"]["directional_hit"])  # -10% -> buy miss!
        bf_miss_repeat = v2_daily.backfill_eval_outcomes(
            event_db_path=self.e_db,
            market_db_path=self.m_db,
            calendar=self.cal,
            as_of_trade_date=d_t5,
        )
        self.assertEqual(bf_miss_repeat["outcomes_files_written"], 0)

        # 4. Later arrive of real d_t3 data promotes T+3 from unavailable -> available while preserving missing_history
        self._seed_market_days([d_t3], custom_fn=lambda k, td, i, cv, tv=None: (_DEC("3000") if (tv is None and "000001.SH" in k) else cv) if tv is None else (_DEC("115.5") if k == "SW_DEFENSE" else cv, _DEC("300")))
        bf_heal = v2_daily.backfill_eval_outcomes(
            event_db_path=self.e_db,
            market_db_path=self.m_db,
            calendar=self.cal,
            as_of_trade_date=d_t5,
        )
        self.assertEqual(bf_heal["horizons_filled"], 1)
        doc3 = json.loads(out_file.read_text(encoding="utf-8"))
        t3 = doc3["card_outcomes"][card_key]["horizons"]["T+3"]
        self.assertEqual(t3["status"], "available")
        self.assertEqual(t3["sector_return"], "0.05")
        self.assertEqual(t3["missing_history"], [{"observed_as_of": d_t5, "reason": "missing_target_market_day"}])

        # 5. Calendar omitting frozen target_date (d_t3) MUST fail instead of rolling forward to d_t4;
        # companion eval_outcomes.json tampering (target close / signoff / available fields) fails closed;
        # mutating already-filled T+1 S1 close triggers eval_outcome_conflict_existing_value!
        cal_omit_t3 = TradingCalendar(
            start_date=self.cal.start_date,
            end_date=self.cal.end_date,
            trading_days=frozenset(d for d in self.cal.trading_days if d != d_t3),
        )
        with self.assertRaisesRegex(Invalid, "backfill_calendar_target_mismatch"):
            v2_daily.backfill_eval_outcomes(
                event_db_path=self.e_db,
                market_db_path=self.m_db,
                calendar=cal_omit_t3,
                as_of_trade_date=d_t5,
            )

        orig_out_bytes = out_file.read_bytes()
        try:
            bad_close = json.loads(orig_out_bytes.decode("utf-8"))
            bad_close["card_outcomes"][card_key]["horizons"]["T+1"]["target_sector_close"] = "999"
            out_file.write_text(json.dumps(bad_close, ensure_ascii=False), encoding="utf-8")
            with self.assertRaisesRegex(Invalid, "eval_outcome_conflict_existing_value"):
                v2_daily.backfill_eval_outcomes(
                    event_db_path=self.e_db,
                    market_db_path=self.m_db,
                    calendar=self.cal,
                    as_of_trade_date=d_t5,
                )

            bad_sig = json.loads(orig_out_bytes.decode("utf-8"))
            bad_sig["human_signoff"] = {"status": "approved", "verdict": "approved", "reviewer": "", "signed_at": None}
            out_file.write_text(json.dumps(bad_sig, ensure_ascii=False), encoding="utf-8")
            with self.assertRaisesRegex(Invalid, "eval_outcomes_invalid_signoff"):
                v2_daily.summarize_stage6_readiness(event_db_path=self.e_db, calendar=self.cal)

            bad_avail = json.loads(orig_out_bytes.decode("utf-8"))
            bad_avail["card_outcomes"][card_key]["horizons"]["T+1"]["sector_return"] = None
            out_file.write_text(json.dumps(bad_avail, ensure_ascii=False), encoding="utf-8")
            with self.assertRaisesRegex(Invalid, "eval_outcomes_invalid_available"):
                v2_daily.summarize_stage6_readiness(event_db_path=self.e_db, calendar=self.cal)
        finally:
            out_file.write_bytes(orig_out_bytes)

        with V2MarketStore(self.m_db) as ms:
            ms.db.execute("BEGIN IMMEDIATE")
            ms.db.execute("UPDATE v2_sector_daily SET close = '132' WHERE trade_date = ? AND sector_code = 'SW_DEFENSE'", (d_t1,))
            ms.db.execute("COMMIT")
        with self.assertRaisesRegex(Invalid, "eval_outcome_conflict_existing_value"):
            v2_daily.backfill_eval_outcomes(
                event_db_path=self.e_db,
                market_db_path=self.m_db,
                calendar=self.cal,
                as_of_trade_date=d_t5,
            )

        # 6. Wrong expected_thresholds_sha256 rejected & tampered eval.json rejected
        with self.assertRaisesRegex(Invalid, "frozen_thresholds_sha256_mismatch"):
            v2_daily.backfill_eval_outcomes(
                event_db_path=self.e_db,
                market_db_path=self.m_db,
                calendar=self.cal,
                as_of_trade_date=d_t5,
                expected_thresholds_sha256="deadbeef",
            )
        eval_path.write_text(eval_path.read_text(encoding="utf-8") + " ", encoding="utf-8")
        with self.assertRaisesRegex(Invalid, "eval_snapshot_tampered:eval_json_sha256_mismatch"):
            v2_daily.backfill_eval_outcomes(
                event_db_path=self.e_db,
                market_db_path=self.m_db,
                calendar=self.cal,
                as_of_trade_date=d_t5,
            )

    def test_stage6_signoff_denominators_cli_ci_guard_and_v1_untouched(self):
        days_10 = self.tdays[:10]
        self._seed_market_days(days_10)
        d6, d7, d8 = days_10[6], days_10[7], days_10[8]

        # Seed a clean event & confirm pre-window
        d_ev = days_10[3]
        with V2EventStore(self.e_db) as es:
            ing = es.ingest_candidates(
                v2_event_ingest.parse_events_json(
                    json.dumps(
                        [
                            {
                                "source_id": "wallstreetcn_lives",
                                "source_license": "public_feed",
                                "locator": "https://example.invalid/s6-sig",
                                "title": "航空产业政策实质利好出台",
                                "summary": "行业催化验证",
                                "published_at": f"{d_ev}T09:00:00+08:00",
                                "received_at": f"{d_ev}T01:00:00Z",
                                "date_precision": "exact_day",
                                "raw_time_span": d_ev,
                                "event_date": d_ev,
                                "impact_sectors": ["SW_DEFENSE"],
                                "impact_level": "high",
                                "subject": "航空政策",
                                "action": "出台",
                                "object_name": "国防军工",
                                "report_period": "2026Q4",
                            }
                        ],
                        ensure_ascii=False,
                    )
                )
            )
            ev_id = ing["touched_event_ids"][0]
            es.resolve_event(ev_id, final_status="confirmed", impact_level="high", effective_at=f"{d_ev}T01:30:00Z")

        # 1. Offline CLI end-to-end across `run` -> `backfill` -> `signoff` -> `summary`
        fix_path = self.tmp_dir / "s6_fixture.json"
        fix_path.write_text(
            json.dumps(
                {
                    "responses": [
                        {
                            "status": 200,
                            "body": {
                                "id": "fx1",
                                "choices": [{"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": json.dumps({"today_events": [], "sector_candidates": []}, ensure_ascii=False)}}],
                                "usage": {"prompt_tokens": 100, "completion_tokens": 50, "total_tokens": 150},
                            },
                        },
                        {
                            "status": 200,
                            "body": {
                                "id": "fx2",
                                "choices": [{"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": json.dumps({"verdicts": [], "event_audit_notes": []}, ensure_ascii=False)}}],
                                "usage": {"prompt_tokens": 100, "completion_tokens": 50, "total_tokens": 150},
                            },
                        },
                    ]
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        buf_run = io.StringIO()
        with redirect_stdout(buf_run):
            rc = v2_daily.main(
                [
                    "run",
                    "--market-db", str(self.m_db),
                    "--event-db", str(self.e_db),
                    "--calendar", str(self.cal_path),
                    "--policy-json", str(self.policy_path),
                    "--budget-db", str(self.b_db),
                    "--output-dir", str(self.out_dir),
                    "--trade-date", d6,
                    "--as-of-utc", f"{d6}T08:30:00Z",
                    "--run-id", "cli-s6-day6",
                    "--offline-fixture", str(fix_path),
                    "--json",
                ]
            )
        self.assertEqual(rc, 0)
        run_out = json.loads(buf_run.getvalue())
        self.assertEqual(run_out["publication"]["status"], "COMMITTED")

        # Signoff & summary via CLI: offline runs NEVER qualify v2_closeout_ready!
        buf_so = io.StringIO()
        with redirect_stdout(buf_so):
            rc_so = v2_daily.main(
                [
                    "signoff",
                    "--event-db", str(self.e_db),
                    "--run-id", "cli-s6-day6",
                    "--verdict", "rejected",
                    "--reviewer", "operator",
                    "--notes", "data review only, not counted as directional miss",
                    "--json",
                ]
            )
        self.assertEqual(rc_so, 0)

        buf_sum = io.StringIO()
        with redirect_stdout(buf_sum):
            rc_sum = v2_daily.main(
                [
                    "summary",
                    "--event-db", str(self.e_db),
                    "--calendar", str(self.cal_path),
                    "--json",
                ]
            )
        self.assertEqual(rc_sum, 0)
        sum_offline = json.loads(buf_sum.getvalue())
        self.assertFalse(sum_offline["v2_closeout_ready"])
        self.assertEqual(sum_offline["live_runs"], 0)
        self.assertEqual(sum_offline["signed_rejected_runs"], 1)
        self.assertEqual(sum_offline["zero_card_runs"], 1)
        self.assertIsNone(sum_offline["horizon_stats"]["T+1"]["hit_rate"])
        self.assertEqual(sum_offline["live_horizon_stats"]["T+1"]["total_cards"], 0)

        # 2. CI runtime blocks live --allow-network inside v2_daily (both CLI default & Python injected transport),
        # and summary rejects stale expected_thresholds_sha256 pins!
        with self.assertRaisesRegex(Invalid, "frozen_thresholds_sha256_mismatch"):
            v2_daily.summarize_stage6_readiness(
                event_db_path=self.e_db,
                calendar=self.cal,
                expected_thresholds_sha256="deadbeef",
            )
        with patch.dict(os.environ, {"CI": "true"}, clear=False):
            with self.assertRaisesRegex(Invalid, "ci_runtime_forbidden"):
                v2_daily.run_daily_pipeline(
                    market_db_path=self.m_db,
                    event_db_path=self.e_db,
                    calendar=self.cal,
                    policy=self.policy_path,
                    budget_db_path=self.b_db,
                    output_dir=self.out_dir,
                    trade_date=d7,
                    as_of_utc=f"{d7}T08:30:00Z",
                    run_id="py-s6-ci-block",
                    allow_network=True,
                    advance_lifecycle=False,
                    transport=lambda _r: _ds_envelope({}),
                )
            buf_err = io.StringIO()
            with redirect_stdout(buf_err):
                rc_ci = v2_daily.main(
                    [
                        "run",
                        "--market-db", str(self.m_db),
                        "--event-db", str(self.e_db),
                        "--calendar", str(self.cal_path),
                        "--policy-json", str(self.policy_path),
                        "--budget-db", str(self.b_db),
                        "--output-dir", str(self.out_dir),
                        "--trade-date", d7,
                        "--as-of-utc", f"{d7}T08:30:00Z",
                        "--run-id", "cli-s6-ci-block",
                        "--allow-network",
                        "--json",
                    ]
                )
            self.assertEqual(rc_ci, 1)
            self.assertEqual(json.loads(buf_err.getvalue())["error"], "ci_runtime_forbidden")

        # 3. Simulate 3 consecutive official_https runs with L3 + buy cards and signoff -> verifies window_gaps & v2_closeout_ready
        # Also verify missing gap day on d7 breaks streak cleanly when we plant runs on d6, d8, d9, d10!
        fresh_edb = self.tmp_dir / "live_sim_events.sqlite3"
        fresh_mdb = self.tmp_dir / "live_sim_market.sqlite3"
        orig_mdb, orig_edb = self.m_db, self.e_db
        self.m_db, self.e_db = fresh_mdb, fresh_edb
        try:
            def custom_live(key: str, td: str, i: int, c_val: Decimal, t_val: Decimal | None = None):
                if t_val is None:
                    return _DEC("3000") if "000001.SH" in key else c_val
                if key == "SW_DEFENSE":
                    c_use = _DEC("100") + _DEC(i * 3)
                    return c_use, (_DEC("450") + _DEC(i * 150)) if i >= 4 else _DEC("300")
                return c_val, t_val

            self._seed_market_days(days_10, custom_fn=custom_live)
            with V2EventStore(self.e_db) as es:
                ing2 = es.ingest_candidates(
                    v2_event_ingest.parse_events_json(
                        json.dumps(
                            [
                                {
                                    "source_id": "wallstreetcn_lives",
                                    "source_license": "public_feed",
                                    "locator": "https://example.invalid/live-sim",
                                    "title": "军工重大突破获批实质利好",
                                    "summary": "持续兑现",
                                    "published_at": f"{days_10[3]}T09:00:00+08:00",
                                    "received_at": f"{days_10[3]}T01:00:00Z",
                                    "date_precision": "exact_day",
                                    "raw_time_span": days_10[3],
                                    "event_date": days_10[3],
                                    "impact_sectors": ["SW_DEFENSE"],
                                    "impact_level": "high",
                                    "subject": "军工突破",
                                    "action": "获批",
                                    "object_name": "国防军工",
                                    "report_period": "2026Q4",
                                },
                                {
                                    "source_id": "eastmoney_fast_news",
                                    "source_license": "public_feed",
                                    "locator": "https://example.invalid/live-sim-2",
                                    "title": "航空发动机重点型号获批实质利好",
                                    "summary": "订单批量落地",
                                    "published_at": f"{days_10[6]}T09:00:00+08:00",
                                    "received_at": f"{days_10[6]}T01:00:00Z",
                                    "date_precision": "exact_day",
                                    "raw_time_span": days_10[6],
                                    "event_date": days_10[6],
                                    "impact_sectors": ["SW_DEFENSE"],
                                    "impact_level": "high",
                                    "subject": "航发交付",
                                    "action": "定型",
                                    "object_name": "国防军工",
                                    "report_period": "2026Q4",
                                },
                            ],
                            ensure_ascii=False,
                        )
                    )
                )
                live_ev_id, live_ev_id_2 = ing2["touched_event_ids"]
                es.resolve_event(live_ev_id, final_status="confirmed", impact_level="high", effective_at=f"{days_10[3]}T01:30:00Z")
                es.resolve_event(live_ev_id_2, final_status="confirmed", impact_level="high", effective_at=f"{days_10[6]}T01:20:00Z")

            from market_intelligence import v2_review

            for idx_d, td_run in enumerate((days_10[5], days_10[7], days_10[8], days_10[9])):
                # Plant runs on idx 5, (gap at 6!), then consecutive 7, 8, 9 (3 consecutive days!)
                q_live = [
                    _ds_envelope(
                        {
                            "today_events": [],
                            "sector_candidates": [
                                {
                                    "sector_code": "SW_DEFENSE",
                                    "proposed_level": "L1" if idx_d > 0 else "L3",
                                    "supporting_event_ids": [live_ev_id if idx_d == 0 else live_ev_id_2],
                                    "thesis": "双证顺畅",
                                    "trigger_condition": "量能延续",
                                    "invalidation_condition": "放量破位",
                                    "risk_note": "高位关注",
                                }
                            ],
                        }
                    ),
                    _ds_envelope(
                        {
                            "verdicts": [
                                {
                                    "sector_code": "SW_DEFENSE",
                                    "decision": "APPROVE",
                                    "counterargument": "留意分化",
                                    "risk_reason": "风控认可",
                                }
                            ],
                            "event_audit_notes": [],
                        }
                    ),
                ]
                s4 = v2_review.run_stage4_pipeline(
                    market_db_path=self.m_db,
                    event_db_path=self.e_db,
                    calendar=self.cal,
                    policy=self.policy_path,
                    budget_db_path=self.tmp_dir / f"live_sim_budget_{idx_d}.sqlite3",
                    trade_date=td_run,
                    as_of_utc=f"{td_run}T08:30:00Z",
                    run_id=f"live-sim-{td_run}",
                    transport=lambda _r, qq=q_live: qq.pop(0),
                )
                s4["transport_mode"] = "official_https"
                v2_brief_store.publish_stage5_brief(
                    stage4_report=s4,
                    market_db_path=self.m_db,
                    event_db_path=self.e_db,
                    calendar=self.cal,
                    output_dir=self.out_dir,
                )
                v2_daily.record_human_signoff(
                    event_db_path=self.e_db,
                    run_id=f"live-sim-{td_run}",
                    verdict="approved",
                    reviewer="operator",
                    signed_at=f"{td_run}T09:00:00Z",
                )

            # Older day-5 T+1 maturation CANNOT satisfy unmatured [7,8,9] window -> must stay False until [7,8] mature!
            v2_daily.backfill_eval_outcomes(
                event_db_path=self.e_db,
                market_db_path=self.m_db,
                calendar=self.cal,
                as_of_trade_date=days_10[6],
            )
            sum_pre_mature = v2_daily.summarize_stage6_readiness(
                event_db_path=self.e_db,
                calendar=self.cal,
                required_consecutive_live_days=3,
            )
            self.assertFalse(sum_pre_mature["v2_closeout_ready"])

            v2_daily.backfill_eval_outcomes(
                event_db_path=self.e_db,
                market_db_path=self.m_db,
                calendar=self.cal,
                as_of_trade_date=days_10[9],
            )
            sum_live = v2_daily.summarize_stage6_readiness(
                event_db_path=self.e_db,
                calendar=self.cal,
                required_consecutive_live_days=3,
            )
            self.assertEqual(sum_live["window_gaps"], [days_10[6]])
            self.assertEqual(sum_live["max_consecutive_live_days"], 3)
            self.assertEqual(sum_live["latest_consecutive_live_days"], 3)
            # Day 5 card was L3 (excluded from directional denominator!); Day 7 & Day 8 T+1 matured as buy hits; Day 9 is pending
            t1_stats = sum_live["horizon_stats"]["T+1"]
            self.assertEqual(t1_stats["l3_observe_excluded"], 1)
            self.assertEqual(t1_stats["eligible_directional_denominator"], 2)
            self.assertEqual(t1_stats["directional_hits"], 2)
            self.assertEqual(t1_stats["hit_rate"], "1.0000")
            self.assertEqual(t1_stats["pending"], 1)
            self.assertEqual(sum_live["live_horizon_stats"]["T+1"]["hit_rate"], "1.0000")
            self.assertTrue(sum_live["v2_closeout_ready"])
        finally:
            self.m_db, self.e_db = orig_mdb, orig_edb

        # Legacy V1 research.safe_text untouched
        with self.assertRaisesRegex(Invalid, "instruction or executable text forbidden"):
            research.safe_text("建议买入", "claim")


if __name__ == "__main__":
    unittest.main()
