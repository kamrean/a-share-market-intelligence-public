"""Offline P0/P1 negative, crash-recovery, v1->v2 migration, and CLI tests for V2 Stage 5."""

from __future__ import annotations

from contextlib import closing, redirect_stdout
from datetime import date, timedelta
from decimal import Decimal
import io
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from market_intelligence import (
    research,
    v2_brief,
    v2_brief_guard,
    v2_brief_store,
    v2_contracts,
    v2_event_ingest,
    v2_event_store,
    v2_market_ingest,
    v2_review,
    v2_stage3_snapshot,
)
from market_intelligence.models import Invalid, digest
from market_intelligence.v2_event_store import TradingCalendar, V2EventStore
from market_intelligence.v2_market_store import V2MarketStore

_DEC = Decimal
ROOT = Path(__file__).resolve().parents[2]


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


def _ds_envelope(content_obj: dict, *, finish_reason: str = "stop") -> tuple[int, dict, bytes]:
    env = {
        "id": "chatcmpl-s5-test",
        "choices": [
            {
                "index": 0,
                "finish_reason": finish_reason,
                "message": {"role": "assistant", "content": json.dumps(content_obj, ensure_ascii=False)},
            }
        ],
        "usage": {"prompt_tokens": 500, "completion_tokens": 200, "total_tokens": 700},
    }
    return 200, {}, json.dumps(env, ensure_ascii=False).encode("utf-8")


class V2BriefStage5Test(unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.temp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self.temp.name).resolve()
        self.out_dir = self.tmp_dir / "stage5_output"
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
        self.days_15 = [d for d in sorted(self.cal.trading_days) if "2026-11-10" <= d <= "2026-12-10"][:15]
        assert len(self.days_15) == 15
        self.trade_date = self.days_15[-1]
        self.as_of_utc = f"{self.trade_date}T08:30:00Z"

        self.m_db = self.tmp_dir / "s5_market.sqlite3"
        self.e_db = self.tmp_dir / "s5_events.sqlite3"
        self.b_db = self.tmp_dir / "s5_budget.sqlite3"
        self._seed_market(partial_today=False)
        self.event_ids = self._seed_events()

    def tearDown(self):
        self.temp.cleanup()
        super().tearDown()

    def _seed_market(self, *, partial_today: bool) -> None:
        tax = v2_contracts.load_v2_taxonomy()
        with V2MarketStore(self.m_db, taxonomy=tax) as m_store:
            prev_sec: dict[str, Decimal] = {}
            for i, td in enumerate(self.days_15):
                benches = []
                for sym, base_close in (("000001.SH", "3300"), ("399001.SZ", "10500"), ("399006.SZ", "2200")):
                    b_c = _DEC(base_close) + (_DEC(i) if sym != "399006.SZ" else _DEC(i * 2))
                    benches.append(
                        {
                            "trade_date": td,
                            "symbol": sym,
                            "close": str(b_c),
                            "prev_close": str(b_c),
                            "pct_change": "0",
                            "turnover": None,
                            "turnover_unit": None,
                            "volume": None,
                            "volume_unit": None,
                        }
                    )
                secs = []
                active_sectors = tax.sectors[:3] if (partial_today and i == 14) else tax.sectors
                for entry in active_sectors:
                    sc = entry.sector_code
                    if sc == "SW_DEFENSE":
                        c_sec = _DEC("100") if i < 13 else {13: _DEC("104"), 14: _DEC("110")}[i]
                        t_sec = _DEC("450") if i >= 13 else _DEC("300")
                    elif sc == "SW_COAL":
                        c_sec = _DEC("100") if i < 13 else {13: _DEC("96"), 14: _DEC("90")}[i]
                        t_sec = _DEC("450") if i >= 13 else _DEC("300")
                    elif sc == "SW_UTILITIES":
                        c_sec = _DEC("100") if i < 14 else _DEC("112")
                        t_sec = _DEC("450") if i == 14 else _DEC("300")
                    else:
                        c_sec = _DEC("100")
                        t_sec = _DEC("300")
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
                                "turnover": "12000" if i < 14 else "15000",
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
                assert m_store.ingest_batch(batch)["status"] == "ACCEPTED"

    def _seed_events(self) -> dict[str, str]:
        d12 = self.days_15[12]
        d13 = self.days_15[13]
        d_rem_a = (date.fromisoformat(self.trade_date) + timedelta(days=5)).isoformat()
        d_rem_b = (date.fromisoformat(self.trade_date) + timedelta(days=8)).isoformat()
        with V2EventStore(self.e_db) as e_store:
            cands = v2_event_ingest.parse_events_json(
                json.dumps(
                    [
                        {
                            "source_id": "wallstreetcn_lives",
                            "source_license": "public_feed",
                            "locator": "https://example.invalid/w1",
                            "title": "军工重大突破获批实质利好批量交付超预期",
                            "summary": "核心装备批量交付获批推动需求超预期",
                            "published_at": f"{d12}T10:00:00+08:00",
                            "received_at": f"{d12}T02:30:00Z",
                            "date_precision": "exact_day",
                            "raw_time_span": d12,
                            "event_date": d12,
                            "impact_sectors": ["SW_DEFENSE"],
                            "impact_level": "high",
                            "subject": "军工交付",
                            "action": "获批",
                            "object_name": "国防军工",
                            "report_period": "2026Q4",
                        },
                        {
                            "source_id": "eastmoney_fast_news",
                            "source_license": "public_feed",
                            "locator": "https://example.invalid/e1",
                            "title": "煤炭需求大幅下滑业绩预减低于预期引发利空分歧",
                            "summary": "煤价与下游需求弱于预期构成利空",
                            "published_at": f"{d12}T10:00:00+08:00",
                            "received_at": f"{d12}T02:30:00Z",
                            "date_precision": "exact_day",
                            "raw_time_span": d12,
                            "event_date": d12,
                            "impact_sectors": ["SW_COAL"],
                            "impact_level": "medium",
                            "subject": "煤炭需求",
                            "action": "下滑",
                            "object_name": "煤炭",
                            "report_period": "2026Q4",
                        },
                        {
                            "source_id": "sina_7x24_finance",
                            "source_license": "public_feed",
                            "locator": "https://example.invalid/s1",
                            "title": "美联储议息会议预计下周召开",
                            "summary": "核实利率路径与流动性指引变化",
                            "published_at": f"{d13}T09:00:00+08:00",
                            "received_at": f"{d13}T01:30:00Z",
                            "date_precision": "exact_day",
                            "raw_time_span": d_rem_a,
                            "event_date": d_rem_a,
                            "impact_sectors": ["SW_ELECTRONICS"],
                            "impact_level": "high",
                            "subject": "美联储",
                            "action": "议息会议",
                            "object_name": "利率决议",
                            "report_period": d_rem_a,
                        },
                        {
                            "source_id": "cninfo_disclosure",
                            "source_license": "public_disclosure",
                            "locator": "https://example.invalid/c1",
                            "title": "行业标准发布会将在月底举行",
                            "summary": "跟踪行业规范配套细则推进",
                            "published_at": f"{d13}T11:00:00+08:00",
                            "received_at": f"{d13}T03:30:00Z",
                            "date_precision": "exact_day",
                            "raw_time_span": d_rem_b,
                            "event_date": d_rem_b,
                            "impact_sectors": ["SW_COMPUTER"],
                            "impact_level": "medium",
                            "subject": "行业协会",
                            "action": "举办发布会",
                            "object_name": "算力标准",
                            "report_period": d_rem_b,
                        },
                    ],
                    ensure_ascii=False,
                )
            )
            ing = e_store.ingest_candidates(cands)
            ev_def, ev_coal, ev_rem_a, ev_rem_b = ing["touched_event_ids"]
            e_store.resolve_event(
                ev_def,
                final_status="confirmed",
                impact_level="high",
                note="direction=bullish",
                effective_at=f"{d12}T03:00:00Z",
            )
            e_store.resolve_event(
                ev_coal,
                final_status="confirmed",
                impact_level="medium",
                note="direction=bearish",
                effective_at=f"{d12}T03:00:00Z",
            )
        return {
            "defense": ev_def,
            "coal": ev_coal,
            "rem_a": ev_rem_a,
            "rem_b": ev_rem_b,
        }

    def _run_stage4(
        self,
        *,
        run_id: str,
        policy_allow: bool = True,
        r1_override: dict | None = None,
        r2_override: dict | None = None,
    ) -> dict:
        r1_default = {
            "today_events": [
                {
                    "event_id": self.event_ids["defense"],
                    "headline": "国防军工重要装备批量交付落地",
                    "impact_summary": "催化板块需求加速兑现",
                    "affected_sectors": ["SW_DEFENSE"],
                }
            ],
            "sector_candidates": [
                {
                    "sector_code": "SW_DEFENSE",
                    "proposed_level": "L1",
                    "supporting_event_ids": [self.event_ids["defense"]],
                    "thesis": "超额收益与放量形态匹配，且重要交付催化同向",
                    "trigger_condition": "量能保持在均额之上延续",
                    "invalidation_condition": "若放量跌破近五日支撑则观察",
                    "risk_note": "留意短期高位波动",
                },
                {
                    "sector_code": "SW_COAL",
                    "proposed_level": "L4",
                    "supporting_event_ids": [self.event_ids["coal"]],
                    "thesis": "放量破位下跌且盈利预期低于一致预期",
                    "trigger_condition": "若继续放量下破则保持回避",
                    "invalidation_condition": "止跌缩量企稳后转为观察",
                    "risk_note": "商品价格反弹或扰动节奏",
                },
            ],
        }
        r2_default = {
            "verdicts": [
                {
                    "sector_code": "SW_DEFENSE",
                    "decision": "APPROVE",
                    "counterargument": "需警惕事件兑现后的获利了结回吐",
                    "risk_reason": "证据链与量价状态一致",
                },
                {
                    "sector_code": "SW_COAL",
                    "decision": "APPROVE",
                    "counterargument": "高股息防御属性可能阶段性托底",
                    "risk_reason": "确认维持卖出与回避倾向",
                },
            ],
            "event_audit_notes": [],
        }
        queue = [
            _ds_envelope(r1_override if r1_override is not None else r1_default),
            _ds_envelope(r2_override if r2_override is not None else r2_default)
            if r2_override is None or not isinstance(r2_override, tuple)
            else r2_override,
        ]

        def transport(_req: dict) -> tuple[int, dict, bytes]:
            return queue.pop(0)

        return v2_review.run_stage4_pipeline(
            market_db_path=self.m_db,
            event_db_path=self.e_db,
            calendar=self.cal,
            policy=_build_policy(allow_all=policy_allow),
            budget_db_path=self.b_db,
            trade_date=self.trade_date,
            as_of_utc=self.as_of_utc,
            run_id=run_id,
            transport=transport,
        )

    def test_p0_1_and_2_shared_template_normal_vs_observe_modes_and_partial_coverage(self):
        # 1. Normal 2-card run (L1 + L4 with non-holder sell semantics, unnumbered 5 blocks)
        s4_norm = self._run_stage4(run_id="s5-norm-001")
        pub = v2_brief_store.publish_stage5_brief(
            stage4_report=s4_norm,
            market_db_path=self.m_db,
            event_db_path=self.e_db,
            calendar=self.cal,
            output_dir=self.out_dir,
        )
        self.assertEqual(pub["status"], "COMMITTED")
        md_text = Path(pub["markdown_path"]).read_text(encoding="utf-8")
        self.assertIn(f"# 盘后实盘研究简报 · {self.trade_date}", md_text)
        for heading in (
            "## 大盘数据",
            "## 今日重要事件",
            "## 板块数据",
            "## Top 3 板块研判与分级建议",
            "## 即将发生的重大事件",
        ):
            self.assertIn(heading, md_text)
        for numbered in ("## 1.", "## 2.", "## 3.", "## 4.", "## 5."):
            self.assertNotIn(numbered, md_text)
        self.assertIn("000001.SH", md_text)
        self.assertIn("全市场申万一级行业涨幅榜与成交概览", md_text)
        self.assertIn("15000.00 亿元", md_text)
        self.assertIn("+12.00%", md_text)
        self.assertIn("全市场成交占比 3.00%", md_text)
        self.assertIn("【L1 强买入倾向｜国防军工】", md_text)
        self.assertIn("【L4 卖出/回避倾向｜煤炭】", md_text)
        self.assertIn("持仓减持参考，空仓严格回避不抄底", md_text)
        self.assertNotIn("公用事业", md_text.split("## Top 3 板块研判与分级建议")[1].split("## 即将发生的重大事件")[0])
        self.assertNotIn("s5-norm-001", md_text)
        self.assertNotIn("wallstreetcn_lives", md_text)
        self.assertNotIn("local_daily_table", md_text)

        # 2. All 3 *_observe_only modes + zero-card normal run share identical unnumbered layout
        local_obs = self._run_stage4(run_id="s5-obs-local", policy_allow=False)
        risk_absent = self._run_stage4(
            run_id="s5-obs-risk",
            r2_override=(500, {}, b"{}"),
        )
        budget_blocked = dict(local_obs)
        budget_blocked["run_id"] = "s5-obs-budget"
        budget_blocked["execution_mode"] = "budget_blocked_observe_only"

        for rep, expect_today_block in (
            (local_obs, False),
            (risk_absent, True),
            (budget_blocked, False),
        ):
            proj = v2_brief.build_stage5_projection(
                stage4_report=rep,
                market_db_path=self.m_db,
                event_db_path=self.e_db,
                calendar=self.cal,
            )
            rendered = v2_brief.render_stage5_brief(proj)
            obs_md = rendered["markdown_text"]
            if expect_today_block:
                self.assertIn("## 今日重要事件", obs_md)
            else:
                self.assertNotIn("## 今日重要事件", obs_md)
            self.assertIn("## 大盘数据", obs_md)
            self.assertIn("## 板块数据", obs_md)
            self.assertIn("## Top 3 板块研判与分级建议", obs_md)
            self.assertIn("今日仅作 L3 观察", obs_md)
            self.assertIn("无获批方向信号", obs_md)
            self.assertTrue(v2_brief_guard.validate_brief_markdown(obs_md, sections=rendered["sections"])["passed"])

        # Reject forged observe payload smuggling cards
        tampered_obs = dict(local_obs)
        tampered_obs["approved_cards"] = s4_norm["approved_cards"][:1]
        with self.assertRaisesRegex(Invalid, "stage5_invalid_cards_in_mode"):
            v2_brief.build_stage5_projection(
                stage4_report=tampered_obs,
                market_db_path=self.m_db,
                event_db_path=self.e_db,
                calendar=self.cal,
            )

        # 3. Missing today's panel (low-coverage S1 rejection) AND partial valid coverage (<0.85)
        partial_mdb = self.tmp_dir / "partial_market.sqlite3"
        orig_mdb = self.m_db
        self.m_db = partial_mdb
        try:
            self._seed_market(partial_today=False)
            # Mark 10 sectors invalid in active today's batch so valid coverage = 21/31 < 0.85
            with V2MarketStore(self.m_db) as ms:
                ms.db.execute("BEGIN IMMEDIATE")
                ms.db.execute(
                    """
                    UPDATE v2_sector_daily
                    SET is_valid_for_coverage = 0
                    WHERE batch_id = (
                        SELECT batch_id FROM v2_market_batches WHERE trade_date = ? AND is_active = 1
                    )
                    AND sector_code IN (
                        'SW_AGRI','SW_CHEM','SW_STEEL','SW_METALS','SW_ELECTRONICS',
                        'SW_APPLIANCE','SW_FOOD','SW_TEXTILE','SW_LIGHT','SW_PHARMA'
                    )
                    """,
                    (self.trade_date,),
                )
                ms.db.execute(
                    """
                    UPDATE v2_market_batches
                    SET valid_sector_count = 21, coverage_ratio = '0.677419'
                    WHERE trade_date = ? AND is_active = 1
                    """,
                    (self.trade_date,),
                )
                ms.db.execute("COMMIT")
            s4_part = self._run_stage4(run_id="s5-part-001", policy_allow=False)
            proj_part = v2_brief.build_stage5_projection(
                stage4_report=s4_part,
                market_db_path=self.m_db,
                event_db_path=self.e_db,
                calendar=self.cal,
            )
            part_md = v2_brief.render_stage5_brief(proj_part)["markdown_text"]
            self.assertIn("局部观察范围", part_md)
            self.assertIn("不代表全市场涨幅榜", part_md)
        finally:
            self.m_db = orig_mdb

    def test_p0_2_retitled_landed_event_dedup_and_p0_1_same_batch_numeric_mismatch(self):
        # Land rem_a in today_events even though it is also a future due reminder;
        # rename headline vs S2 stored title to prove dedup uses stable event_id / canonical_key!
        rem_a_id = self.event_ids["rem_a"]
        s4_retitled = self._run_stage4(
            run_id="s5-landed-dedup",
            r1_override={
                "today_events": [
                    {
                        "event_id": rem_a_id,
                        "headline": "货币政策预期提前发酵引起关注",
                        "impact_summary": "已在今日重点跟踪，不重复提醒",
                        "affected_sectors": ["SW_ELECTRONICS"],
                    }
                ],
                "sector_candidates": [],
            },
            r2_override={"verdicts": [], "event_audit_notes": []},
        )
        # Verify S4 didn't reject known visible event and check projection
        pub = v2_brief_store.publish_stage5_brief(
            stage4_report=s4_retitled,
            market_db_path=self.m_db,
            event_db_path=self.e_db,
            calendar=self.cal,
            output_dir=self.out_dir,
        )
        md = Path(pub["markdown_path"]).read_text(encoding="utf-8")
        self.assertIn("## 今日重要事件", md)
        self.assertIn("货币政策预期提前发酵", md)
        acked_ids = [a["event_id"] for a in pub["acked_reminders"]]
        self.assertNotIn(rem_a_id, acked_ids)
        self.assertIn(self.event_ids["rem_b"], acked_ids)
        self.assertIn(rem_a_id, pub["referenced_event_ids"])

        # P0-1 Same-batch mutation guard: mutate today's sector close AFTER Stage 4 (same dates, so S3 input_digest unchanged!)
        s4_before = self._run_stage4(run_id="s5-batch-check")
        tax = v2_contracts.load_v2_taxonomy()
        revised_sectors = []
        for entry in tax.sectors:
            sc = entry.sector_code
            revised_sectors.append(
                {
                    "trade_date": self.trade_date,
                    "sector": sc,
                    "close": "125" if sc == "SW_ELECTRONICS" else "100",
                    "pct_change": "5.0" if sc == "SW_ELECTRONICS" else "0",
                    "turnover": "400",
                    "turnover_unit": "亿元",
                    "volume": None,
                    "volume_unit": None,
                }
            )
        revised_batch = v2_market_ingest.parse_market_json(
            json.dumps(
                {
                    "run_id": "post-s4-revision",
                    "source_id": "local_daily_table",
                    "source_license": "personal_local_table",
                    "requested_date": self.trade_date,
                    "received_at": f"{self.trade_date}T08:25:00Z",
                    "taxonomy_version": tax.taxonomy_version,
                    "market_summary": {
                        "trade_date": self.trade_date,
                        "market_scope": "A_SHARE_ALL",
                        "turnover": "16000",
                        "turnover_unit": "亿元",
                        "volume": None,
                        "volume_unit": None,
                    },
                    "benchmarks": [
                        {
                            "trade_date": self.trade_date,
                            "symbol": sym,
                            "close": "3350",
                            "prev_close": "3350",
                            "pct_change": "0",
                            "turnover": None,
                            "turnover_unit": None,
                            "volume": None,
                            "volume_unit": None,
                        }
                        for sym in tax.required_benchmarks
                    ],
                    "sectors": revised_sectors,
                },
                ensure_ascii=False,
            )
        )
        with V2MarketStore(self.m_db, taxonomy=tax) as m_store:
            res_rev = m_store.ingest_batch(revised_batch)
            self.assertEqual(res_rev["status"], "ACCEPTED")

        with self.assertRaisesRegex(Invalid, "stage5_batch_mismatch:sector_adjudications_changed"):
            v2_brief_store.publish_stage5_brief(
                stage4_report=s4_before,
                market_db_path=self.m_db,
                event_db_path=self.e_db,
                calendar=self.cal,
                output_dir=self.out_dir,
            )

    def test_p0_3_context_aware_zero_source_guard_and_fail_closed_zero_ack(self):
        # Allowed subjects with frozen benchmarks
        allowed_samples = (
            "美联储议息维持政策定力，上证指数（000001.SH）与创业板指（399006.SZ）分化显著。",
            "港股科技上涨带动板块活跃。",
            "港交所调整交易安排将在下季生效。",
            "上交所发布交易规则补充通知，相关产业（受英伟达新品节奏带动）维持观察。",
        )
        for txt in allowed_samples:
            diags = v2_brief_guard.scan_brief_text(txt, block_name="block_2_today_events")
            self.assertEqual(diags, [], f"false positive on: {txt} -> {diags}")

        # Forbidden attributions, dedicated outlets, anti-evasion encodings, links, IDs, secrets
        blocked_cases = [
            "据美联储官网显示利率决议延后",
            "港股科技上涨（巨潮资讯）",
            "来源：港交所，科技板块延续活跃",
            "港交所网站公布最新安排",
            "访问 ｈｔｔｐｓ：／／ｅｘａｍｐｌｅ．ｃｏｍ／ｎｅｗｓ 查看详情",
            "相关消息源自巨\u200b潮\u200b资\u200b讯",
            "参见[政策解读](https://example.com/p1)",
            "参考脚注[1]与[E001]",
            "详见 [^ref1]\n\n[^ref1]: https://example.com/a",
            "来源标记 sina_7x24_finance 或 api.369.top",
            "密钥 sk-SecretLeakToken123456 不可输出",
            "参考路径 C:\\Users\\admin\\secret.txt",
        ]
        for bad in blocked_cases:
            res = v2_brief_guard.validate_brief_markdown(bad, dynamic_forbidden_tokens=("secret_run_id_xyz",))
            self.assertFalse(res["passed"], f"failed to block: {bad}")
            for d in res["diagnostics"]:
                self.assertEqual(set(d.keys()), {"block", "rule_code"})
                self.assertNotIn("sk-", json.dumps(d))
                self.assertNotIn("example.com", json.dumps(d))

        # End-to-end guard failure leaves 0 S2 reminder ACKs and 0 published rows
        s4_leak = self._run_stage4(
            run_id="s5-guard-fail",
            r1_override={
                "today_events": [
                    {
                        "event_id": self.event_ids["defense"],
                        "headline": "据美联储官网确认军工催化落地",
                        "impact_summary": "触发署名风控",
                        "affected_sectors": ["SW_DEFENSE"],
                    }
                ],
                "sector_candidates": [],
            },
            r2_override={"verdicts": [], "event_audit_notes": []},
        )
        with self.assertRaises(v2_brief_store.BriefGuardFailed) as ctx:
            v2_brief_store.publish_stage5_brief(
                stage4_report=s4_leak,
                market_db_path=self.m_db,
                event_db_path=self.e_db,
                calendar=self.cal,
                output_dir=self.out_dir,
            )
        self.assertIn("context_aware_attribution_forbidden", str(ctx.exception))
        self.assertEqual(v2_brief_store.list_published_runs(self.e_db), [])
        with V2EventStore(self.e_db) as es:
            self.assertEqual(es.db.execute("SELECT COUNT(*) FROM v2_event_reminder_acks").fetchone()[0], 0)

    def test_p0_4_crash_recovery_single_tx_atomicity_replay_tamper_and_race(self):
        s4 = self._run_stage4(run_id="s5-atomicity-001")

        # 1. Crash after writing first file (.md) before second file (.json)
        def fail_first_file(stage: str) -> None:
            if stage == "after_first_file_write":
                raise RuntimeError("simulated_crash_after_md")

        with self.assertRaisesRegex(RuntimeError, "simulated_crash_after_md"):
            v2_brief_store.publish_stage5_brief(
                stage4_report=s4,
                market_db_path=self.m_db,
                event_db_path=self.e_db,
                calendar=self.cal,
                output_dir=self.out_dir,
                fault_hook=fail_first_file,
            )
        self.assertIsNone(
            v2_brief_store.lookup_published_run(event_db_path=self.e_db, run_id="s5-atomicity-001")
        )
        with V2EventStore(self.e_db) as es:
            self.assertEqual(es.db.execute("SELECT COUNT(*) FROM v2_event_reminder_acks").fetchone()[0], 0)

        # 2. Crash between two S2 reminder ACKs -> full SQLite transaction rollback
        def fail_between_acks(stage: str) -> None:
            if stage == "between_reminder_acks":
                raise RuntimeError("simulated_crash_between_acks")

        with self.assertRaisesRegex(RuntimeError, "simulated_crash_between_acks"):
            v2_brief_store.publish_stage5_brief(
                stage4_report=s4,
                market_db_path=self.m_db,
                event_db_path=self.e_db,
                calendar=self.cal,
                output_dir=self.out_dir,
                fault_hook=fail_between_acks,
            )
        with V2EventStore(self.e_db) as es:
            self.assertEqual(es.db.execute("SELECT COUNT(*) FROM v2_event_reminder_acks").fetchone()[0], 0)
            self.assertEqual(es.list_brief_publications(), [])
            for eid in self.event_ids.values():
                refs = json.loads(
                    es.db.execute("SELECT referenced_run_ids_json FROM v2_events WHERE event_id = ?", (eid,)).fetchone()[0]
                )
                self.assertEqual(refs, [])

        # 3. Crash after S2 COMMIT before command returns -> replay recovers & preserves .eval.json edits
        def fail_after_commit(stage: str) -> None:
            if stage == "after_commit_before_return":
                raise RuntimeError("simulated_crash_after_commit")

        with self.assertRaisesRegex(RuntimeError, "simulated_crash_after_commit"):
            v2_brief_store.publish_stage5_brief(
                stage4_report=s4,
                market_db_path=self.m_db,
                event_db_path=self.e_db,
                calendar=self.cal,
                output_dir=self.out_dir,
                fault_hook=fail_after_commit,
            )
        pub_initial = v2_brief_store.lookup_published_run(event_db_path=self.e_db, run_id="s5-atomicity-001")
        assert pub_initial is not None
        eval_file = Path(pub_initial["eval_json_path"])
        eval_doc = json.loads(eval_file.read_text(encoding="utf-8"))
        eval_doc["human_signoff"] = {"status": "approved", "reviewer": "operator", "signed_at": "2026-12-10T09:00:00Z", "notes": "ok"}
        eval_file.write_text(json.dumps(eval_doc, ensure_ascii=False, indent=2), encoding="utf-8")

        replay = v2_brief_store.publish_stage5_brief(
            stage4_report=s4,
            market_db_path=self.m_db,
            event_db_path=self.e_db,
            calendar=self.cal,
            output_dir=self.out_dir,
        )
        self.assertEqual(replay["status"], "IDEMPOTENT_REPLAY")
        self.assertEqual(len(replay["acked_reminders"]), 2)
        with V2EventStore(self.e_db) as es:
            self.assertEqual(es.db.execute("SELECT COUNT(*) FROM v2_event_reminder_acks").fetchone()[0], 2)
        self.assertEqual(json.loads(eval_file.read_text(encoding="utf-8"))["human_signoff"]["status"], "approved")

        # 4. Replay same run_id with modified S4 payload rejected
        tampered_s4 = json.loads(json.dumps(s4))
        tampered_s4["approved_today_events"][0]["headline"] = "篡改后的今日事件"
        with self.assertRaisesRegex(Invalid, "run_id_conflict_payload_mismatch"):
            v2_brief_store.publish_stage5_brief(
                stage4_report=tampered_s4,
                market_db_path=self.m_db,
                event_db_path=self.e_db,
                calendar=self.cal,
                output_dir=self.out_dir,
            )

        # 5. Cross-run concurrent reminder race: clear ACKs, run-B hits concurrent ACK from run-A and retries cleanly
        with V2EventStore(self.e_db) as es:
            es.db.execute("DELETE FROM v2_event_reminder_acks")
        s4_race = self._run_stage4(run_id="s5-race-B")

        def inject_concurrent_run_a(stage: str) -> None:
            if stage == "before_db_commit":
                with V2EventStore(self.e_db) as concurrent_es:
                    concurrent_es.ack_reminder(
                        self.event_ids["rem_a"],
                        1,
                        self.trade_date,
                        "s5-race-A",
                        reminder_key=f"{self.trade_date}:s5-race-A",
                        trigger_reasons=["initial_broadcast"],
                    )

        race_pub = v2_brief_store.publish_stage5_brief(
            stage4_report=s4_race,
            market_db_path=self.m_db,
            event_db_path=self.e_db,
            calendar=self.cal,
            output_dir=self.out_dir,
            fault_hook=inject_concurrent_run_a,
        )
        self.assertEqual(race_pub["status"], "COMMITTED")
        b_acks = [a["event_id"] for a in race_pub["acked_reminders"]]
        self.assertEqual(b_acks, [self.event_ids["rem_b"]])
        race_md = Path(race_pub["markdown_path"]).read_text(encoding="utf-8")
        self.assertNotIn("美联储议息", race_md)
        self.assertIn("行业标准发布会", race_md)

    def test_v1_event_db_migration_cold_archive_lookup_cli_eval_and_v1_isolation(self):
        # 1. Build a genuine v1 schema event DB and ensure read + Stage 5 migration + S3 read work cleanly
        v1_edb = self.tmp_dir / "legacy_v1_events.sqlite3"
        with closing(sqlite3.connect(v1_edb)) as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.executescript(v2_event_store.SCHEMA_V1)
        with V2EventStore(self.e_db) as src_es, closing(sqlite3.connect(v1_edb)) as dst:
            dst.row_factory = sqlite3.Row
            for tbl in ("v2_events", "v2_event_evidence", "v2_event_revisions"):
                rows = src_es.db.execute(f"SELECT * FROM {tbl}").fetchall()
                if rows:
                    cols = rows[0].keys()
                    placeholders = ",".join("?" for _ in cols)
                    dst.executemany(
                        f"INSERT INTO {tbl} ({','.join(cols)}) VALUES ({placeholders})",
                        [tuple(r[c] for c in cols) for r in rows],
                    )
            dst.commit()

        # Confirm S3 reads genuine v1 DB directly
        snap_v1 = v2_stage3_snapshot.load_stage3_snapshot(
            market_db_path=self.m_db,
            event_db_path=v1_edb,
            calendar=self.cal,
            trade_date=self.trade_date,
            as_of_utc=self.as_of_utc,
            run_id="check-v1",
        )
        self.assertGreaterEqual(len(snap_v1.events_as_of), 4)

        # Run Stage 4 against v1_edb, then invoke CLI `publish` which auto-migrates v1 -> v2 atomically
        orig_edb = self.e_db
        self.e_db = v1_edb
        try:
            s4_v1 = self._run_stage4(run_id="cli-v1-migrated")
        finally:
            self.e_db = orig_edb
        s4_path = self.tmp_dir / "stage4_out.json"
        s4_path.write_text(json.dumps(s4_v1, ensure_ascii=False), encoding="utf-8")

        pub_buf = io.StringIO()
        with redirect_stdout(pub_buf):
            rc = v2_brief.main(
                [
                    "publish",
                    "--stage4-json", str(s4_path),
                    "--market-db", str(self.m_db),
                    "--event-db", str(v1_edb),
                    "--calendar", str(self.cal_path),
                    "--output-dir", str(self.out_dir),
                    "--json",
                ]
            )
        self.assertEqual(rc, 0)
        pub_res = json.loads(pub_buf.getvalue())
        self.assertEqual(pub_res["status"], "COMMITTED")

        # Confirm upgraded v2 event DB still loads in frozen v2_stage3_snapshot cleanly
        snap_v2 = v2_stage3_snapshot.load_stage3_snapshot(
            market_db_path=self.m_db,
            event_db_path=v1_edb,
            calendar=self.cal,
            trade_date=self.trade_date,
            as_of_utc=self.as_of_utc,
            run_id="check-v2",
        )
        self.assertEqual(len(snap_v2.events_as_of), len(snap_v1.events_as_of))

        # Prune rem_b into cold_archive after it was referenced by cli-v1-migrated, then lookup via CLI
        with V2EventStore(v1_edb) as es_v2:
            pruned = es_v2.resolve_event(
                self.event_ids["rem_b"],
                final_status="confirmed",
                impact_level="low",
                note="low impact pruned after publish",
                effective_at="2026-12-20T01:00:00Z",
            )
            self.assertTrue(pruned["cold_archived"])

        lkp_buf = io.StringIO()
        with redirect_stdout(lkp_buf):
            rc_lkp = v2_brief.main(
                [
                    "lookup-run",
                    "--event-db", str(v1_edb),
                    "--run-id", "cli-v1-migrated",
                    "--sector", "SW_DEFENSE",
                    "--event-id", self.event_ids["rem_b"],
                    "--json",
                ]
            )
        self.assertEqual(rc_lkp, 0)
        lkp_data = json.loads(lkp_buf.getvalue())
        self.assertEqual(lkp_data["sector_provenance"]["block4_card"]["final_level"], "L1")
        self.assertGreater(len(lkp_data["event_provenance"]["cold_archive_records"]), 0)
        self.assertEqual(
            lkp_data["event_provenance"]["db_evidence_records"][0]["source_id"],
            "cninfo_disclosure",
        )

        # Verify .eval.json T+1 / T+3 / T+5 skeleton
        eval_doc = json.loads(Path(pub_res["eval_json_path"]).read_text(encoding="utf-8"))
        self.assertEqual(eval_doc["human_signoff"]["status"], "pending")
        self.assertEqual(len(eval_doc["cards"]), 2)
        self.assertEqual([h["horizon"] for h in eval_doc["cards"][0]["horizons"]], [1, 3, 5])
        self.assertEqual(eval_doc["cards"][0]["horizons"][0]["status"], "pending")

        # Checkout guard: inside-repo output_dir refused
        with self.assertRaises(Invalid):
            v2_brief_store.publish_stage5_brief(
                stage4_report=s4_v1,
                market_db_path=self.m_db,
                event_db_path=v1_edb,
                calendar=self.cal,
                output_dir=ROOT / "bad_s5_output",
            )

        # Legacy V1 research.safe_text untouched
        with self.assertRaisesRegex(Invalid, "instruction or executable text forbidden"):
            research.safe_text("建议买入", "claim")


if __name__ == "__main__":
    unittest.main()
