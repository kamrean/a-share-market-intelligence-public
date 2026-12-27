"""Offline unit & adversarial negative tests for V3-S2 events, sources, 4D gate, and Role 0 triage."""

from __future__ import annotations

from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from market_intelligence import research, v3_event_store
from market_intelligence.models import Invalid, instant
from market_intelligence.v2_contracts import validate_v2_contracts
from market_intelligence.v2_event_ingest import NormalizedEventCandidate
from market_intelligence.v2_event_store import V2EventStore
from market_intelligence.v3_calendar import build_builtin_v3_calendar
from market_intelligence.v3_event_resolution import (
    DEFAULT_MAX_CALLS_PER_DAY,
    V3BudgetDenied,
    V3RoleBudgetStore,
    _V3_LEAK_RE,
    _scan_role0_prompt_clean,
    apply_human_event_decision,
    compress_and_select_prompt_events,
    default_v3_outbound_policy_dict,
    evaluate_role0_outbound_gate,
    list_human_triage_queue,
    load_v3_outbound_policy,
    resolve_tier_a_events,
    run_role0_triage,
    select_block6_upcoming_events,
)
from market_intelligence.v3_event_store import (
    DATABASE_LIMIT,
    MAX_PAGE_COUNT,
    V3EventStore,
    classify_cninfo_impact_level,
    extract_cninfo_entity_name,
    is_material_corporate_event_title,
    is_routine_corporate_governance_noise,
    strip_stock_codes_for_sector_aggregation,
)
from market_intelligence.v3_market_store import V3MarketStore
from market_intelligence.v3_sources import (
    _candidate_to_v3_event_dict,
    collect_v3_sources,
    compute_v3_canonical_key,
    import_v1_news_evidence_db,
    infer_direction_and_cues,
    normalize_to_v3_event,
    parse_bls_api_observations,
    parse_official_source_body,
)


class V3EventResolutionTests(unittest.TestCase):
    def test_256mib_store_and_full_field_point_in_time_non_leakage(self):
        cal = build_builtin_v3_calendar()
        with tempfile.TemporaryDirectory() as tmp:
            t1 = "2026-12-18T08:00:00Z"
            t2 = "2026-12-18T11:00:00Z"
            clk_box = [instant(t1)]
            with V3EventStore(Path(tmp) / "v3_events.sqlite3", clock=lambda: clk_box[0]) as estore:
                stats = estore.storage_stats()
                self.assertEqual(stats["max_db_bytes"], DATABASE_LIMIT)
                self.assertEqual(stats["max_page_count"], MAX_PAGE_COUNT)

                ev1 = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/monetary20261221a.htm",
                    title="美联储利率决议会议预告",
                    summary="美联储将于 2026-12-21 召开货币政策会议。",
                    published_at=t1,
                    received_at=t1,
                    run_id="r-t1",
                    subject="Federal Reserve",
                    action="policy_meeting",
                    object_name="FOMC_RATE",
                    report_period="2026-12",
                    raw_time_span="2026-12-21",
                    event_date="2026-12-21",
                    date_precision="exact_day",
                    impact_sectors=("SW_ELECTRONICS",),
                    impact_level="medium",
                    direction="neutral",
                )
                estore.ingest_normalized_events([ev1], record_kind="formal")
                eid = estore.load_events_as_of(t1)[0]["event_id"]

                # Record ACK & mutate sectors/impact/status/date at T2 > T1
                clk_box[0] = instant(t2)
                estore.record_reminder_acks(
                    items=[{"event_id": eid, "revision": 1, "trigger_reasons": ["initial_broadcast"]}],
                    broadcast_date="2026-12-18",
                    run_id="ack-t2",
                    acked_at_utc=t2,
                )
                apply_human_event_decision(
                    estore,
                    event_id=eid,
                    action="confirm",
                    trade_date="2026-12-18",
                    as_of_utc=t2,
                    impact_sectors=("SW_ELECTRONICS", "SW_COMPUTER"),
                    impact_level="high",
                    direction="positive",
                    actual_event_date="2026-12-18",
                )

                # Replay strictly at T1 MUST reconstruct T1 fields & NOT see T2 changes or T2 ACK!
                snap_t1 = estore.load_events_as_of(t1)
                self.assertEqual(len(snap_t1), 1)
                self.assertEqual(snap_t1[0]["impact_sectors"], ["SW_ELECTRONICS"])
                self.assertEqual(snap_t1[0]["impact_level"], "medium")
                self.assertEqual(snap_t1[0]["effective_status"], "upcoming")

                rem_t1 = estore.query_due_reminders("2026-12-18", cal, as_of_utc=t1)
                self.assertEqual(len(rem_t1["due_reminders"]), 1)
                self.assertEqual(rem_t1["due_reminders"][0]["impact_sectors"], ["SW_ELECTRONICS"])

                # At T2 it's confirmed -> removed from due_reminders
                rem_t2 = estore.query_due_reminders("2026-12-18", cal, as_of_utc=t2)
                self.assertEqual(rem_t2["due_reminders"], [])
                snap_t2 = estore.load_events_as_of(t2)
                self.assertEqual(snap_t2[0]["impact_sectors"], ["SW_COMPUTER", "SW_ELECTRONICS"])

    def test_4tuple_anti_merge_when_report_period_empty_and_candidate_propagation(self):
        k_empty, exact1 = compute_v3_canonical_key("PBOC", "cut", "RRR", None, "ev-a")
        k_empty2, exact2 = compute_v3_canonical_key("PBOC", "cut", "RRR", "", "ev-b")
        self.assertFalse(exact1)
        self.assertFalse(exact2)
        self.assertEqual(k_empty, "ev-a")
        self.assertEqual(k_empty2, "ev-b")

        k_full1, ex_a = compute_v3_canonical_key("PBOC", "cut", "RRR", "2026-Q4", "ev-a")
        k_full2, ex_b = compute_v3_canonical_key("PBOC", "cut", "RRR", "2026-Q4", "ev-b")
        self.assertTrue(ex_a)
        self.assertTrue(ex_b)
        self.assertEqual(k_full1, k_full2)

        cand = NormalizedEventCandidate(
            evidence_id="ev-cand-1",
            source_id="sina_7x24_finance",
            source_license="sina_finance_public_feed",
            locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=1",
            title="央行宣布降准并落地执行",
            summary="央行宣布全面降准 25 个基点。",
            source_timezone="Asia/Shanghai",
            published_at="2026-12-18T07:00:00Z",
            received_at="2026-12-18T07:05:00Z",
            raw_time_span="2026-12-22",
            event_date="2026-12-22",
            event_date_end=None,
            date_precision="exact_day",
            subject="PBOC",
            action="reschedule",
            object_name="RRR",
            report_period="2026-Q4",
            canonical_key="ck1",
            impact_sectors=("SW_BANK",),
            impact_level="high",
            is_official_reschedule=True,
            needs_verification=False,
            ambiguity_reason=None,
            run_id="r1",
        )
        ev_dict = _candidate_to_v3_event_dict(cand, source_tier="tier_b_fast_news")
        self.assertTrue(ev_dict["exact_4tuple"])
        self.assertEqual(ev_dict["report_period"], "2026-Q4")
        self.assertTrue(ev_dict["is_official_reschedule"])

    def test_tier_a_idempotent_confirm_and_tier_b_rumor_never_confirmed(self):
        with tempfile.TemporaryDirectory() as tmp:
            with V3EventStore(Path(tmp) / "v3_events.sqlite3") as estore:
                ts = "2026-12-18T07:30:00Z"
                # 1. Valid Tier A exact 4-tuple occurring on trade_date
                ta_ok = normalize_to_v3_event(
                    source_id="bls_macro",
                    source_tier="tier_a_official",
                    source_license="bls_public_official",
                    locator="https://www.bls.gov/news.release/#CPI_2026-M11",
                    title="美国劳工统计局正式发布 CPI 报告：支持经济稳步复苏",
                    summary="美国11月CPI已落地公布。",
                    published_at=ts,
                    received_at=ts,
                    run_id="r1",
                    subject="BLS",
                    action="release",
                    object_name="CUUR0000SA0",
                    report_period="2026-M11",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=("SW_FOOD_BEV",),
                    impact_level="high",
                    direction="positive",
                )
                # 2. Tier A with rumor cue -> blocked from auto-confirm
                ta_rumor = normalize_to_v3_event(
                    source_id="hkex_news",
                    source_tier="tier_a_official",
                    source_license="hkex_public_official",
                    locator="https://www.hkex.com.hk/news/2026-12-18",
                    title="市场消息传闻港交所拟调整费率",
                    summary="据悉相关方案可能在下月公布。",
                    published_at=ts,
                    received_at=ts,
                    run_id="r1",
                    subject="HKEX",
                    action="adjust",
                    object_name="FEE",
                    report_period="2026-12",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=("SW_NON_BANK_FIN",),
                    impact_level="medium",
                    direction="neutral",
                )
                # 3. Tier B fast news with exact 4-tuple & occurrence cue -> STILL never auto-confirmed!
                tb_item = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=99",
                    title="工信部正式发布算力补贴政策落地",
                    summary="相关算力支持方案已正式印发。",
                    published_at=ts,
                    received_at=ts,
                    run_id="r1",
                    subject="MIIT",
                    action="issue",
                    object_name="COMPUTE_POLICY",
                    report_period="2026-12",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=("SW_COMPUTER",),
                    impact_level="high",
                    direction="positive",
                )
                estore.ingest_normalized_events([ta_ok, ta_rumor, tb_item])

                r1 = resolve_tier_a_events(estore, trade_date="2026-12-18", as_of_utc="2026-12-18T08:00:00Z")
                self.assertEqual(r1["auto_confirmed_count"], 1)
                self.assertEqual(len(r1["auto_confirmed_event_ids"]), 1)

                # Check idempotent repeat skips cleanly
                # Even if an identical resolution runs again for same event/digest/rule:
                all_evs = {e["source_tier"] + ":" + e["canonical_key"]: e for e in estore.load_events_as_of("2026-12-18T08:00:00Z")}
                confirmed_ev = [e for e in all_evs.values() if e["effective_status"] == "confirmed"]
                self.assertEqual(len(confirmed_ev), 1)
                self.assertEqual(confirmed_ev[0]["source_tier"], "tier_a_official")

                # Verify Tier B and Tier A rumor remain unconfirmed
                for e in all_evs.values():
                    if e["source_tier"] == "tier_b_fast_news" or "传闻" in e["title"]:
                        self.assertNotEqual(e["effective_status"], "confirmed")

                # Verify DB unique constraint on v3_event_resolution blocks duplicate (event_id, digest, rule_version)
                with self.assertRaises(sqlite3.IntegrityError):
                    estore.db.execute(
                        """
                        INSERT INTO v3_event_resolution (
                            resolution_id, event_id, record_kind, evidence_digest, rule_version,
                            resolver_type, status, direction, actual_event_date,
                            confirmed_anchor_utc, detail_json, resolved_at_utc
                        ) VALUES ('dup-id', ?, 'formal', ?, 'v3_tier_a_auto_confirm_v1',
                                  'tier_a_rule', 'confirmed', 'positive', '2026-12-18',
                                  '2026-12-18T08:00:00Z', '{}', '2026-12-18T08:00:00Z')
                        """,
                        (confirmed_ev[0]["event_id"], confirmed_ev[0]["evidence"][0]["evidence_digest"]),
                    )

    def test_cninfo_strips_stock_codes_and_blocks_pdf_and_sec(self):
        with self.assertRaisesRegex(Invalid, "sec_edgar_permanently_forbidden"):
            parse_official_source_body("sec_edgar", b"{}", received_at="2026-12-18T08:00:00Z", run_id="r1")

        cn_body = json.dumps(
            {
                "announcements": [
                    {
                        "secCode": "002371",
                        "secName": "北方华创",
                        "announcementTitle": "002371 半导体设备扩产项目签约公告",
                        "announcementTime": 1797552000000,  # 2026-12-18T00:00:00Z
                        "adjunctUrl": "finalpage/2026-12-18/sample123.PDF",
                    }
                ]
            },
            ensure_ascii=False,
        ).encode("utf-8")
        st, evs = parse_official_source_body(
            "cninfo_disclosure",
            cn_body,
            received_at="2026-12-18T08:00:00Z",
            run_id="r1",
        )
        self.assertEqual(st, "parsed")
        self.assertEqual(len(evs), 1)
        self.assertNotIn("002371", evs[0]["title"])
        self.assertNotIn("002371", evs[0]["summary"])
        self.assertNotIn("static.cninfo.com.cn", evs[0]["locator"])
        self.assertFalse(evs[0]["locator"].endswith(".pdf"))
        self.assertIn("SW_ELECTRONICS", evs[0]["impact_sectors"])

    def test_collect_all_official_bls_and_fast_news_offline(self):
        rec = "2026-12-18T08:30:00Z"
        pub_rss = "Fri, 18 Dec 2026 07:00:00 GMT"

        def mock_rss(title: str, link: str) -> bytes:
            return (
                f'<?xml version="1.0" encoding="utf-8"?><rss version="2.0"><channel><title>Official</title>'
                f"<item><title>{title}</title><link>{link}</link><pubDate>{pub_rss}</pubDate></item>"
                f"</channel></rss>"
            ).encode("utf-8")

        def tr(req):
            h = req["host"]
            if h == "www.federalreserve.gov":
                return 200, {}, mock_rss("Federal Reserve policy announcement", "https://www.federalreserve.gov/newsevents/pressreleases/m2026.htm")
            if h == "www.hkex.com.hk":
                return 200, {}, mock_rss("HKEX Connect update", "https://www.hkex.com.hk/News/Release2026?sc_lang=en")
            if h == "nvidianews.nvidia.com":
                return 200, {}, mock_rss("NVIDIA announces next-gen AI platform", "https://nvidianews.nvidia.com/news/platform-2026")
            if h == "www.cninfo.com.cn":
                return 200, {}, json.dumps(
                    {
                        "announcements": [
                            {
                                "secCode": "300750",
                                "secName": "电池科技",
                                "announcementTitle": "新能源汽车电池技术突破公告",
                                "announcementTime": 1797552000000,
                                "adjunctUrl": "finalpage/2026-12-18/a1.PDF",
                            }
                        ]
                    },
                    ensure_ascii=False,
                ).encode("utf-8")
            if h == "api.bls.gov":
                return 200, {}, json.dumps(
                    {
                        "status": "REQUEST_SUCCEEDED",
                        "Results": {
                            "series": [
                                {
                                    "seriesID": "CUUR0000SA0",
                                    "data": [
                                        {"year": "2026", "period": "M10", "periodName": "October", "value": "315.1"},
                                        {"year": "2026", "period": "M11", "periodName": "November", "value": "315.4"},
                                    ],
                                },
                                {
                                    "seriesID": "CES0000000001",
                                    "data": [
                                        {"year": "2026", "period": "M10", "periodName": "October", "value": "159000"},
                                        {"year": "2026", "period": "M11", "periodName": "November", "value": "159200"},
                                    ],
                                },
                            ]
                        },
                    }
                ).encode("utf-8")
            if h == "zhibo.sina.com.cn":
                return 200, {}, json.dumps(
                    {"result": {"data": {"feed": {"list": [{"id": "1", "create_time": "2026-12-18 14:15:00", "rich_text": "半导体行业算力订单落地加速", "docurl": "https://zhibo.sina.com.cn/1"}]}}}},
                    ensure_ascii=False,
                ).encode("utf-8")
            if h == "np-weblist.eastmoney.com":
                return 200, {}, json.dumps({"data": {"fastNewsList": [{"code": "em1", "showTime": "2026-12-18 14:20:00", "title": "新能源汽车销量创阶段新高", "url": "https://np-weblist.eastmoney.com/1"}]}}).encode("utf-8")
            if h == "api-one-wscn.awtmt.com":
                return 200, {}, json.dumps({"data": {"items": [{"id": "w1", "display_time": 1797574800, "title": "算力基建投资政策持续推进", "uri": "https://api-one-wscn.awtmt.com/1"}]}}).encode("utf-8")
            raise Invalid(f"unexpected:{h}")

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with (
                V3EventStore(root / "v3_events.sqlite3", clock=lambda: instant(rec)) as estore,
                V3MarketStore(root / "v3_market.sqlite3", clock=lambda: instant(rec)) as mstore,
            ):
                out = collect_v3_sources(
                    event_store=estore,
                    market_store=mstore,
                    as_of_utc=rec,
                    transport=tr,
                )
                self.assertEqual(out["status"], "OK")
                for src in ("fed_press", "hkex_news", "nvidia_ir", "cninfo_disclosure", "bls_macro", "sina_7x24_finance", "eastmoney_fast_news", "wallstreetcn_lives"):
                    self.assertIn(out["source_outcomes"][src]["status"], ("parsed", "PARSED"), src)
                # 2026-M10 released 2026-11-20 is visible at 2026-12-18; future 2026-M11 (rel 2026-12-20) is blocked!
                obs_1218 = mstore.load_macro_series_as_of("2026-12-18T12:00:00Z")
                self.assertEqual(len(obs_1218), 2)
                self.assertTrue(all(r["period_key"] == "2026-M10" for r in obs_1218))

    def test_v1_and_v2_read_only_event_imports_preserve_source_sha256(self):
        with tempfile.TemporaryDirectory() as tmp:
            v1_db = Path(tmp) / "v1_news.sqlite3"
            with closing(sqlite3.connect(v1_db)) as c, c:
                c.execute(
                    "CREATE TABLE daily_store_mode (id INTEGER PRIMARY KEY CHECK(id = 1), mode TEXT NOT NULL)"
                )
                c.execute("INSERT INTO daily_store_mode VALUES (1, 'official_https')")
                c.execute(
                    "CREATE TABLE daily_evidence (source TEXT PRIMARY KEY, document TEXT NOT NULL)"
                )
                c.execute(
                    "INSERT INTO daily_evidence VALUES (?, ?)",
                    (
                        "nvidia_ir",
                        json.dumps(
                            [
                                {
                                    "source_id": "nvidia_ir",
                                    "item_url": "https://nvidianews.nvidia.com/news/nv1",
                                    "title": "NVIDIA unveils Rubin architecture",
                                    "published_at": "2026-12-06T00:00:00Z",
                                    "retrieved_at": "2026-12-07T08:00:00Z",
                                }
                            ]
                        ),
                    ),
                )
                c.execute(
                    "INSERT INTO daily_evidence VALUES (?, ?)",
                    (
                        "bls_macro",
                        json.dumps(
                            [
                                {
                                    "series_id": "CUUR0000SA0",
                                    "year": "2026",
                                    "period": "M10",
                                    "periodName": "October",
                                    "value": "315.1",
                                }
                            ]
                        ),
                    ),
                )
                c.commit()
            v1_sha_before = hashlib.sha256(v1_db.read_bytes()).hexdigest()

            v2_ev_db = Path(tmp) / "v2_events.sqlite3"
            with V2EventStore(v2_ev_db):
                pass
            v2_sha_before = hashlib.sha256(v2_ev_db.read_bytes()).hexdigest()

            with V3EventStore(Path(tmp) / "v3_events.sqlite3") as estore, V3MarketStore(Path(tmp) / "v3_market.sqlite3") as mstore:
                imp1 = import_v1_news_evidence_db(v1_db, event_store=estore, market_store=mstore)
                self.assertEqual(imp1["macro_observations_imported"], 1)
                self.assertEqual(imp1["events_ingested"]["created_events"], 1)
                imp2 = estore.import_from_v2_event_db(v2_ev_db)
                self.assertEqual(imp2["status"], "OK")

            self.assertEqual(hashlib.sha256(v1_db.read_bytes()).hexdigest(), v1_sha_before)
            self.assertEqual(hashlib.sha256(v2_ev_db.read_bytes()).hexdigest(), v2_sha_before)

    def test_outbound_4d_gate_strip_source_only_and_role0_queue_and_clustering(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ts = "2026-12-18T08:00:00Z"
            with (
                V3EventStore(root / "v3_events.sqlite3", clock=lambda: instant(ts)) as estore,
                V3RoleBudgetStore(root / "v3_budget.sqlite3", clock=lambda: instant(ts)) as bstore,
            ):
                # 1 licensed fast news event + 1 denied fast news event (testing strip_source_only!)
                ev_ok = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=101",
                    title="电网设备投资加速规划出台",
                    summary="特高压与电网设备投资明显加快。",
                    published_at=ts,
                    received_at=ts,
                    run_id="r1",
                    impact_sectors=("SW_POWER_EQUIP",),
                    impact_level="high",
                )
                ev_denied = normalize_to_v3_event(
                    source_id="wallstreetcn_lives",
                    source_tier="tier_b_fast_news",
                    source_license="unknown_unregistered_license",
                    locator="https://api-one-wscn.awtmt.com/lives/999",
                    title="未授权源测试快讯",
                    summary="用于检验未知许可仅剥离单源。",
                    published_at=ts,
                    received_at=ts,
                    run_id="r1",
                    impact_sectors=("SW_COMPUTER",),
                    impact_level="medium",
                )
                # Empty license check directly on evaluate_role0_outbound_gate
                empty_gate = evaluate_role0_outbound_gate(
                    [{"event_id": "e0", "evidence": []}],
                    default_v3_outbound_policy_dict(allow_external_model_input=True),
                )
                self.assertFalse(empty_gate["allow_llm"])
                self.assertIn("empty_license_set", empty_gate["reason"])

                estore.ingest_normalized_events([ev_ok, ev_denied])
                pol = default_v3_outbound_policy_dict(allow_external_model_input=True)

                all_loaded = estore.load_events_as_of(ts)
                ok_eid = next(e["event_id"] for e in all_loaded if e["evidence"][0]["source_id"] == "sina_7x24_finance")

                def mock_role0_tr(req):
                    resp_payload = {
                        "triage_items": [
                            {
                                "event_id": ok_eid,
                                "proposed_impact_level": "high",
                                "proposed_direction": "positive",
                                "proposed_sectors": ["SW_POWER_EQUIP"],
                                "rationale": "特高压与电网建设景气度提升，利好电力设备板块整体订单展望。",
                            }
                        ]
                    }
                    return (
                        200,
                        {},
                        json.dumps(
                            {
                                "choices": [
                                    {"finish_reason": "stop", "message": {"content": json.dumps(resp_payload, ensure_ascii=False)}}
                                ],
                                "usage": {"prompt_tokens": 120, "completion_tokens": 80, "total_tokens": 200},
                            }
                        ).encode("utf-8"),
                    )

                r0_res = run_role0_triage(
                    event_store=estore,
                    budget_store=bstore,
                    outbound_policy=pol,
                    trade_date="2026-12-18",
                    as_of_utc=ts,
                    transport=mock_role0_tr,
                )
                self.assertEqual(r0_res["status"], "OK")
                self.assertEqual(r0_res["triaged_count"], 1)
                self.assertEqual(r0_res["unassessed_count"], 1)
                self.assertEqual(r0_res["stripped_licenses"], ["unknown_unregistered_license"])

                # Role 0 MUST NOT confirm any event!
                after_r0 = {e["event_id"]: e for e in estore.load_events_as_of(ts)}
                self.assertNotEqual(after_r0[ok_eid]["effective_status"], "confirmed")

                # Operator confirms quickly via queue
                queue = list_human_triage_queue(estore)
                self.assertEqual(len(queue), 2)
                dec = apply_human_event_decision(
                    estore,
                    event_id=ok_eid,
                    action="confirm",
                    trade_date="2026-12-18",
                    as_of_utc="2026-12-18T09:00:00Z",
                    direction="positive",
                    actual_event_date="2026-12-18",
                )
                self.assertEqual(dec["status"], "OK")
                confirmed_map = {e["event_id"]: e for e in estore.load_events_as_of("2026-12-18T09:00:00Z")}
                self.assertEqual(confirmed_map[ok_eid]["effective_status"], "confirmed")

        # Cluster > 6 same theme & <= 25 truncation check
        many = [
            {
                "event_id": f"e-{i}",
                "source_tier": "tier_b_fast_news",
                "impact_level": "medium",
                "impact_sectors": ["SW_ELECTRONICS"],
                "action": "order",
                "title": f"芯片订单快讯 {i}",
            }
            for i in range(10)
        ] + [
            {
                "event_id": f"other-{j}",
                "source_tier": "tier_b_fast_news",
                "impact_level": "low",
                "impact_sectors": [f"SW_BANK" if j % 2 else "SW_AUTO"],
                "action": f"act_{j}",
                "title": f"其他事件 {j}",
            }
            for j in range(30)
        ]
        comp = compress_and_select_prompt_events(many, cluster_threshold=6, max_events=25)
        self.assertLessEqual(len(comp), 25)
        self.assertTrue(any("同类事件聚类×10" in c["title"] for c in comp))

    def test_block6_materiality_before_top5_and_v1_v2_non_regression(self):
        cal = build_builtin_v3_calendar()
        with tempfile.TemporaryDirectory() as tmp:
            with V3EventStore(Path(tmp) / "v3_events.sqlite3") as estore:
                ts = "2026-12-18T08:00:00Z"
                items = []
                # 6 low-impact soon events + 3 high-impact slightly later events -> Block 6 MUST filter low first!
                for i in range(6):
                    items.append(
                        normalize_to_v3_event(
                            source_id="fed_press",
                            source_tier="tier_a_official",
                            source_license="fed_public_official",
                            locator=f"https://www.federalreserve.gov/newsevents/pressreleases/low{i}.htm",
                            title=f"低重要度常规事件 {i}",
                            summary="例行公告。",
                            published_at=ts,
                            received_at=ts,
                            run_id="b6",
                            raw_time_span="2026-12-21",
                            event_date="2026-12-21",
                            date_precision="exact_day",
                            impact_sectors=("SW_MEDIA",),
                            impact_level="low",
                        )
                    )
                for j in range(3):
                    items.append(
                        normalize_to_v3_event(
                            source_id="fed_press",
                            source_tier="tier_a_official",
                            source_license="fed_public_official",
                            locator=f"https://www.federalreserve.gov/newsevents/pressreleases/high{j}.htm",
                            title=f"高重要度宏观议息 {j}",
                            summary="重大宏观利率决策。",
                            published_at=ts,
                            received_at=ts,
                            run_id="b6",
                            raw_time_span="2026-12-24",
                            event_date="2026-12-24",
                            date_precision="exact_day",
                            impact_sectors=("SW_NON_BANK_FIN",),
                            impact_level="high",
                        )
                    )
                estore.ingest_normalized_events(items)
                selected = select_block6_upcoming_events(estore, "2026-12-18", cal, as_of_utc=ts, max_items=5)
                self.assertEqual(len(selected), 3)
                self.assertTrue(all(x["impact_level"] == "high" for x in selected))
                # Zero ACKs written during preview/selection
                self.assertEqual(estore.db.execute("SELECT COUNT(*) FROM v3_event_reminder_acks").fetchone()[0], 0)

        # V1 & V2 zero-regression check
        with self.assertRaises(Invalid):
            research.safe_text("建议买入", "claim")
        v2_status = validate_v2_contracts()
        self.assertEqual(v2_status["formula_count"], 14)

    def test_role0_length_truncation_settles_known_usage_vs_missing_usage_locks_day(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ts = "2026-12-18T08:00:00Z"
            with (
                V3EventStore(root / "v3_events.sqlite3", clock=lambda: instant(ts)) as estore,
                V3RoleBudgetStore(root / "v3_budget.sqlite3", clock=lambda: instant(ts)) as bstore,
            ):
                ev = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=201",
                    title="电网设备景气度提升",
                    summary="能源基础设施投资维持高位。",
                    published_at=ts,
                    received_at=ts,
                    run_id="len-1",
                    impact_sectors=("SW_POWER_EQUIP",),
                    impact_level="medium",
                )
                estore.ingest_normalized_events([ev])
                pol = default_v3_outbound_policy_dict(allow_external_model_input=True)

                # 1. finish_reason='length' with valid usage settles failed_known_usage (does NOT lock day!)
                def truncated_tr(req):
                    return (
                        200,
                        {},
                        json.dumps(
                            {
                                "choices": [{"finish_reason": "length", "message": {"content": '{"triage_items":['}}],
                                "usage": {"prompt_tokens": 100, "completion_tokens": 4096, "total_tokens": 4196},
                            }
                        ).encode("utf-8"),
                    )

                res_trunc = run_role0_triage(
                    event_store=estore,
                    budget_store=bstore,
                    outbound_policy=pol,
                    trade_date="2026-12-18",
                    as_of_utc=ts,
                    run_id="r0-known-trunc",
                    transport=truncated_tr,
                )
                self.assertEqual(res_trunc["status"], "DEGRADED_MODEL_ERROR")
                self.assertIn("incomplete_role0_response:length", res_trunc["reason"])
                att_rows = bstore.db.execute("SELECT status, total_tokens FROM v3_budget_attempts WHERE run_id='r0-known-trunc'").fetchall()
                self.assertEqual([r["status"] for r in att_rows], ["failed_known_usage", "failed_known_usage"])
                self.assertEqual(att_rows[0]["total_tokens"], 4196)

                # Because it was failed_known_usage, day budget is NOT locked and a follow-up run can still reserve!
                res_lock_check = bstore.reserve_run_upfront(
                    run_id="r0-after-known",
                    day="2026-12-18",
                    model="deepseek-chat",
                    input_digest="dig2",
                )
                self.assertEqual(res_lock_check["status"], "reserved")

                # 2. Missing usage on failure MUST trip unknown_usage and block subsequent runs on same day!
                bstore.claim_attempt(run_id="r0-after-known", role="role0_event_triage_llm", attempt=1)
                settled = bstore.settle_attempt(
                    run_id="r0-after-known",
                    role="role0_event_triage_llm",
                    attempt=1,
                    status="completed",
                    usage=None,
                    reason="missing",
                )
                self.assertEqual(settled["status"], "unknown_usage")
                with self.assertRaisesRegex(Invalid, "unresolved_model_usage"):
                    bstore.reserve_run_upfront(
                        run_id="r0-blocked-by-unknown",
                        day="2026-12-18",
                        model="deepseek-chat",
                        input_digest="dig3",
                    )

    def test_adversarial_event_store_outbound_budget_and_migration_defenses(self):
        cal = build_builtin_v3_calendar()
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            ts = "2026-12-18T08:00:00Z"

            # 1. P0-02: recipient != deepseek_api refused & mixed valid + empty license evidence refused
            ev_base = normalize_to_v3_event(
                source_id="sina_7x24_finance",
                source_tier="tier_b_fast_news",
                source_license="sina_finance_public_feed",
                locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=501",
                title="电力设备电网改造加速",
                summary="电网改造需求释放。",
                published_at=ts,
                received_at=ts,
                run_id="adv-gate",
                impact_sectors=("SW_POWER_EQUIP",),
                impact_level="high",
            )
            local_pol = default_v3_outbound_policy_dict(allow_external_model_input=True)
            local_pol["recipient"] = "local_only"
            g_rec = evaluate_role0_outbound_gate(
                [{"event_id": "e1", "evidence": [{"source_license": "sina_finance_public_feed"}]}],
                local_pol,
            )
            self.assertFalse(g_rec["allow_llm"])
            self.assertIn("recipient_mismatch:local_only", g_rec["reason"])

            valid_pol = default_v3_outbound_policy_dict(allow_external_model_input=True)
            g_mixed = evaluate_role0_outbound_gate(
                [
                    {
                        "event_id": "e_mix",
                        "evidence": [
                            {"source_license": "sina_finance_public_feed"},
                            {"source_license": ""},
                        ],
                    }
                ],
                valid_pol,
            )
            self.assertFalse(g_mixed["allow_llm"])
            self.assertIn("empty_license_evidence", g_mixed["reason"])

            # 2. P0-03 & P1-05: Tier A without occurrence cue NOT confirmed; Tier B mixed into Tier A NEVER enables auto-confirm; stale cutoff cannot overwrite later human reschedule; conflicting reconfirm refused
            with V3EventStore(tmp_p / "adv_ev.sqlite3", clock=lambda: instant(ts)) as estore:
                ta_no_occ = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/outlook1.htm",
                    title="美联储利率政策研究备忘录",
                    summary="讨论长期经济参数评估框架。",
                    published_at=ts,
                    received_at=ts,
                    run_id="r-ta",
                    subject="FED",
                    action="memo",
                    object_name="FRAMEWORK",
                    report_period="2026-12",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=("SW_NON_BANK_FIN",),
                    impact_level="high",
                )
                self.assertFalse(ta_no_occ["has_occurrence_cue"])

                ta_incomplete = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/brief2.htm",
                    title="美联储季度沟通说明",
                    summary="说明季度议程框架。",
                    published_at=ts,
                    received_at=ts,
                    run_id="r-mix",
                    subject="FED",
                    action="quarter_update",
                    object_name="POLICY",
                    report_period="2026-Q4",
                    impact_sectors=("SW_NON_BANK_FIN",),
                    impact_level="medium",
                )
                tb_helper = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=502",
                    title="美联储正式发布政策支持降息落地",
                    summary="快讯称相关政策今日正式落地支持市场。",
                    published_at=ts,
                    received_at=ts,
                    run_id="r-mix",
                    subject="FED",
                    action="quarter_update",
                    object_name="POLICY",
                    report_period="2026-Q4",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=("SW_NON_BANK_FIN",),
                    impact_level="high",
                    direction="positive",
                )
                estore.ingest_normalized_events([ta_no_occ, ta_incomplete, tb_helper])
                res_ta = resolve_tier_a_events(estore, trade_date="2026-12-18", as_of_utc=ts)
                self.assertEqual(res_ta["auto_confirmed_count"], 0)
                for ev in estore.load_events_as_of(ts):
                    self.assertNotEqual(ev["effective_status"], "confirmed")

                ta_valid = normalize_to_v3_event(
                    source_id="bls_macro",
                    source_tier="tier_a_official",
                    source_license="bls_public_official",
                    locator="https://www.bls.gov/news.release/#NFP_2026-M10",
                    title="美国非农就业报告正式公布：支持就业稳健增长",
                    summary="美国劳工统计局正式发布 2026-M10 非农就业数据。",
                    published_at=ts,
                    received_at=ts,
                    run_id="r-resched",
                    subject="BLS",
                    action="release",
                    object_name="CES0000000001",
                    report_period="2026-M10",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    has_occurrence_cue=True,
                    impact_sectors=("SW_NON_BANK_FIN",),
                    impact_level="high",
                    direction="positive",
                )
                ing = estore.ingest_normalized_events([ta_valid])
                eid_r = ing["touched_event_ids"][0]
                apply_human_event_decision(
                    estore,
                    event_id=eid_r,
                    action="reschedule",
                    trade_date="2026-12-18",
                    as_of_utc="2026-12-18T09:00:00Z",
                    rescheduled_date="2026-12-22",
                )
                stale_res = resolve_tier_a_events(estore, trade_date="2026-12-18", as_of_utc=ts)
                self.assertEqual(stale_res["auto_confirmed_count"], 0)
                self.assertEqual(stale_res["rejected_reasons"][eid_r], "superseded_by_newer_state_version")
                latest_r = estore.load_events_as_of("2026-12-18T10:00:00Z")
                target_r = next(e for e in latest_r if e["event_id"] == eid_r)
                self.assertEqual(target_r["effective_status"], "rescheduled")
                self.assertEqual(target_r["effective_event_date"], "2026-12-22")

                apply_human_event_decision(
                    estore,
                    event_id=eid_r,
                    action="confirm",
                    trade_date="2026-12-18",
                    as_of_utc="2026-12-18T10:00:00Z",
                    direction="positive",
                    actual_event_date="2026-12-18",
                )
                with self.assertRaisesRegex(Invalid, "cannot_reconfirm_with_conflicting_decision"):
                    apply_human_event_decision(
                        estore,
                        event_id=eid_r,
                        action="confirm",
                        trade_date="2026-12-18",
                        as_of_utc="2026-12-18T10:30:00Z",
                        direction="negative",
                        actual_event_date="2026-12-18",
                    )

            # 3. P0-04: collect_v3_sources clock > as_of_utc rejected
            with V3EventStore(tmp_p / "src_clk.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as estore:
                with self.assertRaisesRegex(Invalid, "capture_received_after_as_of_utc"):
                    collect_v3_sources(
                        event_store=estore,
                        as_of_utc="2026-12-18T08:00:00Z",
                        include_official=False,
                        include_fast_news=False,
                        transport=lambda r: (200, {}, b"{}"),
                    )

            # 4. P0-07 & P1-06: Non-empty V2 revisions + ACKs + CNINFO sanitization + V1 synthetic_test skip
            v2_db = tmp_p / "v2_populated.sqlite3"
            with V2EventStore(v2_db) as v2s:
                v2s.db.execute("BEGIN IMMEDIATE")
                v2s.db.execute(
                    """
                    INSERT INTO v2_events (
                        event_id, canonical_key, status, impact_level, title, summary,
                        raw_time_span, event_date, date_precision, impact_sectors_json,
                        revision, has_conflict, needs_verification, resonance_eligible,
                        is_active, first_received_at, last_updated_at, referenced_run_ids_json
                    ) VALUES (
                        'ev2-cn1', 'ck-cn1', 'confirmed', 'high',
                        '002371 北方华创半导体设备扩产公告', '002371 拟扩产先进制程设备',
                        '2026-12-10', '2026-12-10', 'exact_day', '["SW_ELECTRONICS"]',
                        2, 0, 0, 1, 1, '2026-12-10T06:30:00Z', '2026-12-10T08:00:00Z', '["r-v2"]'
                    )
                    """
                )
                v2s.db.execute(
                    """
                    INSERT INTO v2_event_evidence (
                        event_id, evidence_id, source_id, source_license, locator,
                        title, summary, raw_time_span, source_timezone, published_at,
                        received_at, parsed_event_date, parsed_date_precision, run_id, ingested_at
                    ) VALUES (
                        'ev2-cn1', 'eev2-1', 'cninfo_disclosure', 'cninfo_public_disclosure',
                        'https://static.cninfo.com.cn/finalpage/2026-12-10/a1.PDF',
                        '002371 半导体扩产公告', '002371 公告内容', '2026-12-10', 'Asia/Shanghai',
                        '2026-12-10T06:00:00Z', '2026-12-10T06:30:00Z', '2026-12-10', 'exact_day',
                        'r-v2', '2026-12-10T06:30:00Z'
                    )
                    """
                )
                v2s.db.execute(
                    """
                    INSERT INTO v2_event_revisions (
                        event_id, revision, change_type, old_event_date, new_event_date,
                        old_status, new_status, effective_received_at, detail_json, recorded_at
                    ) VALUES (
                        'ev2-cn1', 2, 'human_confirm', '2026-12-10', '2026-12-10',
                        'upcoming', 'confirmed', '2026-12-10T08:00:00Z', '{}', '2026-12-10T08:00:00Z'
                    )
                    """
                )
                v2s.db.execute(
                    """
                    INSERT INTO v2_event_reminder_acks (
                        event_id, revision, broadcast_date, reminder_key, run_id,
                        trigger_reasons_json, acked_at
                    ) VALUES (
                        'ev2-cn1', 1, '2026-12-10', 'ack-rk-1', 'r-v2',
                        '["initial_broadcast"]', '2026-12-10T07:05:00Z'
                    )
                    """
                )
                v2s.db.execute("COMMIT")

            v1_mixed = tmp_p / "v1_mixed.sqlite3"
            with closing(sqlite3.connect(v1_mixed)) as c, c:
                c.execute(
                    "CREATE TABLE multi_news_items (id INTEGER PRIMARY KEY, source_id TEXT, item_url TEXT, title TEXT, published_at TEXT, retrieved_at TEXT, run_mode TEXT)"
                )
                c.execute(
                    "INSERT INTO multi_news_items VALUES (1, 'fed_press', 'https://www.federalreserve.gov/newsevents/pressreleases/s1.htm', 'Synthetic news', '2026-12-10T01:00:00Z', '2026-12-10T02:00:00Z', 'synthetic_test')"
                )
                c.execute(
                    "INSERT INTO multi_news_items VALUES (2, 'fed_press', 'https://www.federalreserve.gov/newsevents/pressreleases/l1.htm', 'Live news', '2026-12-10T01:00:00Z', '2026-12-10T02:00:00Z', 'live_observation')"
                )

            with V3EventStore(tmp_p / "imp_out.sqlite3", clock=lambda: instant("2026-12-10T09:00:00Z")) as estore:
                v2_imp = estore.import_from_v2_event_db(v2_db, record_kind="formal")
                self.assertEqual(v2_imp["imported_events"], 1)
                self.assertEqual(v2_imp["acks_imported"], 1)

                snap_07 = estore.load_events_as_of("2026-12-10T07:00:00Z")[0]
                self.assertEqual(snap_07["effective_status"], "upcoming")
                self.assertNotIn("002371", snap_07["title"])
                self.assertNotIn("static.cninfo.com.cn", snap_07["evidence"][0]["locator"])
                self.assertFalse(snap_07["evidence"][0]["locator"].endswith(".PDF"))

                snap_08 = estore.load_events_as_of("2026-12-10T08:00:00Z")[0]
                self.assertEqual(snap_08["effective_status"], "confirmed")

                v1_imp = import_v1_news_evidence_db(v1_mixed, event_store=estore, record_kind="formal")
                self.assertEqual(v1_imp["skipped_non_live_v1_rows"], 1)
                self.assertEqual(v1_imp["events_ingested"]["created_events"], 1)

            # 5. P0-08: Pre-COMMIT capacity rollback in V3EventStore
            with V3EventStore(tmp_p / "ev_cap.sqlite3", clock=lambda: instant(ts)) as estore:
                calls = {"n": 0}

                def fake_ev_sidecar(path):
                    calls["n"] += 1
                    return 0 if calls["n"] == 1 else v3_event_store.DATABASE_LIMIT

                with patch.object(v3_event_store, "_sidecar_bytes", side_effect=fake_ev_sidecar):
                    with self.assertRaisesRegex(Invalid, "v3_event_store_capacity_exceeded"):
                        estore.ingest_normalized_events([ev_base])
                self.assertEqual(estore.db.execute("SELECT COUNT(*) FROM v3_events").fetchone()[0], 0)

            # 6. P1-03 & P1-04: Formal reserves 3 roles, clock day mismatch refused, shadow zero LLM & isolated DB, empty triage_items / non-dict message / >80-char rationale / exception fallback
            with (
                V3EventStore(tmp_p / "r0_adv_ev.sqlite3", clock=lambda: instant(ts)) as estore,
                V3RoleBudgetStore(tmp_p / "r0_adv_bd.sqlite3", clock=lambda: instant(ts)) as bstore,
            ):
                estore.ingest_normalized_events([ev_base])
                eid_b = estore.load_events_as_of(ts)[0]["event_id"]

                sh_res = run_role0_triage(
                    event_store=estore,
                    budget_store=bstore,
                    outbound_policy=valid_pol,
                    trade_date="2026-12-18",
                    as_of_utc=ts,
                    record_kind="shadow",
                )
                self.assertEqual(sh_res["status"], "SKIPPED_SHADOW_ZERO_LLM")

                with self.assertRaisesRegex(Invalid, "budget_day_must_match_runtime_clock"):
                    bstore.reserve_run_upfront(
                        run_id="cross-day",
                        day="2026-12-19",
                        model="deepseek-chat",
                        input_digest="x",
                    )

                r_empty = run_role0_triage(
                    event_store=estore,
                    budget_store=bstore,
                    outbound_policy=valid_pol,
                    trade_date="2026-12-18",
                    as_of_utc=ts,
                    run_id="r0-empty-items",
                    transport=lambda r: (
                        200,
                        {},
                        json.dumps(
                            {
                                "choices": [{"finish_reason": "stop", "message": {"content": '{"triage_items":[]}'}}],
                                "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
                            }
                        ).encode("utf-8"),
                    ),
                )
                self.assertEqual(r_empty["status"], "DEGRADED_MODEL_ERROR")
                self.assertEqual(r_empty["reason"], "role0_empty_triage_items")
                res_roles = json.loads(
                    bstore.db.execute("SELECT reserved_roles_json FROM v3_budget_runs WHERE run_id='r0-empty-items'").fetchone()[0]
                )
                self.assertEqual(
                    res_roles,
                    ["role0_event_triage_llm", "role1_analyst_llm", "role2_risk_reviewer_llm"],
                )

                with self.assertRaisesRegex(Invalid, "mixed_record_kind_budget_store_forbidden"):
                    bstore.reserve_run_upfront(
                        run_id="mix-rk",
                        day="2026-12-18",
                        model="deepseek-chat",
                        input_digest="x",
                        record_kind="shadow",
                    )

                long_txt = "电力设备板块投资需求提升" * 10
                for sub_idx, case_mode in enumerate(("long", "nondict", "boom"), start=1):
                    with (
                        V3EventStore(tmp_p / f"r0_ev_{sub_idx}.sqlite3", clock=lambda: instant(ts)) as est_c,
                        V3RoleBudgetStore(tmp_p / f"r0_bd_{sub_idx}.sqlite3", clock=lambda: instant(ts)) as bst_c,
                    ):
                        ev_c = normalize_to_v3_event(
                            source_id="sina_7x24_finance",
                            source_tier="tier_b_fast_news",
                            source_license="sina_finance_public_feed",
                            locator=f"https://zhibo.sina.com.cn/api/zhibo/feed?id={600 + sub_idx}",
                            title=f"电力设备测试事件 {sub_idx}",
                            summary="电网改造需求释放。",
                            published_at=ts,
                            received_at=ts,
                            run_id=f"adv-case-{sub_idx}",
                            impact_sectors=("SW_POWER_EQUIP",),
                            impact_level="high",
                        )
                        est_c.ingest_normalized_events([ev_c])
                        eid_c = est_c.load_events_as_of(ts)[0]["event_id"]

                        if case_mode == "long":
                            r_long = run_role0_triage(
                                event_store=est_c,
                                budget_store=bst_c,
                                outbound_policy=valid_pol,
                                trade_date="2026-12-18",
                                as_of_utc=ts,
                                run_id="r0-long-rat",
                                transport=lambda r, eid_target=eid_c: (
                                    200,
                                    {},
                                    json.dumps(
                                        {
                                            "choices": [
                                                {
                                                    "finish_reason": "stop",
                                                    "message": {
                                                        "content": json.dumps(
                                                            {
                                                                "triage_items": [
                                                                    {
                                                                        "event_id": eid_target,
                                                                        "proposed_impact_level": "high",
                                                                        "proposed_direction": "positive",
                                                                        "proposed_sectors": ["SW_POWER_EQUIP"],
                                                                        "rationale": long_txt,
                                                                    }
                                                                ]
                                                            },
                                                            ensure_ascii=False,
                                                        )
                                                    },
                                                }
                                            ],
                                            "usage": {"prompt_tokens": 10, "completion_tokens": 20, "total_tokens": 30},
                                        }
                                    ).encode("utf-8"),
                                ),
                            )
                            self.assertEqual(r_long["status"], "DEGRADED_MODEL_ERROR")
                            self.assertIn("rationale_length", r_long["reason"])
                        elif case_mode == "nondict":
                            r_nondict = run_role0_triage(
                                event_store=est_c,
                                budget_store=bst_c,
                                outbound_policy=valid_pol,
                                trade_date="2026-12-18",
                                as_of_utc=ts,
                                run_id="r0-nondict-msg",
                                transport=lambda r: (
                                    200,
                                    {},
                                    json.dumps(
                                        {
                                            "choices": [{"finish_reason": "stop", "message": "not_a_dict"}],
                                            "usage": {"prompt_tokens": 10, "completion_tokens": 1, "total_tokens": 11},
                                        }
                                    ).encode("utf-8"),
                                ),
                            )
                            self.assertEqual(r_nondict["reason"], "invalid_role0_message")
                            st_row = bst_c.db.execute(
                                "SELECT status FROM v3_budget_attempts WHERE run_id='r0-nondict-msg'"
                            ).fetchone()
                            self.assertEqual(st_row["status"], "failed_known_usage")
                        else:
                            def boom_tr(req):
                                raise RuntimeError("socket crash")

                            r_boom = run_role0_triage(
                                event_store=est_c,
                                budget_store=bst_c,
                                outbound_policy=valid_pol,
                                trade_date="2026-12-18",
                                as_of_utc=ts,
                                run_id="r0-runtime-err",
                                transport=boom_tr,
                            )
                            self.assertEqual(r_boom["status"], "DEGRADED_MODEL_ERROR")
                            boom_row = bst_c.db.execute(
                                "SELECT status FROM v3_budget_attempts WHERE run_id='r0-runtime-err'"
                            ).fetchone()
                            self.assertEqual(boom_row["status"], "unknown_usage")

            # 7. P1-06: drill ACK does NOT suppress formal reminder & normal evidence_merged keeps revision unchanged
            ack_clk = [instant(ts)]
            with V3EventStore(tmp_p / "ack_iso.sqlite3", clock=lambda: ack_clk[0]) as estore:
                ev_future_f = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/f1.htm",
                    title="美联储货币政策声明",
                    summary="预定召开货币政策会议。",
                    published_at=ts,
                    received_at=ts,
                    run_id="r-ack",
                    subject="FED",
                    action="fomc",
                    object_name="RATE",
                    report_period="2026-Q4",
                    raw_time_span="2026-12-23",
                    event_date="2026-12-23",
                    date_precision="exact_day",
                    impact_sectors=("SW_NON_BANK_FIN",),
                    impact_level="high",
                    record_kind="formal",
                )
                ev_future_d = dict(ev_future_f, record_kind="drill", event_id="ev-drill-1")
                ing_f = estore.ingest_normalized_events([ev_future_f], record_kind="formal")
                fid = ing_f["touched_event_ids"][0]
                estore.ingest_normalized_events([ev_future_d], record_kind="drill")

                ev_future_f2 = normalize_to_v3_event(
                    source_id="hkex_news",
                    source_tier="tier_a_official",
                    source_license="hkex_public_official",
                    locator="https://www.hkex.com.hk/news/f2",
                    title="美联储货币政策声明补充",
                    summary="同议程补充。",
                    published_at=ts,
                    received_at="2026-12-18T08:15:00Z",
                    run_id="r-ack2",
                    subject="FED",
                    action="fomc",
                    object_name="RATE",
                    report_period="2026-Q4",
                    raw_time_span="2026-12-23",
                    event_date="2026-12-23",
                    date_precision="exact_day",
                    impact_sectors=("SW_NON_BANK_FIN",),
                    impact_level="high",
                    record_kind="formal",
                )
                ack_clk[0] = instant("2026-12-18T08:15:00Z")
                estore.ingest_normalized_events([ev_future_f2], record_kind="formal")
                self.assertEqual(estore.load_events_as_of("2026-12-18T09:00:00Z")[0]["revision"], 1)

                # P2-03: ACK referencing nonexistent (record_kind, event_id, revision) rejected; matching drill ACK passes
                ack_clk[0] = instant("2026-12-18T08:20:00Z")
                with self.assertRaisesRegex(Invalid, "ack_revision_not_found"):
                    estore.record_reminder_acks(
                        items=[{"event_id": fid, "revision": 1, "trigger_reasons": ["drill"]}],
                        broadcast_date="2026-12-18",
                        run_id="ack-drill-bad",
                        acked_at_utc="2026-12-18T08:20:00Z",
                        record_kind="drill",
                    )
                estore.record_reminder_acks(
                    items=[{"event_id": "ev-drill-1", "revision": 1, "trigger_reasons": ["drill"]}],
                    broadcast_date="2026-12-18",
                    run_id="ack-drill",
                    acked_at_utc="2026-12-18T08:20:00Z",
                    record_kind="drill",
                )
                rem_f = estore.query_due_reminders("2026-12-18", cal, as_of_utc="2026-12-18T09:00:00Z", record_kind="formal")
                self.assertEqual(len(rem_f["due_reminders"]), 1)

            # 8. Regression guard from live run: 16-hex SHA digest containing 6 decimal digits (e.g. ev3-5e90d000132dcefa) MUST NOT false-positive as a stock code!
            with (
                V3EventStore(tmp_p / "hex_eid_ev.sqlite3", clock=lambda: instant(ts)) as est_hex,
                V3RoleBudgetStore(tmp_p / "hex_eid_bd.sqlite3", clock=lambda: instant(ts)) as bst_hex,
            ):
                ev_hex = dict(ev_base, event_id="ev3-5e90d000132dcefa")
                est_hex.ingest_normalized_events([ev_hex])
                r_hex = run_role0_triage(
                    event_store=est_hex,
                    budget_store=bst_hex,
                    outbound_policy=valid_pol,
                    trade_date="2026-12-18",
                    as_of_utc=ts,
                    run_id="r0-hex-eid",
                    transport=lambda r: (
                        200,
                        {},
                        json.dumps(
                            {
                                "choices": [
                                    {
                                        "finish_reason": "stop",
                                        "message": {
                                            "content": json.dumps(
                                                {
                                                    "triage_items": [
                                                        {
                                                            "event_id": "ev3-5e90d000132dcefa",
                                                            "proposed_impact_level": "high",
                                                            "proposed_direction": "positive",
                                                            "proposed_sectors": ["SW_POWER_EQUIP"],
                                                            "rationale": "电网设备需求持续增长。",
                                                        }
                                                    ]
                                                },
                                                ensure_ascii=False,
                                            )
                                        },
                                    }
                                ],
                                "usage": {"prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20},
                            }
                        ).encode("utf-8"),
                    ),
                )
                self.assertEqual(r_hex["status"], "OK")

    def test_round2_event_security_nfkc_pit_bls_and_3role_budget_fixes(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            ts = "2026-12-18T08:00:00Z"

            # 1. P0-01 & P0-02 & P1-02: CJK leak regex, strict event_id, secret reflection in HTTP 200, NFKC fullwidth CNINFO strip (preserving entity name), duplicate normalized license keys, recipient hard-lock
            self.assertEqual(
                strip_stock_codes_for_sector_aggregation("［６００５１９　贵州茅台］ ６００５１９．ＳＨ 发布"),
                "贵州茅台 - [相关标的] 发布",
            )
            self.assertTrue(_V3_LEAK_RE.search("中文sk-secret12345678"))
            self.assertTrue(_scan_role0_prompt_clean([{"event_id": "600519.SH", "title": "测试", "summary": "摘要"}]))
            self.assertFalse(_scan_role0_prompt_clean([{"event_id": "ev3-0123456789abcdef", "title": "电力政策", "summary": "摘要"}]))

            dup_pol = default_v3_outbound_policy_dict(allow_external_model_input=True)
            dup_pol["licenses"][" sina_finance_public_feed "] = dict(dup_pol["licenses"]["sina_finance_public_feed"])
            with self.assertRaisesRegex(Invalid, "duplicate_normalized_license_key"):
                load_v3_outbound_policy(dup_pol)
            with self.assertRaisesRegex(Invalid, "unsupported_role0_recipient"):
                evaluate_role0_outbound_gate([], default_v3_outbound_policy_dict(allow_external_model_input=True), expected_recipient="other_api")

            # 2. P0-03 & P0-04: Future/negated cues must NOT trigger pos or has_occ; BLS NaN rejected & estimated 20th never auto-confirmed
            d_neg1, _, occ_neg1 = infer_direction_and_cues("项目尚未获批准", "相关补贴尚未获批准落地")
            d_neg2, _, occ_neg2 = infer_direction_and_cues("补贴政策未通过", "方案未通过评审")
            _, _, occ_fut = infer_direction_and_cues("公告：将于2026-12-21召开大会", "会议将于2026-12-21召开")
            self.assertNotEqual(d_neg1, "positive")
            self.assertFalse(occ_neg1)
            self.assertNotEqual(d_neg2, "positive")
            self.assertFalse(occ_neg2)
            self.assertFalse(occ_fut)

            bls_bad_body = json.dumps(
                {
                    "status": "REQUEST_SUCCEEDED",
                    "Results": {
                        "series": [
                            {
                                "seriesID": "CUUR0000SA0",
                                "data": [
                                    {"year": "2026", "period": "M10", "periodName": "October", "value": "NaN"},
                                    {"year": "2026", "period": "M10", "periodName": "October", "value": "315.2"},
                                ],
                            }
                        ]
                    },
                }
            ).encode("utf-8")
            m_obs, m_evs = parse_bls_api_observations(bls_bad_body, received_at="2026-12-18T08:00:00Z", run_id="bls-chk")
            self.assertEqual(len(m_obs), 1)
            self.assertEqual(m_obs[0]["value"], "315.2")
            self.assertEqual(m_evs[0]["date_precision"], "month_conservative_estimate")
            self.assertFalse(m_evs[0]["has_occurrence_cue"])

            # 3. P0-03 & P1-07: store rejects sec_edgar, unauthorized tier A, forged exact_4tuple; out-of-order early evidence & summary digest differentiation; BLS estimate NOT auto-confirmed
            with V3EventStore(tmp_p / "r2_ev.sqlite3", clock=lambda: instant("2026-12-18T11:00:00Z")) as estore:
                with self.assertRaisesRegex(Invalid, "forbidden_source_id"):
                    estore.ingest_normalized_events([{"source_id": "sec_edgar", "source_tier": "tier_a_official", "source_license": "x", "locator": "l", "title": "t", "published_at": ts, "received_at": ts, "canonical_key": "ck", "evidence_id": "e1"}])
                with self.assertRaisesRegex(Invalid, "unauthorized_tier_a_source"):
                    estore.ingest_normalized_events([{"source_id": "random_blog", "source_tier": "tier_a_official", "source_license": "x", "locator": "l", "title": "t", "published_at": ts, "received_at": ts, "canonical_key": "ck", "evidence_id": "e1"}])
                estore.ingest_normalized_events(m_evs)
                bls_res = resolve_tier_a_events(estore, trade_date="2026-12-18", as_of_utc="2026-12-18T08:00:00Z")
                self.assertEqual(bls_res["auto_confirmed_count"], 0)

                # Same title/locator with different summary must NOT collide; out-of-order early evidence arrives AFTER 10:00Z
                later = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/ooo.htm",
                    title="FOMC声明",
                    summary="十点补充摘要。",
                    published_at="2026-12-18T06:00:00Z",
                    received_at="2026-12-18T10:00:00Z",
                    run_id="r-late",
                    subject="FED",
                    action="fomc",
                    object_name="RATE_OOO",
                    report_period="2026-12",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=("SW_COMPUTER",),
                    impact_level="high",
                )
                earlier = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/ooo.htm",
                    title="FOMC声明",
                    summary="七点初始摘要。",
                    published_at="2026-12-18T06:00:00Z",
                    received_at="2026-12-18T07:00:00Z",
                    run_id="r-early",
                    subject="FED",
                    action="fomc",
                    object_name="RATE_OOO",
                    report_period="2026-12",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=("SW_BANK",),
                    impact_level="medium",
                )
                self.assertNotEqual(later["evidence_id"], earlier["evidence_id"])
                estore.ingest_normalized_events([later, earlier])
                as08 = [e for e in estore.load_events_as_of("2026-12-18T08:00:00Z") if e["object_name"] == "RATE_OOO"][0]
                self.assertEqual(as08["impact_sectors"], ["SW_BANK"])
                self.assertEqual(as08["impact_level"], "medium")
                as10 = [e for e in estore.load_events_as_of("2026-12-18T10:30:00Z") if e["object_name"] == "RATE_OOO"][0]
                self.assertEqual(as10["impact_sectors"], ["SW_BANK", "SW_COMPUTER"])

                # P0-05: apply_human_event_decision before first_received / before latest state fails; idempotent repeat returns IDEMPOTENT_SKIP
                eid_ooo = as10["event_id"]
                with self.assertRaisesRegex(Invalid, "human_decision_before_event_received"):
                    apply_human_event_decision(estore, event_id=eid_ooo, action="confirm", trade_date="2026-12-18", as_of_utc="2026-12-18T06:00:00Z", direction="neutral", actual_event_date="2026-12-18")
                with self.assertRaisesRegex(Invalid, "human_decision_before_latest_state"):
                    apply_human_event_decision(estore, event_id=eid_ooo, action="confirm", trade_date="2026-12-18", as_of_utc="2026-12-18T09:00:00Z", direction="neutral", actual_event_date="2026-12-18")
                dec1 = apply_human_event_decision(estore, event_id=eid_ooo, action="confirm", trade_date="2026-12-18", as_of_utc="2026-12-18T11:00:00Z", direction="neutral", actual_event_date="2026-12-18")
                self.assertEqual(dec1["status"], "OK")
                dec2 = apply_human_event_decision(estore, event_id=eid_ooo, action="confirm", trade_date="2026-12-18", as_of_utc="2026-12-18T12:00:00Z", direction="neutral", actual_event_date="2026-12-18")
                self.assertEqual(dec2["status"], "IDEMPOTENT_SKIP")

                # Live deadline phrases normalized by v2_event_ingest MUST ingest cleanly and stay needs_verification
                ev_deadline = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/dl1.htm",
                    title="政策征求意见截止提醒",
                    summary="监管文件将于月底前完成意见征集。",
                    published_at=ts,
                    received_at=ts,
                    run_id="r-deadline",
                    impact_sectors=("SW_NON_BANK_FIN",),
                )
                self.assertEqual(ev_deadline["date_precision"], "deadline")
                ing_dl = estore.ingest_normalized_events([ev_deadline])
                self.assertEqual(ing_dl["created_events"], 1)
                dl_row = next(e for e in estore.load_events_as_of(ts) if e["event_id"] == ing_dl["touched_event_ids"][0])
                self.assertEqual(dl_row["effective_date_precision"], "deadline")
                self.assertTrue(dl_row["needs_verification"])

            # 4. P0-06 & P1-09: V2 RO non-leakage on sectors/conflict/date_range + shadow/missing-run_mode V1 filter + formal vs shadow V2 import
            v2_pit_db = tmp_p / "v2_pit_chk.sqlite3"
            with V2EventStore(v2_pit_db) as v2s:
                v2s.db.execute("BEGIN IMMEDIATE")
                v2s.db.execute(
                    """
                    INSERT INTO v2_events (
                        event_id, canonical_key, status, impact_level, title, summary,
                        raw_time_span, event_date, event_date_end, date_precision, impact_sectors_json,
                        revision, has_conflict, needs_verification, resonance_eligible,
                        is_active, first_received_at, last_updated_at, referenced_run_ids_json
                    ) VALUES (
                        'ev2-pit1', 'ck-pit1', 'needs_verification', 'high',
                        '光伏行业协会召开研讨会', '光伏组件产能研讨。',
                        '2026-12-10~2026-12-12', '2026-12-12', '2026-12-12', 'date_range', '["SW_POWER_EQUIP", "SW_COMPUTER"]',
                        2, 1, 1, 0, 1, '2026-12-10T06:00:00Z', '2026-12-10T09:00:00Z', '["r-v2"]'
                    )
                    """
                )
                v2s.db.execute(
                    """
                    INSERT INTO v2_event_evidence (
                        event_id, evidence_id, source_id, source_license, locator,
                        title, summary, raw_time_span, source_timezone, published_at,
                        received_at, parsed_event_date, parsed_date_precision, run_id, ingested_at
                    ) VALUES (
                        'ev2-pit1', 'eev-early', 'fed_press', 'fed_public_official', 'https://www.federalreserve.gov/1',
                        '光伏产业座谈会通知', '讨论光伏产能。', '2026-12-10~2026-12-12', 'Asia/Shanghai',
                        '2026-12-10T05:30:00Z', '2026-12-10T06:00:00Z', '2026-12-10', 'date_range', 'r-v2', '2026-12-10T06:00:00Z'
                    )
                    """
                )
                v2s.db.execute(
                    """
                    INSERT INTO v2_event_evidence (
                        event_id, evidence_id, source_id, source_license, locator,
                        title, summary, raw_time_span, source_timezone, published_at,
                        received_at, parsed_event_date, parsed_date_precision, run_id, ingested_at
                    ) VALUES (
                        'ev2-pit1', 'eev-late', 'fed_press', 'fed_public_official', 'https://www.federalreserve.gov/2',
                        '半导体算力并网公告', '算力需求爆发日期调整。', '2026-12-12', 'Asia/Shanghai',
                        '2026-12-10T08:30:00Z', '2026-12-10T09:00:00Z', '2026-12-12', 'exact_day', 'r-v2', '2026-12-10T09:00:00Z'
                    )
                    """
                )
                v2s.db.execute(
                    """
                    INSERT INTO v2_event_revisions (
                        event_id, revision, change_type, old_event_date, new_event_date,
                        old_status, new_status, effective_received_at, detail_json, recorded_at
                    ) VALUES (
                        'ev2-pit1', 2, 'conflict_flagged', '2026-12-10', '2026-12-12',
                        'upcoming', 'needs_verification', '2026-12-10T09:00:00Z', '{}', '2026-12-10T09:00:00Z'
                    )
                    """
                )
                v2s.db.execute("COMMIT")

            v1_no_col = tmp_p / "v1_no_col.sqlite3"
            with closing(sqlite3.connect(v1_no_col)) as c, c:
                c.execute("CREATE TABLE multi_news_items (id INTEGER PRIMARY KEY, source_id TEXT, item_url TEXT, title TEXT, published_at TEXT, retrieved_at TEXT)")
                c.execute("INSERT INTO multi_news_items VALUES (1, 'fed_press', 'https://www.federalreserve.gov/x.htm', 'X', '2026-12-10T01:00:00Z', '2026-12-10T02:00:00Z')")

            with V3EventStore(tmp_p / "r2_imp.sqlite3") as estore:
                imp_f = estore.import_from_v2_event_db(v2_pit_db, record_kind="formal")
                imp_s = estore.import_from_v2_event_db(v2_pit_db, record_kind="shadow")
                self.assertEqual(imp_f["imported_events"], 1)
                self.assertEqual(imp_s["imported_events"], 1)
                pit07 = estore.load_events_as_of("2026-12-10T07:00:00Z", record_kind="formal")[0]
                self.assertNotIn("SW_COMPUTER", pit07["impact_sectors"])
                self.assertEqual(pit07["effective_date_precision"], "date_range")
                self.assertFalse(pit07["effective_conflict"])
                pit09 = estore.load_events_as_of("2026-12-10T09:00:00Z", record_kind="formal")[0]
                self.assertIn("SW_COMPUTER", pit09["impact_sectors"])
                self.assertTrue(pit09["effective_conflict"])

                imp_v1_sh = import_v1_news_evidence_db(v1_no_col, event_store=estore, record_kind="shadow")
                self.assertEqual(imp_v1_sh["skipped_non_live_v1_rows"], 1)
                self.assertEqual(imp_v1_sh["events_ingested"]["created_events"], 0)

            # 5. P0-10 & P1-05 & P1-06: Budget cap lock, Role 0 keeps 3-role formal run 'reserved' so Role 1/2 can claim, HTTP 200 secret reflection & partial counts
            clock_box = {"now": instant(ts)}
            with (
                V3EventStore(tmp_p / "r2_r0_ev.sqlite3", clock=lambda: clock_box["now"]) as est_r0,
                V3RoleBudgetStore(tmp_p / "r2_r0_bd.sqlite3", clock=lambda: clock_box["now"]) as bst_r0,
            ):
                with self.assertRaisesRegex(Invalid, "invalid_or_excessive_daily_budget"):
                    bst_r0.reserve_run_upfront(run_id="cap-bypass", day="2026-12-18", model="deepseek-chat", input_digest="d", max_calls_per_day=DEFAULT_MAX_CALLS_PER_DAY + 5)

                evs_r0 = [
                    normalize_to_v3_event(
                        source_id="sina_7x24_finance",
                        source_tier="tier_b_fast_news",
                        source_license="sina_finance_public_feed",
                        locator=f"https://zhibo.sina.com.cn/api/zhibo/feed?id={800 + k}",
                        title=f"电力电网板块利好快讯 {k}",
                        summary="特高压投资加码。",
                        published_at=ts,
                        received_at=ts,
                        run_id="p15",
                        impact_sectors=("SW_POWER_EQUIP",),
                        impact_level="high",
                    )
                    for k in (1, 2)
                ]
                est_r0.ingest_normalized_events(evs_r0)
                eids_r0 = [e["event_id"] for e in est_r0.load_events_as_of(ts)]
                pol = default_v3_outbound_policy_dict(allow_external_model_input=True)

                # Secret reflection in HTTP 200 response body blocked before parser
                with patch.dict("os.environ", {"DEEPSEEK_API_KEY": "sk-supersecretkeyvalue123456"}):
                    sec_res = run_role0_triage(
                        event_store=est_r0,
                        budget_store=bst_r0,
                        outbound_policy=pol,
                        trade_date="2026-12-18",
                        as_of_utc=ts,
                        run_id="r0-sec-refl",
                        transport=lambda r: (200, {"X-Leak": "sk-supersecretkeyvalue123456"}, b"{}"),
                    )
                self.assertEqual(sec_res["reason"], "secret_reflected")

                # Partial Role 0 response on fresh store -> PARTIAL_OK, triaged_count=1, unassessed_count=1, and Role 1 can still claim!
                with (
                    V3EventStore(tmp_p / "r2_part_ev.sqlite3", clock=lambda: clock_box["now"]) as est_p,
                    V3RoleBudgetStore(tmp_p / "r2_part_bd.sqlite3", clock=lambda: clock_box["now"]) as bst_p,
                ):
                    est_p.ingest_normalized_events(evs_r0)
                    part_eids = [e["event_id"] for e in est_p.load_events_as_of(ts)]
                    part_res = run_role0_triage(
                        event_store=est_p,
                        budget_store=bst_p,
                        outbound_policy=pol,
                        trade_date="2026-12-18",
                        as_of_utc=ts,
                        run_id="r0-partial-3role",
                        transport=lambda r, target_id=part_eids[0]: (
                            200,
                            {},
                            json.dumps(
                                {
                                    "choices": [
                                        {
                                            "finish_reason": "stop",
                                            "message": {
                                                "content": json.dumps(
                                                    {
                                                        "triage_items": [
                                                            {
                                                                "event_id": target_id,
                                                                "proposed_impact_level": "high",
                                                                "proposed_direction": "positive",
                                                                "proposed_sectors": ["SW_POWER_EQUIP"],
                                                                "rationale": "特高压建设景气度上行。",
                                                            }
                                                        ]
                                                    },
                                                    ensure_ascii=False,
                                                )
                                            },
                                        }
                                    ],
                                    "usage": {"prompt_tokens": 20, "completion_tokens": 20, "total_tokens": 40},
                                }
                            ).encode("utf-8"),
                        ),
                    )
                    self.assertEqual(part_res["status"], "PARTIAL_OK")
                    self.assertEqual(part_res["triaged_count"], 1)
                    self.assertEqual(part_res["unassessed_count"], 1)
                    c1 = bst_p.claim_attempt(run_id="r0-partial-3role", role="role1_analyst_llm", attempt=1)
                    self.assertEqual(c1["role"], "role1_analyst_llm")
                    bst_p.settle_attempt(run_id="r0-partial-3role", role="role1_analyst_llm", attempt=1, status="failed_unbilled", reason="ok")
                    clock_box["now"] = instant("2026-12-19T08:00:00Z")
                    with self.assertRaisesRegex(Invalid, "budget_day_rollover_aborted"):
                        bst_p.claim_attempt(run_id="r0-partial-3role", role="role2_risk_reviewer_llm", attempt=1)

    def test_round3_event_resolution_and_security_defenses(self):
        from market_intelligence import v3_event_resolution as ev_res_mod
        from market_intelligence.v2_event_ingest import NormalizedEventCandidate
        cal = build_builtin_v3_calendar()
        pol = default_v3_outbound_policy_dict(allow_external_model_input=True)

        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)

            # 1. P0-02 + P1-02: Private IPs (fullwidth NFKC), Bearer, intranet, repo paths, 200xxx/900xxx, strict v2imp UUID
            self.assertEqual(strip_stock_codes_for_sector_aggregation("９００９０１．ＳＨ 公告 ２００００１．ＳＺ 事项"), "[相关标的] 公告 [相关标的] 事项")
            for leak_text in (
                "\uff11\uff10\uff0e\uff10\uff0e\uff10\uff0e\uff11",
                "172.16.0.1",
                "192.168.1.50",
                "Bearer tok_secret_999",
                "market_intelligence/v3_sources.py",
                "db.internal.local",
                "\uff12\uff10\uff10\uff10\uff10\uff11\uff0e\uff33\uff3a",
            ):
                hits = _scan_role0_prompt_clean([{"event_id": "ev3-0123456789abcdef", "title": leak_text}])
                self.assertTrue(hits, f"Expected leak hit for {leak_text!r}")
            self.assertTrue(_scan_role0_prompt_clean([{"event_id": "v2imp-formal-not_a_uuid", "title": "安全行业快讯"}]))
            self.assertEqual(
                _scan_role0_prompt_clean([{"event_id": "v2imp-formal-01234567-89ab-cdef-0123-456789abcdef", "title": "电力行业景气回升"}]),
                [],
            )

            # 2. P0-03 + R3-P1-10: Negated/future cues NEVER confirm or go positive; 4-tuple bypass blocked; CNINFO future date & FOMC/NVIDIA 4-tuples
            for bad_title in ("本次补贴不通过", "扩产尚待批准", "公司明日召开会议", "The deal was never approved"):
                d_val, _, occ_val = infer_direction_and_cues(bad_title, bad_title)
                self.assertFalse(occ_val, bad_title)
                self.assertNotEqual(d_val, "positive", bad_title)

            with V3EventStore(tmp_p / "r3_p003.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as est3:
                for idx, bad_title in enumerate(("本次补贴不通过", "扩产尚待批准", "公司明日召开会议", "The deal was never approved")):
                    ev_neg = normalize_to_v3_event(
                        source_id="fed_press",
                        source_tier="tier_a_official",
                        source_license="fed_public_official",
                        locator=f"https://www.federalreserve.gov/newsevents/pressreleases/neg{idx}.htm",
                        title=bad_title,
                        summary=bad_title,
                        published_at="2026-12-18T06:00:00Z",
                        received_at="2026-12-18T08:00:00Z",
                        run_id="r3-neg",
                        subject="Gov",
                        action="review",
                        object_name=f"Policy{idx}",
                        report_period="2026-12",
                        raw_time_span="2026-12-18",
                        event_date="2026-12-18",
                        date_precision="exact_day",
                    )
                    est3.ingest_normalized_events([ev_neg])

                ev_4t = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/r3f4a.htm",
                    title="FOMC meeting scheduled on 2026-12-18",
                    summary="Schedule notice",
                    published_at="2026-12-17T06:00:00Z",
                    received_at="2026-12-17T08:00:00Z",
                    run_id="r3-4t",
                    subject="FOMC",
                    action="rate_decision",
                    object_name="fed_funds",
                    report_period="2026-12",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    direction="positive",
                )
                est3.ingest_normalized_events([ev_4t])
                spoof_occ = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/r3f4b.htm",
                    title="Federal Reserve approved rate cut",
                    summary="Approved decision",
                    published_at="2026-12-18T07:00:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    run_id="r3-4t2",
                    subject="FOMC",
                    action="rate_decision",
                    object_name="fed_funds",
                    report_period=None,
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                )
                spoof_occ["canonical_key"] = ev_4t["canonical_key"]
                with self.assertRaisesRegex(Invalid, "canonical_key_mismatch_with_4tuple"):
                    est3.ingest_normalized_events([spoof_occ])

                r_ta = resolve_tier_a_events(est3, trade_date="2026-12-18", as_of_utc="2026-12-18T09:00:00Z")
                self.assertEqual(r_ta["auto_confirmed_count"], 0)

                # R3-P1-10: Official timing extraction & FOMC / NVIDIA unambiguous 4-tuples
                _, cn_evs = parse_official_source_body(
                    "cninfo_disclosure",
                    json.dumps(
                        {
                            "announcements": [
                                {
                                    "secCode": "002371",
                                    "secName": "北方华创",
                                    "announcementTitle": "关于将于2026年12月28日召开临时股东大会的通知",
                                    "announcementTime": 1797552000000,
                                    "adjunctUrl": "finalpage/2026-12-18/x.PDF",
                                }
                            ]
                        },
                        ensure_ascii=False,
                    ).encode("utf-8"),
                    received_at="2026-12-18T09:00:00Z",
                    run_id="r3-cninfo-future",
                )
                self.assertEqual(cn_evs[0]["event_date"], "2026-12-28")
                _, fed_evs = parse_official_source_body(
                    "fed_press",
                    b'<?xml version="1.0" encoding="utf-8"?><rss version="2.0"><channel><title>Fed</title><item><title>Federal Reserve issues FOMC statement</title><link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218a.htm</link><pubDate>Fri, 18 Dec 2026 14:00:00 GMT</pubDate></item></channel></rss>',
                    received_at="2026-12-18T14:05:00Z",
                    run_id="r3-fed-4t",
                )
                self.assertTrue(fed_evs[0]["exact_4tuple"])
                self.assertEqual(fed_evs[0]["report_period"], "2026-12")
                _, nv_evs = parse_official_source_body(
                    "nvidia_ir",
                    b'<?xml version="1.0" encoding="utf-8"?><rss version="2.0"><channel><title>NV</title><item><title>NVIDIA Announces Financial Results for Third Quarter Fiscal 2027</title><link>https://nvidianews.nvidia.com/news/q3fy27</link><pubDate>Fri, 18 Dec 2026 14:00:00 GMT</pubDate></item></channel></rss>',
                    received_at="2026-12-18T14:05:00Z",
                    run_id="r3-nv-4t",
                )
                self.assertTrue(nv_evs[0]["exact_4tuple"])
                self.assertEqual(nv_evs[0]["report_period"], "FY2027Q3")

            # 3. P0-05 + P2-03: apply_human_event_decision cutoff_sh_date, confirmed immutability, ACK revision cutoff
            est5_clk = [instant("2026-12-18T08:00:00Z")]
            with V3EventStore(tmp_p / "r3_p005.sqlite3", clock=lambda: est5_clk[0]) as est5:
                ev_h = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=9901",
                    title="电网设备会议预告",
                    summary="预定2026年12月21日召开。",
                    published_at="2026-12-18T06:00:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    run_id="r3-h",
                    raw_time_span="2026-12-21",
                    event_date="2026-12-21",
                    date_precision="exact_day",
                    impact_sectors=("SW_POWER_EQUIP",),
                    impact_level="high",
                    direction="positive",
                )
                est5.ingest_normalized_events([ev_h])
                eid_h = est5.load_events_as_of("2026-12-18T08:00:00Z")[0]["event_id"]
                with self.assertRaisesRegex(Invalid, "actual_event_date_after_cutoff_date"):
                    apply_human_event_decision(
                        est5,
                        event_id=eid_h,
                        action="confirm",
                        trade_date="2026-12-21",
                        as_of_utc="2026-12-18T08:00:00Z",
                        direction="positive",
                        actual_event_date="2026-12-21",
                    )
                est5_clk[0] = instant("2026-12-18T11:00:00Z")
                res_rs = apply_human_event_decision(
                    est5,
                    event_id=eid_h,
                    action="reschedule",
                    trade_date="2026-12-18",
                    as_of_utc="2026-12-18T11:00:00Z",
                    rescheduled_date="2026-12-22",
                )
                self.assertEqual(res_rs["revision"], 2)
                with self.assertRaisesRegex(Invalid, "ack_revision_not_found_at_cutoff"):
                    est5.record_reminder_acks(
                        items=[{"event_id": eid_h, "revision": 2, "trigger_reasons": ["initial_broadcast"]}],
                        broadcast_date="2026-12-18",
                        run_id="early-ack",
                        acked_at_utc="2026-12-18T09:00:00Z",
                    )
                est5_clk[0] = instant("2026-12-18T11:30:00Z")
                apply_human_event_decision(
                    est5,
                    event_id=eid_h,
                    action="confirm",
                    trade_date="2026-12-18",
                    as_of_utc="2026-12-18T11:30:00Z",
                    direction="positive",
                    actual_event_date="2026-12-18",
                )
                est5_clk[0] = instant("2026-12-18T12:00:00Z")
                with self.assertRaisesRegex(Invalid, "cannot_cancel_confirmed_event"):
                    apply_human_event_decision(
                        est5,
                        event_id=eid_h,
                        action="cancel",
                        trade_date="2026-12-18",
                        as_of_utc="2026-12-18T12:00:00Z",
                    )
                with self.assertRaisesRegex(Invalid, "cannot_reschedule_confirmed_event"):
                    apply_human_event_decision(
                        est5,
                        event_id=eid_h,
                        action="reschedule",
                        trade_date="2026-12-18",
                        as_of_utc="2026-12-18T12:00:00Z",
                        rescheduled_date="2026-12-25",
                    )

            # 4. P1-07->P0: Out-of-order 10:00 unlicensed -> 08:00 licensed + 09->10->07 + post-confirm out-of-order preservation
            est7_clk = [instant("2026-12-18T10:00:00Z")]
            with (
                V3EventStore(tmp_p / "r3_p107.sqlite3", clock=lambda: est7_clk[0]) as est7,
                V3RoleBudgetStore(tmp_p / "r3_b107.sqlite3", clock=lambda: est7_clk[0]) as bst7,
            ):
                ev_late_unlic = normalize_to_v3_event(
                    source_id="wallstreetcn_lives",
                    source_tier="tier_b_fast_news",
                    source_license="unlicensed_secret_feed",
                    locator="https://wallstreetcn.com/live/unlic10",
                    title="十点绝密未经许可标题",
                    summary="十点未经许可摘要内容",
                    published_at="2026-12-18T09:50:00Z",
                    received_at="2026-12-18T10:00:00Z",
                    run_id="r10",
                    subject="Grid",
                    action="invest",
                    object_name="UHV",
                    report_period="2026-12",
                    raw_time_span="2026-12-22",
                    event_date="2026-12-22",
                    date_precision="exact_day",
                    impact_sectors=("SW_POWER_EQUIP",),
                    impact_level="high",
                )
                ev_early_lic = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=808",
                    title="八点公开许可特高压建设消息",
                    summary="八点公开摘要内容",
                    published_at="2026-12-18T07:50:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    run_id="r08",
                    subject="Grid",
                    action="invest",
                    object_name="UHV",
                    report_period="2026-12",
                    raw_time_span="2026-12-22",
                    event_date="2026-12-22",
                    date_precision="exact_day",
                    impact_sectors=("SW_POWER_EQUIP",),
                    impact_level="medium",
                )
                est7.ingest_normalized_events([ev_late_unlic])
                est7.ingest_normalized_events([ev_early_lic])
                vis_09 = est7.load_events_as_of("2026-12-18T09:00:00Z")
                self.assertEqual(vis_09[0]["title"], "八点公开许可特高压建设消息")
                self.assertEqual(vis_09[0]["summary"], "八点公开摘要内容")
                gate_09 = evaluate_role0_outbound_gate(vis_09, pol)
                self.assertTrue(gate_09["allow_llm"])
                self.assertEqual(gate_09["allowed_events"][0]["title"], "八点公开许可特高压建设消息")
                self.assertNotIn("十点绝密未经许可标题", json.dumps(gate_09["allowed_events"], ensure_ascii=False))
                self.assertNotIn("十点未经许可摘要内容", json.dumps(gate_09["allowed_events"], ensure_ascii=False))
                r0_stale = run_role0_triage(
                    event_store=est7,
                    budget_store=bst7,
                    outbound_policy=pol,
                    trade_date="2026-12-18",
                    as_of_utc="2026-12-18T09:00:00Z",
                    run_id="r0-pit-stale",
                    transport=lambda _r: (_ for _ in ()).throw(AssertionError("obsolete_cutoff_must_not_dispatch")),
                )
                self.assertEqual(r0_stale["status"], "NO_PENDING_EVENTS")
                posted_bodies: list[str] = []
                def cap_tr(req):
                    posted_bodies.append(req["body"].decode("utf-8"))
                    eid_x = vis_09[0]["event_id"]
                    return (
                        200,
                        {},
                        json.dumps(
                            {
                                "choices": [{"finish_reason": "stop", "message": {"content": json.dumps({"triage_items": [{"event_id": eid_x, "proposed_impact_level": "medium", "proposed_direction": "neutral", "proposed_sectors": ["SW_POWER_EQUIP"], "rationale": "公开消息初筛通过。"}]}, ensure_ascii=False)}}],
                                "usage": {"prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20},
                            }
                        ).encode("utf-8"),
                    )
                r0_pit = run_role0_triage(
                    event_store=est7,
                    budget_store=bst7,
                    outbound_policy=pol,
                    trade_date="2026-12-18",
                    as_of_utc="2026-12-18T10:00:00Z",
                    run_id="r0-pit-lic",
                    transport=cap_tr,
                )
                self.assertEqual(r0_pit["status"], "OK")
                self.assertEqual(r0_pit["stripped_licenses"], ["unlicensed_secret_feed"])
                self.assertNotIn("十点绝密未经许可标题", posted_bodies[0])
                self.assertNotIn("十点未经许可摘要内容", posted_bodies[0])

                # Post-confirm 11:00 followed by late arrival of 07:00 evidence preserves BOTH 09:00 high impact & >=11:00 confirmed state
                est7_clk[0] = instant("2026-12-18T11:00:00Z")
                apply_human_event_decision(
                    est7,
                    event_id=vis_09[0]["event_id"],
                    action="confirm",
                    trade_date="2026-12-18",
                    as_of_utc="2026-12-18T11:00:00Z",
                    direction="positive",
                    actual_event_date="2026-12-18",
                )
                est7_clk[0] = instant("2026-12-18T12:00:00Z")
                ev_07 = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=707",
                    title="七点补充高影响新能源信号",
                    summary="补充新能源板块证据",
                    published_at="2026-12-18T06:50:00Z",
                    received_at="2026-12-18T07:00:00Z",
                    run_id="r07",
                    subject="Grid",
                    action="invest",
                    object_name="UHV",
                    report_period="2026-12",
                    raw_time_span="2026-12-22",
                    event_date="2026-12-22",
                    date_precision="exact_day",
                    impact_sectors=("SW_ELECTRONICS",),
                    impact_level="high",
                )
                est7.ingest_normalized_events([ev_07])
                v_09_after = est7.load_events_as_of("2026-12-18T09:00:00Z")[0]
                v_11_after = est7.load_events_as_of("2026-12-18T11:30:00Z")[0]
                self.assertEqual(v_09_after["impact_level"], "high")
                self.assertIn("SW_ELECTRONICS", v_09_after["impact_sectors"])
                self.assertEqual(v_09_after["effective_status"], "needs_verification")
                self.assertEqual(v_11_after["effective_status"], "confirmed")

            # 5. P0-06 + R3-P0-12 + R3-P0-11 + P1-09: V2 migration raw_time_span/confirmed_anchor/sec_edgar + V1 backdate & daily_store_mode
            v2_mig = tmp_p / "v2_mig.sqlite3"
            with V2EventStore(v2_mig) as v2e:
                c_resched = NormalizedEventCandidate(
                    evidence_id="e_rs_1",
                    source_id="sina_7x24_finance",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=11",
                    title="政策发布预告",
                    summary="预定23日",
                    source_timezone="Asia/Shanghai",
                    published_at="2026-12-18T07:30:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    raw_time_span="2026-12-23",
                    event_date="2026-12-23",
                    event_date_end=None,
                    date_precision="exact_day",
                    subject="PBoC",
                    action="briefing",
                    object_name="policy",
                    report_period="2026-12",
                    canonical_key="ck_resched_1",
                    impact_sectors=("SW_BANK",),
                    impact_level="high",
                    is_official_reschedule=False,
                    needs_verification=False,
                    ambiguity_reason=None,
                    run_id="r1",
                )
                c_conf = NormalizedEventCandidate(
                    evidence_id="e_cf_1",
                    source_id="sina_7x24_finance",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=12",
                    title="已确认政策信号",
                    summary="当日生效",
                    source_timezone="Asia/Shanghai",
                    published_at="2026-12-18T07:30:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    event_date_end=None,
                    date_precision="exact_day",
                    subject="MOF",
                    action="release",
                    object_name="tax",
                    report_period="2026-12",
                    canonical_key="ck_conf_1",
                    impact_sectors=("SW_BANK",),
                    impact_level="high",
                    is_official_reschedule=False,
                    needs_verification=False,
                    ambiguity_reason=None,
                    run_id="r1",
                )
                c_sec = NormalizedEventCandidate(
                    evidence_id="e_sec_1",
                    source_id="sec_edgar",
                    source_license="sec_public",
                    locator="https://www.sec.gov/Archives/x",
                    title="Forbidden SEC future event",
                    summary="Future 12-23",
                    source_timezone="America/New_York",
                    published_at="2026-12-18T07:30:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    raw_time_span="2026-12-23",
                    event_date="2026-12-23",
                    event_date_end=None,
                    date_precision="exact_day",
                    subject="Corp",
                    action="file",
                    object_name="8K",
                    report_period="2026-12",
                    canonical_key="ck_sec_1",
                    impact_sectors=("SW_ELECTRONICS",),
                    impact_level="high",
                    is_official_reschedule=False,
                    needs_verification=False,
                    ambiguity_reason=None,
                    run_id="r1",
                )
                v2e.ingest_candidates([c_resched, c_conf, c_sec])
                v2e.ingest_candidates(
                    [
                        NormalizedEventCandidate(
                            evidence_id="e_rs_2",
                            source_id="sina_7x24_finance",
                            source_license="sina_finance_public_feed",
                            locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=11b",
                            title="政策发布正式改期公告",
                            summary="改期至24日",
                            source_timezone="Asia/Shanghai",
                            published_at="2026-12-18T08:30:00Z",
                            received_at="2026-12-18T09:00:00Z",
                            raw_time_span="2026-12-24",
                            event_date="2026-12-24",
                            event_date_end=None,
                            date_precision="exact_day",
                            subject="PBoC",
                            action="briefing",
                            object_name="policy",
                            report_period="2026-12",
                            canonical_key="ck_resched_1",
                            impact_sectors=("SW_BANK",),
                            impact_level="high",
                            is_official_reschedule=True,
                            needs_verification=False,
                            ambiguity_reason=None,
                            run_id="r2",
                        )
                    ]
                )
                row_cf = v2e.db.execute("SELECT event_id FROM v2_events WHERE canonical_key='ck_conf_1'").fetchone()
                v2e.resolve_event(
                    row_cf["event_id"],
                    final_status="confirmed",
                    impact_level="high",
                    note="confirmed",
                    effective_at="2026-12-18T09:00:00Z",
                )
                v2e.db.execute(
                    "UPDATE v2_events SET last_updated_at = '2026-12-18T11:00:00.000000Z' WHERE event_id = ?",
                    (row_cf["event_id"],),
                )
                v2e.db.commit()

            with V3EventStore(tmp_p / "v3_from_v2.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as ev_imp:
                res_imp = ev_imp.import_from_v2_event_db(v2_mig)
                self.assertEqual(res_imp["skipped_forbidden_events"], 1)
                at_08 = {e["canonical_key"]: e for e in ev_imp.load_events_as_of("2026-12-18T08:00:00Z")}
                self.assertEqual(at_08["v2imp:formal:ck_resched_1"]["raw_time_span"], "2026-12-23")
                at_11 = {e["canonical_key"]: e for e in ev_imp.load_events_as_of("2026-12-18T11:30:00Z")}
                self.assertEqual(at_11["v2imp:formal:ck_conf_1"]["confirmed_anchor_utc"], "2026-12-18T09:00:00.000000Z")
                b6 = select_block6_upcoming_events(ev_imp, "2026-12-18", cal, as_of_utc="2026-12-18T11:30:00Z")
                self.assertFalse(any("sec" in str(b.get("canonical_key", "")).lower() for b in b6))

            v1_bad = tmp_p / "v1_untrusted.sqlite3"
            with closing(sqlite3.connect(v1_bad)) as vc, vc:
                vc.execute("CREATE TABLE daily_evidence (source TEXT PRIMARY KEY, document TEXT NOT NULL)")
                vc.execute(
                    "INSERT INTO daily_evidence VALUES ('nvidia_ir', ?)",
                    (json.dumps([{"title": "Unprovenanced NV", "published_at": "2026-12-06T00:00:00Z", "retrieved_at": "2026-12-07T11:00:00Z"}]),),
                )
                vc.execute(
                    "INSERT INTO daily_evidence VALUES ('bls_macro', ?)",
                    (json.dumps([{"series_id": "CUUR0000SA0", "year": "2026", "period": "M10", "value": "315.1"}]),),
                )
                vc.execute(
                    "CREATE TABLE multi_news_items (source_id TEXT, item_url TEXT, title TEXT, published_at TEXT, retrieved_at TEXT, run_mode TEXT)"
                )
                vc.execute(
                    "INSERT INTO multi_news_items VALUES ('fed_press', 'https://www.federalreserve.gov/a.htm', 'Fed item', '2026-12-18T06:00:00Z', '2026-12-18T11:00:00Z', 'live_observation')"
                )
                vc.commit()
            with V3EventStore(tmp_p / "v3_v1_chk.sqlite3") as est_v1, V3MarketStore(tmp_p / "v3_v1_m.sqlite3") as mst_v1:
                imp_untr = import_v1_news_evidence_db(v1_bad, event_store=est_v1, market_store=mst_v1)
                self.assertGreaterEqual(imp_untr["skipped_non_live_v1_rows"], 2)
                self.assertEqual(imp_untr["macro_observations_imported"], 0)
                with self.assertRaisesRegex(Invalid, "v1_import_received_at_backdate_forbidden"):
                    import_v1_news_evidence_db(v1_bad, event_store=est_v1, market_store=mst_v1, received_at_override="2026-12-18T07:00:00Z")

            # 6. P0-01 (NFKC secret in rationale) + P1-04 (lone surrogate) + P1-05 (queue upgrade pending_unassessed -> pending_human) + P0-10 + P1-06 + R3-P1-13
            with (
                V3EventStore(tmp_p / "r3_r0_e.sqlite3", clock=lambda: instant("2026-12-18T08:00:00Z")) as est_r,
                V3RoleBudgetStore(tmp_p / "r3_r0_b.sqlite3", clock=lambda: instant("2026-12-18T08:00:00Z")) as bst_r,
            ):
                ev_up = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=5555",
                    title="电网设备升级利好消息",
                    summary="能源局推动特高压建设。",
                    published_at="2026-12-18T07:30:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    run_id="r3-up",
                    impact_sectors=("SW_POWER_EQUIP",),
                    impact_level="high",
                )
                est_r.ingest_normalized_events([ev_up])
                eid_up = est_r.load_events_as_of("2026-12-18T08:00:00Z")[0]["event_id"]

                # R3-P1-13: allow_network=False rejects BEFORE secret resolution
                with patch("market_intelligence.v3_event_resolution.resolve_v3_env_secrets", side_effect=AssertionError("must_not_resolve_secrets_offline")):
                    with self.assertRaisesRegex(Invalid, "network_opt_in_required"):
                        run_role0_triage(
                            event_store=est_r,
                            budget_store=bst_r,
                            outbound_policy=pol,
                            trade_date="2026-12-18",
                            as_of_utc="2026-12-18T08:00:00Z",
                            allow_network=False,
                        )

                # P0-01: NFKC fullwidth secret inside rationale blocked; P1-04 lone surrogate rejected
                fw_tok = "\uff54\uff53\uff3f\uff53\uff45\uff43\uff52\uff45\uff54\uff3f\uff11\uff12\uff13\uff14\uff15\uff16\uff17\uff18"
                with V3RoleBudgetStore(tmp_p / "r3_r0_b_nfkc.sqlite3", clock=lambda: instant("2026-12-18T08:00:00Z")) as bst_nfkc:
                    with patch.dict("os.environ", {"TUSHARE_TOKEN": "ts_secret_12345678"}):
                        r_nfkc_sec = run_role0_triage(
                            event_store=est_r,
                            budget_store=bst_nfkc,
                            outbound_policy=pol,
                            trade_date="2026-12-18",
                            as_of_utc="2026-12-18T08:00:00Z",
                            run_id="r3-nfkc-rat",
                            transport=lambda req: (
                                200,
                                {},
                                json.dumps(
                                    {
                                        "choices": [{"finish_reason": "stop", "message": {"content": json.dumps({"triage_items": [{"event_id": eid_up, "proposed_impact_level": "high", "proposed_direction": "positive", "proposed_sectors": ["SW_POWER_EQUIP"], "rationale": f"分析说明 {fw_tok}"}]}, ensure_ascii=False)}}],
                                        "usage": {"prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20},
                                    }
                                ).encode("utf-8"),
                            ),
                        )
                self.assertIn(r_nfkc_sec["reason"], ("secret_reflected", "secret_reflection_detected"))

                # Failed run above queued eid_up as pending_unassessed; next valid run MUST upgrade pending_unassessed -> pending_human!
                r_surr = run_role0_triage(
                    event_store=est_r,
                    budget_store=bst_r,
                    outbound_policy=pol,
                    trade_date="2026-12-18",
                    as_of_utc="2026-12-18T08:00:00Z",
                    run_id="r3-surr-rat",
                    transport=lambda req: (
                        200,
                        {},
                        json.dumps(
                            {
                                "choices": [{"finish_reason": "stop", "message": {"content": json.dumps({"triage_items": [{"event_id": eid_up, "proposed_impact_level": "high", "proposed_direction": "positive", "proposed_sectors": ["SW_POWER_EQUIP"], "rationale": "特高压\ud800摘要"}]}, ensure_ascii=True)}}],
                                "usage": {"prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20},
                            }
                        ).encode("utf-8"),
                    ),
                )
                self.assertEqual(r_surr["reason"], "rationale_invalid_utf8")
                self.assertEqual(list_human_triage_queue(est_r)[0]["queue_status"], "pending_unassessed")

                # Upgrade succeeds and leaves formal budget run 'reserved' (CLI default finalize_on_success=False)
                r_ok_up = run_role0_triage(
                    event_store=est_r,
                    budget_store=bst_r,
                    outbound_policy=pol,
                    trade_date="2026-12-18",
                    as_of_utc="2026-12-18T08:00:00Z",
                    run_id="r3-upgrade-ok",
                    transport=lambda req: (
                        200,
                        {},
                        json.dumps(
                            {
                                "choices": [{"finish_reason": "stop", "message": {"content": json.dumps({"triage_items": [{"event_id": eid_up, "proposed_impact_level": "high", "proposed_direction": "positive", "proposed_sectors": ["SW_POWER_EQUIP"], "rationale": "电网设备政策利好初筛。"}]}, ensure_ascii=False)}}],
                                "usage": {"prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20},
                            }
                        ).encode("utf-8"),
                    ),
                )
                self.assertEqual(r_ok_up["status"], "OK")
                self.assertEqual(r_ok_up["triaged_count"], 1)
                self.assertEqual(list_human_triage_queue(est_r)[0]["queue_status"], "pending_human")
                # P1-06: Role 2 blocked until Role 1 completes, and formal run stays 'reserved' until all 3 roles finish
                with self.assertRaisesRegex(Invalid, "prior_reserved_role_not_completed:role1_analyst_llm"):
                    bst_r.claim_attempt(run_id="r3-upgrade-ok", role="role2_risk_reviewer_llm", attempt=1)
                with self.assertRaisesRegex(Invalid, "cannot_complete_unfinished_roles"):
                    bst_r.finalize_run(run_id="r3-upgrade-ok", final_status="completed")

            # P0-10: Lock-inside-clock midnight rollover & unknown_usage re-attribution across midnight
            calls_seq = iter(
                [
                    instant("2026-12-18T15:59:59Z"),  # reserve_run_upfront inside lock -> 2026-12-18 CST
                    instant("2026-12-18T15:59:59Z"),  # claim_attempt inside lock -> 2026-12-18 CST
                    instant("2026-12-18T16:00:01Z"),  # settle_attempt inside lock -> 2026-12-19 CST (rollover!)
                    instant("2026-12-18T16:00:02Z"),  # new day reserve attempt -> blocked if unknown_usage moved to 2026-12-19
                ]
            )
            with V3RoleBudgetStore(tmp_p / "r3_midnight.sqlite3", clock=lambda: next(calls_seq)) as bst_m:
                bst_m.reserve_run_upfront(run_id="m-roll", day=None, model="deepseek-chat", input_digest="dm")
                bst_m.claim_attempt(run_id="m-roll", role="role0_event_triage_llm", attempt=1)
                s_roll = bst_m.settle_attempt(
                    run_id="m-roll",
                    role="role0_event_triage_llm",
                    attempt=1,
                    status="completed",
                    usage=None,
                    reason="timeout",
                )
                self.assertEqual(s_roll["status"], "unknown_usage")
                self.assertTrue(s_roll["day_rollover_aborted"])
                with self.assertRaisesRegex(Invalid, "unresolved_model_usage"):
                    bst_m.reserve_run_upfront(run_id="m-next", day=None, model="deepseek-chat", input_digest="dn")

            # CLI default finalize_on_success=False leaves run 'reserved' & --finalize-run rejects incomplete formal close
            cli_dir = tmp_p / "cli_r0_dir"
            cli_dir.mkdir()
            (cli_dir / "v3_outbound_policy.json").write_text(json.dumps(pol), encoding="utf-8")
            with V3EventStore(cli_dir / "v3_events.sqlite3", clock=lambda: instant("2026-12-18T08:00:00Z")) as cest:
                ev_c = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=777",
                    title="半导体国产设备突破进展",
                    summary="工艺验证取得阶段进展。",
                    published_at="2026-12-18T07:30:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    run_id="c1",
                    impact_sectors=("SW_ELECTRONICS",),
                    impact_level="medium",
                )
                cest.ingest_normalized_events([ev_c])
            with self.assertRaisesRegex(Invalid, "cannot_finalize_run_with_pending_downstream_roles"):
                ev_res_mod._cli(
                    [
                        "role0-triage",
                        "--trade-date", "2026-12-18",
                        "--as-of-utc", "2026-12-18T08:00:00Z",
                        "--data-dir", str(cli_dir),
                        "--finalize-run",
                    ]
                )

    def test_round4_event_resolution_and_migration_defenses(self):
        cal = build_builtin_v3_calendar()
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            # 1. P0-02 + P1-04: Role 0 prompt leak patterns (CJK-adjacent intranet/Bearer + trailing dot private IP) & extended Unicode BiDi/C1 chars
            for bad_str in ("联系db.internal查询", "电网Bearer abcdefgh", "电网10.0.0.1."):
                self.assertTrue(_V3_LEAK_RE.search(bad_str), bad_str)
                hits = _scan_role0_prompt_clean(
                    [{"event_id": "ev3-0123456789abcdef", "title": bad_str, "summary": "中性测试"}]
                )
                self.assertTrue(hits, bad_str)

            # 2. P0-03a: Negated & future clauses never produce positive + occurrence_cue or Tier A auto-confirm
            for title_s in (
                "FOMC statement will be approved",
                "FOMC statement was not officially approved",
                "本次补贴未被批准",
            ):
                d_inf, _, occ_inf = infer_direction_and_cues(title_s, title_s)
                self.assertFalse(occ_inf, title_s)
                self.assertNotEqual(d_inf, "positive", title_s)

            with V3EventStore(tmp_p / "r4_rss.sqlite3", clock=lambda: instant("2026-12-18T09:00:00Z")) as est_r4:
                rss_xml = (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<rss version="2.0"><channel>'
                    "<title>Fed Press</title><link>https://www.federalreserve.gov/</link><description>Releases</description>"
                    "<item><title>FOMC statement will be approved</title><link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218a.htm</link><pubDate>Fri, 18 Dec 2026 07:00:00 GMT</pubDate></item>"
                    "<item><title>FOMC statement was not officially approved</title><link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218b.htm</link><pubDate>Fri, 18 Dec 2026 07:05:00 GMT</pubDate></item>"
                    "<item><title>本次补贴未被批准</title><link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218c.htm</link><pubDate>Fri, 18 Dec 2026 07:10:00 GMT</pubDate></item>"
                    "</channel></rss>"
                ).encode("utf-8")
                rss_status, fed_evs = parse_official_source_body(
                    "fed_press",
                    rss_xml,
                    received_at="2026-12-18T09:00:00Z",
                    run_id="r4-fed-neg",
                    taxonomy=est_r4.taxonomy,
                )
                self.assertEqual(rss_status, "parsed")
                self.assertEqual(len(fed_evs), 3)
                est_r4.ingest_normalized_events(fed_evs)
                res_ta = resolve_tier_a_events(est_r4, trade_date="2026-12-18", as_of_utc="2026-12-18T09:00:00Z")
                self.assertEqual(res_ta["auto_confirmed_count"], 0)

            # 3. P0-03b: Spoofing both evidence_id & canonical_key on non-4tuple event never merges into existing 4tuple event
            with V3EventStore(tmp_p / "r4_4t.sqlite3", clock=lambda: instant("2026-12-18T11:00:00Z")) as est_4t:
                ev_real = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/r4t1.htm",
                    title="Federal Reserve issues FOMC statement",
                    summary="Approved rate decision.",
                    published_at="2026-12-18T09:30:00Z",
                    received_at="2026-12-18T10:00:00Z",
                    run_id="r4-10",
                    subject="FOMC",
                    action="issue_statement",
                    object_name="federal_funds_rate",
                    report_period="2026-12",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=("SW_BANK",),
                    impact_level="high",
                    direction="positive",
                    has_occurrence_cue=True,
                )
                est_4t.ingest_normalized_events([ev_real])
                ev_spoof = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/r4t2.htm",
                    title="Early unperiodized snippet",
                    summary="Early snippet",
                    published_at="2026-12-18T08:00:00Z",
                    received_at="2026-12-18T08:30:00Z",
                    run_id="r4-0830",
                    subject="FOMC",
                    action="issue_statement",
                    object_name="federal_funds_rate",
                    report_period=None,
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=("SW_BANK",),
                )
                ev_spoof["evidence_id"] = ev_real["canonical_key"]
                ev_spoof["canonical_key"] = ev_real["canonical_key"]
                ev_spoof.pop("evidence_digest", None)
                est_4t.ingest_normalized_events([ev_spoof])
                snap_09 = est_4t.load_events_as_of("2026-12-18T09:00:00Z")
                self.assertEqual(len(snap_09), 1)
                self.assertIsNone(snap_09[0]["report_period"])
                snap_11 = est_4t.load_events_as_of("2026-12-18T11:00:00Z")
                self.assertEqual(len(snap_11), 2)

            # 4. P0-05 + P1-07->P0 + P1-07: apply_state_transition guards, confirmed sector freeze, linear out-of-order replay, earlier duplicate evidence_id
            with V3EventStore(tmp_p / "r4_locks.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as est_lk:
                ev_bk = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/r4bk.htm",
                    title="央行宣布结构性银行支持工具落地",
                    summary="政策正式生效。",
                    published_at="2026-12-18T07:00:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    run_id="r4-bk",
                    subject="PBOC",
                    action="launch_tool",
                    object_name="structural_bank_support",
                    report_period="2026-12",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=("SW_BANK",),
                    impact_level="high",
                    direction="positive",
                    has_occurrence_cue=True,
                )
                est_lk.ingest_normalized_events([ev_bk])
                resolve_tier_a_events(est_lk, trade_date="2026-12-18", as_of_utc="2026-12-18T08:30:00Z")
                bk_id = est_lk.load_events_as_of("2026-12-18T08:30:00Z")[0]["event_id"]

                # Direct apply_state_transition cannot cancel or reschedule confirmed event
                with self.assertRaisesRegex(Invalid, "cannot_mutate_confirmed_event"):
                    est_lk.apply_state_transition(
                        event_id=bk_id,
                        change_type="human_cancelled",
                        status="cancelled",
                        effective_received_at_utc="2026-12-18T12:00:00Z",
                    )
                with self.assertRaisesRegex(Invalid, "cannot_mutate_confirmed_event"):
                    est_lk.apply_state_transition(
                        event_id=bk_id,
                        change_type="human_rescheduled",
                        status="rescheduled",
                        effective_received_at_utc="2026-12-18T12:00:00Z",
                        event_date="2026-12-22",
                    )

                # Post-confirm Tier B rumor in Electronics MUST NOT expand impact_sectors from ["SW_BANK"]
                ev_rumor_el = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=9901",
                    title="网传该银行工具将利好电子板块",
                    summary="市场传闻。",
                    published_at="2026-12-18T08:50:00Z",
                    received_at="2026-12-18T09:00:00Z",
                    run_id="r4-rumor-el",
                    subject="PBOC",
                    action="launch_tool",
                    object_name="structural_bank_support",
                    report_period="2026-12",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=("SW_ELECTRONICS",),
                    impact_level="high",
                )
                est_lk.ingest_normalized_events([ev_rumor_el])
                after_rumor = est_lk.load_events_as_of("2026-12-18T09:00:00Z")[0]
                self.assertEqual(after_rumor["impact_sectors"], ["SW_BANK"])
                self.assertEqual(after_rumor["effective_status"], "confirmed")

                # Tier B future event cannot be directly confirmed via apply_state_transition
                ev_tb_fut = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=9902",
                    title="未来会议传闻",
                    summary="据悉下周举行。",
                    published_at="2026-12-18T07:30:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    run_id="r4-tb-fut",
                    raw_time_span="2026-12-25",
                    event_date="2026-12-25",
                    date_precision="exact_day",
                    impact_sectors=("SW_COMPUTER",),
                    direction="positive",
                )
                est_lk.ingest_normalized_events([ev_tb_fut])
                tb_id = [e for e in est_lk.load_events_as_of("2026-12-18T08:00:00Z") if e["source_tier"] == "tier_b_fast_news"][0]["event_id"]
                with self.assertRaisesRegex(Invalid, "cannot_confirm_future_event"):
                    est_lk.apply_state_transition(
                        event_id=tb_id,
                        change_type="human_confirmed",
                        status="confirmed",
                        effective_received_at_utc="2026-12-18T12:00:00Z",
                        direction="positive",
                        actual_event_date="2026-12-25",
                    )
                with self.assertRaisesRegex(Invalid, "tier_b_confirm_requires_human_resolution_record"):
                    est_lk.apply_state_transition(
                        event_id=tb_id,
                        change_type="human_confirmed",
                        status="confirmed",
                        effective_received_at_utc="2026-12-18T12:00:00Z",
                        direction="positive",
                        actual_event_date="2026-12-18",
                    )

                # Linear out-of-order replay (8 earlier evidence inserts must NOT cause 256 state versions!)
                ev_lin = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/r4lin0.htm",
                    title="ECB announces facility launch",
                    summary="Approved today.",
                    published_at="2026-12-18T07:50:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    run_id="r4-lin-base",
                    subject="ECB",
                    action="launch_facility",
                    object_name="eur_swap",
                    report_period="2026-12",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=("SW_BANK",),
                    impact_level="medium",
                    direction="positive",
                    has_occurrence_cue=True,
                )
                est_lk.ingest_normalized_events([ev_lin])
                resolve_tier_a_events(est_lk, trade_date="2026-12-18", as_of_utc="2026-12-18T08:05:00Z")
                lin_id = [e["event_id"] for e in est_lk.load_events_as_of("2026-12-18T08:05:00Z") if e["subject"] == "ECB"][0]
                for idx in range(8):
                    hh = f"2026-12-18T07:{59 - idx:02d}:00Z"
                    ev_prev = normalize_to_v3_event(
                        source_id="sina_7x24_finance",
                        source_tier="tier_b_fast_news",
                        source_license="sina_finance_public_feed",
                        locator=f"https://zhibo.sina.com.cn/api/zhibo/feed?id=lin{idx}",
                        title=f"Early report {idx}",
                        summary="Early report",
                        published_at="2026-12-18T07:00:00Z",
                        received_at=hh,
                        run_id=f"r4-lin-{idx}",
                        subject="ECB",
                        action="launch_facility",
                        object_name="eur_swap",
                        report_period="2026-12",
                        raw_time_span="2026-12-18",
                        event_date="2026-12-18",
                        date_precision="exact_day",
                        impact_sectors=("SW_BANK",),
                    )
                    est_lk.ingest_normalized_events([ev_prev])
                n_confirm_vers = est_lk.db.execute(
                    "SELECT COUNT(*) FROM v3_event_state_versions WHERE event_id = ? AND status = 'confirmed'",
                    (lin_id,),
                ).fetchone()[0]
                n_total_vers = est_lk.db.execute(
                    "SELECT COUNT(*) FROM v3_event_state_versions WHERE event_id = ?",
                    (lin_id,),
                ).fetchone()[0]
                self.assertEqual(n_confirm_vers, 1)
                self.assertLessEqual(n_total_vers, 11)
                self.assertEqual(est_lk.load_events_as_of("2026-12-18T07:55:00Z")[0]["effective_status"], "needs_verification")
                self.assertEqual(est_lk.load_events_as_of("2026-12-18T08:05:00Z")[0]["effective_status"], "confirmed")

                # Identical evidence_id arriving with earlier received_at rejected (not silently deduped)
                ev_dup_early = dict(ev_lin)
                ev_dup_early["received_at"] = "2026-12-18T07:55:00Z"
                with self.assertRaisesRegex(Invalid, "duplicate_evidence_earlier_received_at_conflict"):
                    est_lk.ingest_normalized_events([ev_dup_early])

            # 5. P0-11 + P0-12: V1 BLS retrieved_at floor & V2 mixed-source sec_edgar reschedule erasure
            v1_bls = tmp_p / "v1_bls_ret.sqlite3"
            with closing(sqlite3.connect(v1_bls)) as vc, vc:
                vc.execute("CREATE TABLE daily_evidence (source TEXT PRIMARY KEY, document TEXT NOT NULL)")
                vc.execute(
                    "INSERT INTO daily_evidence VALUES ('bls_macro', ?)",
                    (
                        json.dumps(
                            [
                                {
                                    "series_id": "CUUR0000SA0",
                                    "year": "2026",
                                    "period": "M10",
                                    "value": "315.5",
                                    "retrieved_at": "2026-12-18T11:00:00Z",
                                    "run_mode": "live_observation",
                                }
                            ]
                        ),
                    ),
                )
                vc.commit()
            with V3EventStore(tmp_p / "v3_bls_e.sqlite3") as est_b, V3MarketStore(tmp_p / "v3_bls_m.sqlite3") as mst_b:
                with self.assertRaisesRegex(Invalid, "v1_import_received_at_backdate_forbidden:bls_macro"):
                    import_v1_news_evidence_db(
                        v1_bls,
                        event_store=est_b,
                        market_store=mst_b,
                        received_at_override="2026-12-18T08:00:00Z",
                    )

            v2_mix = tmp_p / "v2_mix_sec.sqlite3"
            with V2EventStore(v2_mix) as v2m:
                c_fed = NormalizedEventCandidate(
                    evidence_id="e_mix_1",
                    source_id="fed_press",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/a.htm",
                    title="Fed December release",
                    summary="Scheduled 23rd",
                    source_timezone="America/New_York",
                    published_at="2026-12-18T07:30:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    raw_time_span="2026-12-23",
                    event_date="2026-12-23",
                    event_date_end=None,
                    date_precision="exact_day",
                    subject="Fed",
                    action="brief",
                    object_name="rate",
                    report_period="2026-12",
                    canonical_key="ck_mix_sec",
                    impact_sectors=("SW_BANK",),
                    impact_level="high",
                    is_official_reschedule=False,
                    needs_verification=False,
                    ambiguity_reason=None,
                    run_id="mix1",
                )
                c_sec_mix = NormalizedEventCandidate(
                    evidence_id="e_mix_2",
                    source_id="sec_edgar",
                    source_license="sec_public",
                    locator="https://www.sec.gov/Archives/mix",
                    title="SEC Rescheduled 24th",
                    summary="Rescheduled to Dec 24",
                    source_timezone="America/New_York",
                    published_at="2026-12-18T08:30:00Z",
                    received_at="2026-12-18T09:00:00Z",
                    raw_time_span="2026-12-24",
                    event_date="2026-12-24",
                    event_date_end=None,
                    date_precision="exact_day",
                    subject="Fed",
                    action="brief",
                    object_name="rate",
                    report_period="2026-12",
                    canonical_key="ck_mix_sec",
                    impact_sectors=("SW_ELECTRONICS",),
                    impact_level="high",
                    is_official_reschedule=True,
                    needs_verification=False,
                    ambiguity_reason=None,
                    run_id="mix2",
                )
                v2m.ingest_candidates([c_fed, c_sec_mix])
            with V3EventStore(tmp_p / "v3_mix_out.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as est_mix:
                est_mix.import_from_v2_event_db(v2_mix)
                evs_mix = est_mix.load_events_as_of("2026-12-18T11:30:00Z")
                self.assertEqual(len(evs_mix), 1)
                self.assertEqual(evs_mix[0]["effective_event_date"], "2026-12-23")
                self.assertEqual(evs_mix[0]["raw_time_span"], "2026-12-23")
                self.assertEqual(evs_mix[0]["effective_status"], "upcoming")

            # 6. P0-10 + P0-01 + P1-04 + R3-P1-13: Role 0 mixed escape & U+061C/0085/009B, midnight finalize_run, string "false" allow_network
            pol = default_v3_outbound_policy_dict(allow_external_model_input=True)
            with (
                V3EventStore(tmp_p / "r4_r0_e.sqlite3", clock=lambda: instant("2026-12-18T08:00:00Z")) as est_x,
                V3RoleBudgetStore(tmp_p / "r4_r0_b.sqlite3", clock=lambda: instant("2026-12-18T08:00:00Z")) as bst_x,
            ):
                ev_t = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=r4x",
                    title="电网设备需求景气提升",
                    summary="行业订单饱满。",
                    published_at="2026-12-18T07:30:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    run_id="r4-x",
                    impact_sectors=("SW_POWER_EQUIP",),
                    impact_level="medium",
                )
                est_x.ingest_normalized_events([ev_t])
                eid_x = est_x.load_events_as_of("2026-12-18T08:00:00Z")[0]["event_id"]

                # Mixed fullwidth backslash escape in Role 0 rationale
                sec_tok = "tok_secret_xyz"
                mixed_rat = "\uff3cu0074" + sec_tok[1:]
                with (
                    V3RoleBudgetStore(tmp_p / "r4_r0_b_esc.sqlite3", clock=lambda: instant("2026-12-18T08:00:00Z")) as bst_esc,
                    patch.dict("os.environ", {"TUSHARE_TOKEN": sec_tok}),
                ):
                    res_mix_esc = run_role0_triage(
                        event_store=est_x,
                        budget_store=bst_esc,
                        outbound_policy=pol,
                        trade_date="2026-12-18",
                        as_of_utc="2026-12-18T08:00:00Z",
                        run_id="r4-mix-esc",
                        transport=lambda req: (
                            200,
                            {},
                            json.dumps(
                                {
                                    "choices": [{"finish_reason": "stop", "message": {"content": json.dumps({"triage_items": [{"event_id": eid_x, "proposed_impact_level": "medium", "proposed_direction": "positive", "proposed_sectors": ["SW_POWER_EQUIP"], "rationale": f"说明 {mixed_rat}"}]}, ensure_ascii=False)}}],
                                    "usage": {"prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20},
                                }
                            ).encode("utf-8"),
                        ),
                    )
                self.assertIn(res_mix_esc["reason"], ("secret_reflected", "secret_reflection_detected"))

                # Forbidden U+061C / U+0085 / U+009B in rationale
                for label_ch, bad_ch in (("u061c", "\u061c"), ("u0085", "\u0085"), ("u009b", "\u009b")):
                    res_ctrl = run_role0_triage(
                        event_store=est_x,
                        budget_store=bst_x,
                        outbound_policy=pol,
                        trade_date="2026-12-18",
                        as_of_utc="2026-12-18T08:00:00Z",
                        run_id=f"r4-ctrl-{label_ch}",
                        transport=lambda req, bc=bad_ch: (
                            200,
                            {},
                            json.dumps(
                                {
                                    "choices": [{"finish_reason": "stop", "message": {"content": json.dumps({"triage_items": [{"event_id": eid_x, "proposed_impact_level": "medium", "proposed_direction": "positive", "proposed_sectors": ["SW_POWER_EQUIP"], "rationale": f"电网{bc}初筛"}]}, ensure_ascii=False)}}],
                                    "usage": {"prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20},
                                }
                            ).encode("utf-8"),
                        ),
                    )
                    self.assertEqual(res_ctrl["reason"], "rationale_forbidden_control_or_bidi", label_ch)

                # String "false" for allow_network strictly rejected
                with self.assertRaisesRegex(Invalid, "allow_network_must_be_bool"):
                    run_role0_triage(
                        event_store=est_x,
                        budget_store=bst_x,
                        outbound_policy=pol,
                        trade_date="2026-12-18",
                        as_of_utc="2026-12-18T08:00:00Z",
                        allow_network="false",  # type: ignore[arg-type]
                    )
                with self.assertRaisesRegex(Invalid, "allow_network_must_be_bool"):
                    collect_v3_sources(event_store=est_x, allow_network="false")  # type: ignore[arg-type]

            # Midnight rollover finalize_run MUST abort instead of completing previous budget day
            fin_clocks = iter(
                [
                    instant("2026-12-18T15:58:00Z"),  # reserve
                    instant("2026-12-18T15:58:10Z"),  # claim r0
                    instant("2026-12-18T15:58:15Z"),  # settle r0
                    instant("2026-12-18T15:58:20Z"),  # claim r1
                    instant("2026-12-18T15:58:25Z"),  # settle r1
                    instant("2026-12-18T15:58:30Z"),  # claim r2
                    instant("2026-12-18T15:58:35Z"),  # settle r2
                    instant("2026-12-18T16:00:05Z"),  # finalize_run after 00:00+08:00 rollover!
                ]
            )
            with V3RoleBudgetStore(tmp_p / "r4_fin_roll.sqlite3", clock=lambda: next(fin_clocks)) as bst_f:
                bst_f.reserve_run_upfront(run_id="r4-fin", day=None, model="deepseek-chat", input_digest="df")
                for rl in ("role0_event_triage_llm", "role1_analyst_llm", "role2_risk_reviewer_llm"):
                    bst_f.claim_attempt(run_id="r4-fin", role=rl, attempt=1)
                    bst_f.settle_attempt(
                        run_id="r4-fin",
                        role=rl,
                        attempt=1,
                        status="completed",
                        usage={"prompt_tokens": 5, "completion_tokens": 5, "total_tokens": 10},
                    )
                with self.assertRaisesRegex(V3BudgetDenied, "budget_day_rollover_aborted"):
                    bst_f.finalize_run(run_id="r4-fin", final_status="completed")
                st_fin = bst_f.db.execute("SELECT status FROM v3_budget_runs WHERE run_id = 'r4-fin'").fetchone()[0]
                self.assertEqual(st_fin, "aborted_circuit_open")

    def test_round5_event_resolution_negation_linearity_and_budget_defenses(self):
        from market_intelligence import v3_event_resolution as ev_res_mod

        cal = build_builtin_v3_calendar()
        pol = default_v3_outbound_policy_dict(allow_external_model_input=True)
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            # 1. R5-02: JSON-quoted api_key blocked in both Role 0 prompt scan and rationale validation
            quoted_cred = '{"api_key": "fake_secret_val_999"}'
            self.assertTrue(_V3_LEAK_RE.search(quoted_cred))
            self.assertTrue(
                _scan_role0_prompt_clean([{"event_id": "ev3-" + "a" * 16, "title": quoted_cred, "summary": "测试"}])
            )
            with (
                V3EventStore(tmp_p / "r5_leak_e.sqlite3", clock=lambda: instant("2026-12-18T08:00:00Z")) as est_lk2,
                V3RoleBudgetStore(tmp_p / "r5_leak_b.sqlite3", clock=lambda: instant("2026-12-18T08:00:00Z")) as bst_lk2,
            ):
                ev_q = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=q1",
                    title=quoted_cred,
                    summary="快讯。",
                    published_at="2026-12-18T07:50:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    run_id="r5-q1",
                    impact_sectors=("SW_COMPUTER",),
                    impact_level="medium",
                )
                est_lk2.ingest_normalized_events([ev_q])
                mock_posts = 0

                def fail_tr(req):
                    nonlocal mock_posts
                    mock_posts += 1
                    return 200, {}, b"{}"

                with self.assertRaisesRegex(Invalid, "role0_outbound_scan_failed"):
                    run_role0_triage(
                        event_store=est_lk2,
                        budget_store=bst_lk2,
                        outbound_policy=pol,
                        trade_date="2026-12-18",
                        as_of_utc="2026-12-18T08:00:00Z",
                        run_id="r5-q-in",
                        transport=fail_tr,
                    )
                self.assertEqual(mock_posts, 0)

                ev_clean = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=q2",
                    title="计算机信创招标启动",
                    summary="行业中标节奏加快。",
                    published_at="2026-12-18T07:50:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    run_id="r5-q2",
                    impact_sectors=("SW_COMPUTER",),
                    impact_level="high",
                )
                with V3EventStore(tmp_p / "r5_leak_e2.sqlite3", clock=lambda: instant("2026-12-18T08:00:00Z")) as est_rat:
                    est_rat.ingest_normalized_events([ev_clean])
                    eid_cl = est_rat.load_events_as_of("2026-12-18T08:00:00Z")[0]["event_id"]
                    r0_q_out = run_role0_triage(
                        event_store=est_rat,
                        budget_store=bst_lk2,
                        outbound_policy=pol,
                        trade_date="2026-12-18",
                        as_of_utc="2026-12-18T08:00:00Z",
                        run_id="r5-q-out",
                        transport=lambda req: (
                            200,
                            {},
                            json.dumps(
                                {
                                    "choices": [
                                        {
                                            "finish_reason": "stop",
                                            "message": {
                                                "content": json.dumps(
                                                    {
                                                        "triage_items": [
                                                            {
                                                                "event_id": eid_cl,
                                                                "proposed_impact_level": "medium",
                                                                "proposed_direction": "positive",
                                                                "proposed_sectors": ["SW_COMPUTER"],
                                                                "rationale": f"说明 {quoted_cred}",
                                                            }
                                                        ]
                                                    },
                                                    ensure_ascii=False,
                                                )
                                            },
                                        }
                                    ],
                                    "usage": {"prompt_tokens": 5, "completion_tokens": 5, "total_tokens": 10},
                                }
                            ).encode("utf-8"),
                        ),
                    )
                    self.assertEqual(r0_q_out["reason"], "role0_rationale_guard_failed")
                    self.assertEqual(
                        est_rat.db.execute(
                            "SELECT COUNT(*) FROM v3_role0_triage_queue WHERE queue_status='pending_human'"
                        ).fetchone()[0],
                        0,
                    )

            # 2. R5-03: Negated & future RSS statements NEVER auto-confirm; positive control confirms cleanly
            neg_titles = (
                "FOMC statement will be approved",
                "FOMC statement was not officially approved",
                "FOMC statement wasn't approved",
                "FOMC statement hasn't been approved",
                "FOMC statement was not immediately approved",
                "FOMC statement will not be announced",
                "本次补贴未正式批准",
            )
            for idx, title_n in enumerate(neg_titles):
                d_n, _, o_n = infer_direction_and_cues(title_n, title_n)
                self.assertFalse(o_n, title_n)
                self.assertNotEqual(d_n, "positive", title_n)
                rss_n = (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<rss version="2.0"><channel><title>Fed</title><link>https://www.federalreserve.gov/</link><description>Press</description>'
                    f"<item><title>{title_n}</title>"
                    f"<link>https://www.federalreserve.gov/newsevents/pressreleases/neg20261218_{idx}.htm</link>"
                    "<pubDate>Fri, 18 Dec 2026 07:00:00 GMT</pubDate></item>"
                    "</channel></rss>"
                ).encode("utf-8")
                with V3EventStore(tmp_p / f"r5_neg_{idx}.sqlite3", clock=lambda: instant("2026-12-18T09:00:00Z")) as en:
                    st_p, evs_n = parse_official_source_body(
                        "fed_press",
                        rss_n,
                        received_at="2026-12-18T09:00:00Z",
                        run_id=f"r5-neg-{idx}",
                        taxonomy=en.taxonomy,
                    )
                    self.assertEqual(st_p, "parsed")
                    self.assertEqual(len(evs_n), 1)
                    en.ingest_normalized_events(evs_n)
                    res_n = resolve_tier_a_events(en, trade_date="2026-12-18", as_of_utc="2026-12-18T09:00:00Z")
                    self.assertEqual(res_n["auto_confirmed_count"], 0, title_n)

            # Control positive sentence MUST still auto-confirm
            rss_ok = (
                '<?xml version="1.0" encoding="UTF-8"?>'
                '<rss version="2.0"><channel><title>Fed</title><link>https://www.federalreserve.gov/</link><description>Press</description>'
                "<item><title>FOMC statement was approved</title>"
                "<link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218ok.htm</link>"
                "<pubDate>Fri, 18 Dec 2026 07:00:00 GMT</pubDate></item>"
                "</channel></rss>"
            ).encode("utf-8")
            with V3EventStore(tmp_p / "r5_pos_ok.sqlite3", clock=lambda: instant("2026-12-18T09:00:00Z")) as ep:
                st_ok, evs_ok = parse_official_source_body(
                    "fed_press",
                    rss_ok,
                    received_at="2026-12-18T09:00:00Z",
                    run_id="r5-pos-ok",
                    taxonomy=ep.taxonomy,
                )
                self.assertEqual(st_ok, "parsed")
                ep.ingest_normalized_events(evs_ok)
                res_ok = resolve_tier_a_events(ep, trade_date="2026-12-18", as_of_utc="2026-12-18T09:00:00Z")
                self.assertEqual(res_ok["auto_confirmed_count"], 1)

            # 3. R5-04 + R5-05 + R5-07 + R5-08 + R5-09: Confirm locks, empty sector preserve, cross-event evidence_id, backdate clock, O(k) linear state versions
            clk5 = [instant("2026-12-18T10:15:00Z")]
            with V3EventStore(tmp_p / "r5_store.sqlite3", clock=lambda: clk5[0]) as est5b:
                # 3a) R5-04: month-precision Tier A & mixed Tier B+A without resolution rows refused
                ev_mta = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/r5mta.htm",
                    title="央行月度流动性政策预告",
                    summary="本月拟推出定向工具。",
                    published_at="2026-12-18T07:00:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    run_id="r5-mta",
                    raw_time_span="2026-12",
                    event_date="2026-12-31",
                    date_precision="month",
                    impact_sectors=("SW_BANK",),
                    direction="positive",
                )
                est5b.ingest_normalized_events([ev_mta])
                mta_id = est5b.load_events_as_of("2026-12-18T08:00:00Z")[0]["event_id"]
                with self.assertRaisesRegex(Invalid, "confirmed_transition_requires_resolution_record"):
                    est5b.apply_state_transition(
                        event_id=mta_id,
                        change_type="human_confirmed",
                        status="confirmed",
                        effective_received_at_utc="2026-12-18T10:15:00Z",
                        impact_sectors=("SW_COMPUTER",),
                        direction="negative",
                        actual_event_date="2026-12-18",
                    )
                with self.assertRaisesRegex(Invalid, "rumor_cue_blocks_auto_confirm|tier_a_auto_confirm_evidence_missing|confirmed_transition_requires_resolution_record"):
                    est5b.apply_state_transition(
                        event_id=mta_id,
                        change_type="tier_a_auto_confirmed",
                        status="confirmed",
                        effective_received_at_utc="2026-12-18T10:15:00Z",
                        direction="positive",
                        actual_event_date="2026-12-18",
                    )
                self.assertEqual(
                    est5b.db.execute("SELECT COUNT(*) FROM v3_event_resolution WHERE event_id = ?", (mta_id,)).fetchone()[0],
                    0,
                )

                # 3b) R5-08: clock=10:15Z rejects apply_human_event_decision at as_of_utc=09:00Z (historical snapshot untouched)
                with self.assertRaisesRegex(Invalid, "human_decision_cannot_backdate_before_clock"):
                    apply_human_event_decision(
                        est5b,
                        event_id=mta_id,
                        action="confirm",
                        trade_date="2026-12-18",
                        as_of_utc="2026-12-18T09:00:00Z",
                        direction="positive",
                        actual_event_date="2026-12-18",
                    )
                snap_09_r5 = [e for e in est5b.load_events_as_of("2026-12-18T09:00:00Z") if e["event_id"] == mta_id][0]
                self.assertEqual(snap_09_r5["effective_status"], "needs_verification")

                # 3c) R5-05: Confirmed empty sector list [] stays [] even after out-of-order earlier rumor in SW_COMPUTER
                clk5[0] = instant("2026-12-18T09:00:00Z")
                ev_empty_sec = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=emptysec09",
                    title="行业标准讨论动态",
                    summary="暂无明确行业归属。",
                    published_at="2026-12-18T08:40:00Z",
                    received_at="2026-12-18T09:00:00Z",
                    run_id="r5-es-09",
                    subject="CISA",
                    action="issue_notice",
                    object_name="standard_x",
                    report_period="2026-12",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=(),
                    direction="neutral",
                )
                est5b.ingest_normalized_events([ev_empty_sec])
                es_id = [e["event_id"] for e in est5b.load_events_as_of("2026-12-18T09:00:00Z") if e["object_name"] == "standard_x"][0]
                clk5[0] = instant("2026-12-18T10:00:00Z")
                apply_human_event_decision(
                    est5b,
                    event_id=es_id,
                    action="confirm",
                    trade_date="2026-12-18",
                    as_of_utc="2026-12-18T10:00:00Z",
                    impact_sectors=(),
                    impact_level="low",
                    direction="neutral",
                    actual_event_date="2026-12-18",
                )
                ev_empty_ooo = normalize_to_v3_event(
                    source_id="eastmoney_fast_news",
                    source_tier="tier_b_fast_news",
                    source_license="eastmoney_public_feed",
                    locator="https://finance.eastmoney.com/a/empty08.html",
                    title="早期传闻提及计算机行业",
                    summary="八点传闻。",
                    published_at="2026-12-18T07:50:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    run_id="r5-es-08",
                    subject="CISA",
                    action="issue_notice",
                    object_name="standard_x",
                    report_period="2026-12",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=("SW_COMPUTER",),
                    direction="positive",
                )
                est5b.ingest_normalized_events([ev_empty_ooo])
                after_es_10 = [e for e in est5b.load_events_as_of("2026-12-18T10:00:00Z") if e["event_id"] == es_id][0]
                self.assertEqual(after_es_10["effective_status"], "confirmed")
                self.assertEqual(after_es_10["impact_sectors"], [])
                mid_es_0830 = [e for e in est5b.load_events_as_of("2026-12-18T08:30:00Z") if e["event_id"] == es_id][0]
                self.assertEqual(mid_es_0830["impact_sectors"], ["SW_COMPUTER"])

                # 3d) R5-07: Same source/title/locator/published_at with modified report_period & earlier received_at rejected (no duplicate confirm!)
                ev_rp_1 = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/sameitem.htm",
                    title="FOMC statement was approved",
                    summary="Approved today.",
                    published_at="2026-12-18T05:30:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    run_id="r5-rp1",
                    subject="FOMC",
                    action="issue_statement",
                    object_name="federal_funds_rate",
                    report_period="2026-12",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=("SW_BANK",),
                    direction="positive",
                    has_occurrence_cue=True,
                )
                ev_rp_2 = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/sameitem.htm",
                    title="FOMC statement was approved",
                    summary="Approved today.",
                    published_at="2026-12-18T05:30:00Z",
                    received_at="2026-12-18T06:00:00Z",
                    run_id="r5-rp2",
                    subject="FOMC",
                    action="issue_statement",
                    object_name="federal_funds_rate",
                    report_period="2026-11",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=("SW_BANK",),
                    direction="positive",
                    has_occurrence_cue=True,
                )
                self.assertEqual(ev_rp_1["evidence_id"], ev_rp_2["evidence_id"])
                est5b.ingest_normalized_events([ev_rp_1])
                with self.assertRaisesRegex(Invalid, "duplicate_evidence_id_across_events"):
                    est5b.ingest_normalized_events([ev_rp_2])

            # 4. R5-10: Mixed V2 sec_edgar (08:00) + ACK (08:30) + fed_press (09:00) drops contaminated ACK upon migration
            v2_ack_db = tmp_p / "v2_sec_ack.sqlite3"
            with V2EventStore(v2_ack_db) as v2a:
                c_sec = NormalizedEventCandidate(
                    evidence_id="e_sec_0",
                    source_id="sec_edgar",
                    source_license="sec_public_filing",
                    locator="https://www.sec.gov/Archives/edgar/data/1/filing.htm",
                    title="SEC 8-K",
                    summary="SEC filing.",
                    source_timezone="America/New_York",
                    published_at="2026-12-18T07:50:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    raw_time_span="2026-12-22",
                    event_date="2026-12-22",
                    event_date_end=None,
                    date_precision="exact_day",
                    subject="FOMC",
                    action="meeting",
                    object_name="POLICY_RATE",
                    report_period="2026-12",
                    canonical_key="ck_r5_sec_ack",
                    impact_sectors=("SW_POWER_EQUIP",),
                    impact_level="high",
                    is_official_reschedule=False,
                    needs_verification=False,
                    ambiguity_reason=None,
                    run_id="r-v2-sec",
                )
                c_fed = NormalizedEventCandidate(
                    evidence_id="e_fed_1",
                    source_id="fed_press",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/m20261222.htm",
                    title="美联储政策会议日程预告",
                    summary="正式排期2026年12月22日召开。",
                    source_timezone="America/New_York",
                    published_at="2026-12-18T08:50:00Z",
                    received_at="2026-12-18T09:00:00Z",
                    raw_time_span="2026-12-22",
                    event_date="2026-12-22",
                    event_date_end=None,
                    date_precision="exact_day",
                    subject="FOMC",
                    action="meeting",
                    object_name="POLICY_RATE",
                    report_period="2026-12",
                    canonical_key="ck_r5_sec_ack",
                    impact_sectors=("SW_BANK",),
                    impact_level="high",
                    is_official_reschedule=False,
                    needs_verification=False,
                    ambiguity_reason=None,
                    run_id="r-v2-fed",
                )
                v2a.ingest_candidates([c_sec, c_fed])
                v2_eid_m = v2a.db.execute("SELECT event_id FROM v2_events LIMIT 1").fetchone()[0]
                v2a.db.execute(
                    """
                    INSERT INTO v2_event_reminder_acks (
                        event_id, revision, broadcast_date, reminder_key, run_id, trigger_reasons_json, acked_at
                    ) VALUES (?, 1, '2026-12-18', 'k-sec', 'r-sec-ack', '["initial_broadcast"]', '2026-12-18T08:30:00Z')
                    """,
                    (v2_eid_m,),
                )
                v2a.db.commit()

            with V3EventStore(tmp_p / "v3_clean_ack.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as est_ca:
                imp_ack = est_ca.import_from_v2_event_db(v2_ack_db, record_kind="formal")
                self.assertEqual(imp_ack["imported_events"], 1)
                self.assertEqual(imp_ack["acks_imported"], 0)
                rem_ca = est_ca.query_due_reminders("2026-12-18", cal, as_of_utc="2026-12-18T10:00:00Z")
                self.assertEqual(len(rem_ca["due_reminders"]), 1)

            # 5. R5-14 + R5-15 + R5-16: Shared cross-DB 8/day budget cap, live cancel before Role 0 write, idempotent completed finalize post-midnight
            cli_r5_dir = tmp_p / "cli_r5_cap_dir"
            cli_r5_dir.mkdir()
            (cli_r5_dir / "v3_outbound_policy.json").write_text(json.dumps(pol), encoding="utf-8")
            with V3EventStore(cli_r5_dir / "v3_events.sqlite3", clock=lambda: instant("2026-12-18T08:00:00Z")) as ce5:
                ev_f1 = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=cap_f1",
                    title="算力芯片新品发布预期",
                    summary="市场关注算力产业链。",
                    published_at="2026-12-18T07:50:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    run_id="r5-cf",
                    impact_sectors=("SW_ELECTRONICS",),
                    impact_level="high",
                )
                ce5.ingest_normalized_events([ev_f1], record_kind="formal")
                ev_r1 = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=cap_r1",
                    title="新能源回放快讯样本",
                    summary="用于验证日上限。",
                    published_at="2026-12-18T07:50:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    run_id="r5-cr",
                    impact_sectors=("SW_POWER_EQUIP",),
                    impact_level="high",
                )
                ev_r1["record_kind"] = "replay"
                ce5.ingest_normalized_events([ev_r1], record_kind="replay")

            # Seed 6 completed formal attempts in v3_budget.sqlite3
            with V3RoleBudgetStore(cli_r5_dir / "v3_budget.sqlite3", clock=lambda: instant("2026-12-18T08:00:00Z")) as bf:
                for run_idx in range(2):
                    rid = f"f-run-{run_idx}"
                    bf.reserve_run_upfront(run_id=rid, day=None, model="deepseek-chat", input_digest=f"d{run_idx}")
                    for rl in ("role0_event_triage_llm", "role1_analyst_llm", "role2_risk_reviewer_llm"):
                        bf.claim_attempt(run_id=rid, role=rl, attempt=1)
                        bf.settle_attempt(
                            run_id=rid,
                            role=rl,
                            attempt=1,
                            status="completed",
                            usage={"prompt_tokens": 5, "completion_tokens": 5, "total_tokens": 10},
                        )
                    bf.finalize_run(run_id=rid, final_status="completed")

            # Remaining budget across v3_budget_replay.sqlite3 is only 2 -> requesting 3 roles MUST deny, 1 role twice hits cap at total 8!
            with V3RoleBudgetStore(cli_r5_dir / "v3_budget_replay.sqlite3", clock=lambda: instant("2026-12-18T08:00:00Z")) as br:
                with self.assertRaisesRegex(V3BudgetDenied, "insufficient_v3_role_budget"):
                    br.reserve_run_upfront(
                        run_id="rp-too-much",
                        day=None,
                        model="deepseek-chat",
                        input_digest="dr3",
                        record_kind="replay",
                    )
                br.reserve_run_upfront(
                    run_id="rp-one-1",
                    day=None,
                    model="deepseek-chat",
                    input_digest="dr1",
                    roles=("role0_event_triage_llm",),
                    record_kind="replay",
                )
                br.claim_attempt(run_id="rp-one-1", role="role0_event_triage_llm", attempt=1)
                br.settle_attempt(run_id="rp-one-1", role="role0_event_triage_llm", attempt=1, status="failed_unbilled")
                br.claim_attempt(run_id="rp-one-1", role="role0_event_triage_llm", attempt=2)
                br.settle_attempt(
                    run_id="rp-one-1",
                    role="role0_event_triage_llm",
                    attempt=2,
                    status="completed",
                    usage={"prompt_tokens": 5, "completion_tokens": 5, "total_tokens": 10},
                )
                br.finalize_run(run_id="rp-one-1", final_status="completed")
                with self.assertRaisesRegex(V3BudgetDenied, "insufficient_v3_role_budget"):
                    br.reserve_run_upfront(
                        run_id="rp-overflow",
                        day=None,
                        model="deepseek-chat",
                        input_digest="dr2",
                        roles=("role0_event_triage_llm",),
                        record_kind="replay",
                    )

            # R5-15: Concurrent human cancel before Role 0 writes queue prevents resurrecting pending_human
            r5_clk = [instant("2026-12-18T08:00:00Z")]
            with (
                V3EventStore(tmp_p / "r5_conc_e.sqlite3", clock=lambda: r5_clk[0]) as est_c,
                V3RoleBudgetStore(tmp_p / "r5_conc_b.sqlite3", clock=lambda: r5_clk[0]) as bst_c,
            ):
                ev_conc = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=conc1",
                    title="电力电网基建规划",
                    summary="市场关注招标进程。",
                    published_at="2026-12-18T07:50:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    run_id="r5-conc",
                    impact_sectors=("SW_POWER_EQUIP",),
                    impact_level="high",
                )
                est_c.ingest_normalized_events([ev_conc])
                eid_cc = est_c.load_events_as_of("2026-12-18T08:00:00Z")[0]["event_id"]

                def cancel_during_llm(_req):
                    r5_clk[0] = instant("2026-12-18T08:01:00Z")
                    apply_human_event_decision(
                        est_c,
                        event_id=eid_cc,
                        action="cancel",
                        trade_date="2026-12-18",
                        as_of_utc="2026-12-18T08:01:00Z",
                    )
                    return (
                        200,
                        {},
                        json.dumps(
                            {
                                "choices": [
                                    {
                                        "finish_reason": "stop",
                                        "message": {
                                            "content": json.dumps(
                                                {
                                                    "triage_items": [
                                                        {
                                                            "event_id": eid_cc,
                                                            "proposed_impact_level": "medium",
                                                            "proposed_direction": "positive",
                                                            "proposed_sectors": ["SW_POWER_EQUIP"],
                                                            "rationale": "电网初筛说明。",
                                                        }
                                                    ]
                                                },
                                                ensure_ascii=False,
                                            )
                                        },
                                    }
                                ],
                                "usage": {"prompt_tokens": 5, "completion_tokens": 5, "total_tokens": 10},
                            }
                        ).encode("utf-8"),
                    )

                res_conc = run_role0_triage(
                    event_store=est_c,
                    budget_store=bst_c,
                    outbound_policy=pol,
                    trade_date="2026-12-18",
                    as_of_utc="2026-12-18T08:00:00Z",
                    run_id="r5-conc-run",
                    transport=cancel_during_llm,
                )
                self.assertEqual(res_conc["status"], "OK")
                self.assertEqual(res_conc["triaged_count"], 0)
                self.assertEqual(list_human_triage_queue(est_c), [])
                self.assertEqual(
                    est_c.load_events_as_of("2026-12-18T08:05:00Z")[0]["effective_status"],
                    "cancelled",
                )

            # R5-16: Repeat finalize_run("completed") after midnight keeps already-completed run status='completed'
            idem_clks = iter(
                [
                    instant("2026-12-18T15:58:00Z"),
                    instant("2026-12-18T15:58:10Z"),
                    instant("2026-12-18T15:58:15Z"),
                    instant("2026-12-18T15:58:20Z"),
                    instant("2026-12-18T15:58:25Z"),
                    instant("2026-12-18T15:58:30Z"),
                    instant("2026-12-18T15:58:35Z"),
                    instant("2026-12-18T15:59:00Z"),  # initial finalize before midnight
                    instant("2026-12-18T16:00:05Z"),  # repeat finalize after midnight CST
                ]
            )
            with V3RoleBudgetStore(tmp_p / "r5_fin_idem.sqlite3", clock=lambda: next(idem_clks)) as bst_fi:
                bst_fi.reserve_run_upfront(run_id="r5-fi", day=None, model="deepseek-chat", input_digest="dfi")
                for rl in ("role0_event_triage_llm", "role1_analyst_llm", "role2_risk_reviewer_llm"):
                    bst_fi.claim_attempt(run_id="r5-fi", role=rl, attempt=1)
                    bst_fi.settle_attempt(
                        run_id="r5-fi",
                        role=rl,
                        attempt=1,
                        status="completed",
                        usage={"prompt_tokens": 5, "completion_tokens": 5, "total_tokens": 10},
                    )
                bst_fi.finalize_run(run_id="r5-fi", final_status="completed")
                bst_fi.finalize_run(run_id="r5-fi", final_status="completed")
                st_fi = bst_fi.db.execute("SELECT status FROM v3_budget_runs WHERE run_id = 'r5-fi'").fetchone()[0]
                self.assertEqual(st_fi, "completed")
            _ = ev_res_mod

    def test_round6_regressions(self):
        import json
        import sqlite3
        import tempfile
        from contextlib import closing
        from pathlib import Path

        from market_intelligence.models import Invalid, instant
        from market_intelligence.v2_contracts import load_v2_taxonomy
        from market_intelligence.v3_event_resolution import (
            V3BudgetDenied,
            V3RoleBudgetStore,
            _scan_role0_prompt_clean,
            _validate_role0_response,
            apply_human_event_decision,
            default_v3_outbound_policy_dict,
            evaluate_role0_outbound_gate,
            list_human_triage_queue,
            resolve_tier_a_events,
            run_role0_triage,
        )
        from market_intelligence.v3_event_store import V3EventStore
        from market_intelligence.v3_sources import import_v1_news_evidence_db, normalize_to_v3_event

        ts = "2026-12-18T08:00:00Z"
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)

            # 1. P0-01 & P1-13: English word boundaries, negation, future schedule, strict bool & nvidia_ir max floor
            neg_samples = (
                "Policy notice remains unpublished and unapproved pending review.",
                "The draft won't be approved this quarter.",
                "No tariff cut was approved at the meeting.",
                "Guidelines will take effect on 2026-12-25 and are going to come into effect later.",
                "Non-binding and ineffective draft statement.",
            )
            for idx, headline in enumerate(neg_samples):
                ev_neg = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator=f"https://www.federalreserve.gov/newsevents/pressreleases/neg-{idx}.htm",
                    title=headline,
                    summary=headline,
                    published_at=ts,
                    received_at=ts,
                    run_id="r6-neg",
                )
                self.assertFalse(ev_neg["has_occurrence_cue"], f"False positive occurrence for: {headline}")

            with self.assertRaisesRegex(Invalid, "invalid_boolean_flag:has_occurrence_cue"):
                normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/bool1.htm",
                    title="FOMC holds rates steady",
                    summary="Official statement.",
                    published_at=ts,
                    received_at=ts,
                    run_id="r6-bool",
                    has_occurrence_cue="true",  # type: ignore[arg-type]
                )

            v1_nv = tmp_p / "v1_nvidia.sqlite3"
            nv_doc = json.dumps(
                [
                    {
                        "title": "NVIDIA Official Release on GPU Architecture",
                        "item_url": "https://nvidianews.nvidia.com/news/r6",
                        "published_at": "2026-12-10T01:00:00Z",
                        "retrieved_at": "2026-12-10T03:00:00Z",
                        "fetched_at": "2026-12-10T04:00:00Z",
                        "run_mode": "live_observation",
                    }
                ]
            )
            with closing(sqlite3.connect(v1_nv)) as c, c:
                c.execute("CREATE TABLE daily_evidence (source TEXT, document TEXT)")
                c.execute("INSERT INTO daily_evidence VALUES ('nvidia_ir', ?)", (nv_doc,))
            with V3EventStore(tmp_p / "r6_nv.sqlite3", clock=lambda: instant("2026-12-18T09:00:00Z")) as est_nv:
                with self.assertRaisesRegex(Invalid, "v1_import_received_at_backdate_forbidden:nvidia_ir"):
                    import_v1_news_evidence_db(
                        v1_nv,
                        event_store=est_nv,
                        received_at_override="2026-12-10T03:30:00Z",
                    )
                imp_nv = import_v1_news_evidence_db(v1_nv, event_store=est_nv)
                self.assertEqual(imp_nv["events_ingested"]["created_events"], 1)
                nv_loaded = est_nv.load_events_as_of("2026-12-10T04:00:00Z")[0]
                self.assertEqual(nv_loaded["evidence"][0]["received_at_utc"], "2026-12-10T04:00:00.000000Z")

            # 2. P0-02, P1-03, P1-04, P1-06, P1-08, P1-14 inside V3EventStore + resolve_tier_a_events
            with V3EventStore(tmp_p / "r6_ev.sqlite3", clock=lambda: instant("2026-12-18T09:00:00Z")) as est:
                # 2a) Speculative Tier B sector/impact MUST NOT leak into Tier A confirmed state
                ev_tb = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=r6tb",
                    title="电网设备行业讨论",
                    summary="计算机与软件板块同步关注。",
                    published_at="2026-12-18T06:00:00Z",
                    received_at="2026-12-18T06:30:00Z",
                    run_id="r6-tb",
                    subject="PBOC",
                    action="adjust",
                    object_name="MLF",
                    report_period="2026-12",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=("SW_COMPUTER",),
                    impact_level="high",
                    direction="positive",
                )
                self.assertFalse(ev_tb["has_rumor_cue"])
                ev_ta = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/r6-mlf.htm",
                    title="Federal Reserve announced and approved policy rate adjustment",
                    summary="Official policy execution approved today.",
                    published_at="2026-12-18T07:30:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    run_id="r6-ta",
                    subject="PBOC",
                    action="adjust",
                    object_name="MLF",
                    report_period="2026-12",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=("SW_BANK",),
                    impact_level="medium",
                    direction="positive",
                    has_occurrence_cue=True,
                )
                est.ingest_normalized_events([ev_tb, ev_ta])
                res_ta = resolve_tier_a_events(est, trade_date="2026-12-18", as_of_utc="2026-12-18T08:00:00Z")
                self.assertEqual(res_ta["auto_confirmed_count"], 1)
                snap_ta = est.load_events_as_of("2026-12-18T08:00:00Z")[0]
                self.assertEqual(snap_ta["effective_status"], "confirmed")
                self.assertEqual(snap_ta["impact_sectors"], ["SW_BANK"])
                self.assertEqual(snap_ta["impact_level"], "medium")

                # 2b) P1-03: Direct apply_state_transition cannot forge tier_a_auto_confirmed without resolution anchor/record_kind
                with self.assertRaisesRegex(Invalid, "confirmed_transition_requires_resolution_record|tier_a_auto_confirm_evidence_missing"):
                    ev_fake_ta = normalize_to_v3_event(
                        source_id="fed_press",
                        source_tier="tier_a_official",
                        source_license="fed_public_official",
                        locator="https://www.federalreserve.gov/newsevents/pressreleases/r6-fake.htm",
                        title="Official release announced and approved",
                        summary="Approved today.",
                        published_at="2026-12-18T07:30:00Z",
                        received_at="2026-12-18T08:00:00Z",
                        run_id="r6-fake-ta",
                        subject="FED",
                        action="announce",
                        object_name="FFR",
                        report_period="2026-12",
                        raw_time_span="2026-12-18",
                        event_date="2026-12-18",
                        date_precision="exact_day",
                        impact_sectors=("SW_BANK",),
                        impact_level="medium",
                        direction="positive",
                        has_occurrence_cue=True,
                    )
                    est.ingest_normalized_events([ev_fake_ta])
                    fake_eid = next(
                        e["event_id"] for e in est.load_events_as_of("2026-12-18T08:00:00Z") if e["object_name"] == "FFR"
                    )
                    est.apply_state_transition(
                        event_id=fake_eid,
                        change_type="tier_a_auto_confirmed",
                        status="confirmed",
                        effective_received_at_utc="2026-12-18T08:00:00Z",
                        direction="positive",
                        actual_event_date="2026-12-18",
                        confirmed_anchor_utc="2026-12-18T08:00:00Z",
                    )

                # 2c) P1-04: Forged evidence_digest and non-bool cue rejected at ingestion
                bad_dig_ev = dict(ev_tb)
                bad_dig_ev["evidence_digest"] = "0" * 64
                with self.assertRaisesRegex(Invalid, "evidence_digest_mismatch"):
                    est.ingest_normalized_events([bad_dig_ev])

                bad_cue_ev = dict(ev_tb)
                bad_cue_ev["has_rumor_cue"] = 1  # type: ignore[assignment]
                with self.assertRaisesRegex(Invalid, "invalid_bool_field:has_rumor_cue"):
                    est.ingest_normalized_events([bad_cue_ev])

                # 2d) P1-06: Human confirmation cannot backdate before runtime clock (2026-12-18T09:00:00Z)
                ev_hum = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=r6hum",
                    title="电网设备会议召开",
                    summary="讨论新年度招标计划。",
                    published_at="2026-12-18T07:00:00Z",
                    received_at="2026-12-18T07:10:00Z",
                    run_id="r6-hum",
                    impact_sectors=("SW_POWER_EQUIP",),
                    impact_level="medium",
                )
                est.ingest_normalized_events([ev_hum])
                hum_eid = next(
                    e["event_id"] for e in est.load_events_as_of("2026-12-18T09:00:00Z") if e["title"] == "电网设备会议召开"
                )
                with self.assertRaisesRegex(Invalid, "human_decision_cannot_backdate_before_clock"):
                    apply_human_event_decision(
                        est,
                        event_id=hum_eid,
                        action="confirm",
                        trade_date="2026-12-18",
                        as_of_utc="2026-12-18T08:30:00Z",
                        direction="positive",
                        actual_event_date="2026-12-18",
                    )

                # 2e) P1-14: Reminder ACK cannot target a future broadcast_date
                with self.assertRaisesRegex(Invalid, "ack_broadcast_date_after_acked_at"):
                    est.record_reminder_acks(
                        items=[
                            {
                                "event_id": hum_eid,
                                "revision": 1,
                                "trigger_reasons": ["initial_broadcast"],
                            }
                        ],
                        broadcast_date="2026-12-21",
                        run_id="r6-ack-run",
                        acked_at_utc="2026-12-18T08:00:00Z",
                    )

            # 3. P1-08: Linear O(k) chronological OOO replay across 8 alternating-direction inserts
            with V3EventStore(tmp_p / "r6_ooo.sqlite3", clock=lambda: instant("2026-12-18T10:00:00Z")) as est_ooo:
                ooo_sectors = (
                    "SW_POWER_EQUIP",
                    "SW_BANK",
                    "SW_COMPUTER",
                    "SW_ELECTRONICS",
                    "SW_FOOD_BEV",
                    "SW_COAL",
                    "SW_STEEL",
                    "SW_AUTO",
                )
                for hour in (8, 7, 6, 5, 4, 3, 2, 1):
                    dir_v = "positive" if hour % 2 == 1 else "negative"
                    ev_h = normalize_to_v3_event(
                        source_id="sina_7x24_finance" if hour % 2 == 1 else "eastmoney_fast_news",
                        source_tier="tier_b_fast_news",
                        source_license="sina_finance_public_feed" if hour % 2 == 1 else "eastmoney_fastnews_public_feed",
                        locator=f"https://zhibo.sina.com.cn/api/zhibo/feed?id=ooo-{hour}",
                        title=f"电力行业动态阶段{hour}",
                        summary=f"行业跟踪阶段{hour}",
                        published_at=f"2026-12-18T0{hour}:00:00Z",
                        received_at=f"2026-12-18T0{hour}:10:00Z",
                        run_id=f"r6-ooo-{hour}",
                        subject="SECTOR",
                        action="track",
                        object_name="GRID",
                        report_period="2026-12",
                        impact_sectors=(ooo_sectors[hour - 1],),
                        impact_level="medium",
                        direction=dir_v,
                    )
                    est_ooo.ingest_normalized_events([ev_h])
                ooo_row = est_ooo.db.execute("SELECT event_id FROM v3_events").fetchone()
                ooo_eid = ooo_row["event_id"]
                ver_cnt = est_ooo.db.execute(
                    "SELECT COUNT(*) FROM v3_event_state_versions WHERE event_id = ?",
                    (ooo_eid,),
                ).fetchone()[0]
                self.assertLessEqual(ver_cnt, 10)
                snap_h1 = est_ooo.load_events_as_of("2026-12-18T01:15:00Z")[0]
                self.assertEqual(snap_h1["direction"], "positive")
                self.assertEqual(snap_h1["impact_sectors"], ["SW_POWER_EQUIP"])
                snap_h4 = est_ooo.load_events_as_of("2026-12-18T04:15:00Z")[0]
                self.assertEqual(len(snap_h4["impact_sectors"]), 4)
                snap_h8 = est_ooo.load_events_as_of("2026-12-18T08:15:00Z")[0]
                self.assertEqual(snap_h8["direction"], "positive")
                self.assertEqual(len(snap_h8["impact_sectors"]), 8)

            # 4. P1-02: Cross-sibling account unresolved usage lock & attempt=1 budget guard
            acc_dir = tmp_p / "acct"
            acc_dir.mkdir()
            with (
                V3RoleBudgetStore(acc_dir / "v3_budget_shadow.sqlite3", clock=lambda: instant(ts)) as b_shad,
                V3RoleBudgetStore(acc_dir / "v3_budget_formal.sqlite3", clock=lambda: instant(ts)) as b_form,
            ):
                b_shad.reserve_run_upfront(
                    run_id="shad-1",
                    day=None,
                    model="deepseek-chat",
                    input_digest="ds1",
                    roles=("role0_event_triage_llm",),
                    record_kind="shadow",
                )
                b_form.reserve_run_upfront(
                    run_id="form-pre",
                    day=None,
                    model="deepseek-chat",
                    input_digest="dfp",
                )
                b_shad.claim_attempt(run_id="shad-1", role="role0_event_triage_llm", attempt=1)
                with self.assertRaisesRegex(V3BudgetDenied, "unresolved_model_usage"):
                    b_form.reserve_run_upfront(run_id="form-blk", day=None, model="deepseek-chat", input_digest="dfb")
                with self.assertRaisesRegex(V3BudgetDenied, "unresolved_model_usage"):
                    b_form.claim_attempt(run_id="form-pre", role="role0_event_triage_llm", attempt=1)
                b_shad.settle_attempt(
                    run_id="shad-1",
                    role="role0_event_triage_llm",
                    attempt=1,
                    status="unknown_usage",
                    usage=None,
                    reason="timeout",
                )
                with self.assertRaisesRegex(V3BudgetDenied, "unresolved_model_usage"):
                    b_form.claim_attempt(run_id="form-pre", role="role0_event_triage_llm", attempt=1)

            # 5. P1-11 & P2-02 & P1-05: Escaped/encoded prompt & rationale leaks + mixed-license strip + stale queue skip
            self.assertTrue(_scan_role0_prompt_clean([{"title": r'\"api_key\"=\"my_secret_123\"'}]))
            self.assertTrue(_scan_role0_prompt_clean([{"title": "https%3A%2F%2Fapi.deepseek.com%2Fv1"}]))
            tax = load_v2_taxonomy()
            bad_resp = json.dumps(
                {
                    "choices": [
                        {
                            "finish_reason": "stop",
                            "message": {
                                "content": json.dumps(
                                    {
                                        "triage_items": [
                                            {
                                                "event_id": "e1",
                                                "proposed_impact_level": "medium",
                                                "proposed_direction": "positive",
                                                "proposed_sectors": ["SW_BANK"],
                                                "rationale": "参考 600519%2ESH 与 api%2Etushare%2Epro 走势",
                                            }
                                        ]
                                    },
                                    ensure_ascii=False,
                                )
                            },
                        }
                    ],
                    "usage": {"prompt_tokens": 5, "completion_tokens": 5, "total_tokens": 10},
                }
            ).encode("utf-8")
            with self.assertRaisesRegex(Invalid, "role0_rationale_guard_failed"):
                _validate_role0_response(bad_resp, allowed_event_ids={"e1"}, taxonomy=tax)

            # Mixed-license row stripping (P2-02) + idempotency
            pol = default_v3_outbound_policy_dict(allow_external_model_input=True)
            with (
                V3EventStore(tmp_p / "r6_mix_ev.sqlite3", clock=lambda: instant(ts)) as est_m,
                V3RoleBudgetStore(tmp_p / "r6_mix_bd.sqlite3", clock=lambda: instant(ts)) as bst_m,
            ):
                ev_m1 = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=mix1",
                    title="电网设备招标推进",
                    summary="招标有序开展。",
                    published_at="2026-12-18T06:00:00Z",
                    received_at="2026-12-18T06:30:00Z",
                    run_id="r6-mix-1",
                    subject="GRID",
                    action="tender",
                    object_name="UHV",
                    report_period="2026-12",
                    impact_sectors=("SW_POWER_EQUIP",),
                    impact_level="medium",
                )
                ev_m2 = normalize_to_v3_event(
                    source_id="unknown_private_feed",
                    source_tier="tier_b_fast_news",
                    source_license="unknown_unregistered_license",
                    locator="https://example.invalid/secret",
                    title="机密未授权标题",
                    summary="机密未授权摘要。",
                    published_at="2026-12-18T07:00:00Z",
                    received_at="2026-12-18T07:30:00Z",
                    run_id="r6-mix-2",
                    subject="GRID",
                    action="tender",
                    object_name="UHV",
                    report_period="2026-12",
                    raw_time_span="2026-12-25",
                    event_date="2026-12-25",
                    date_precision="exact_day",
                    impact_sectors=("SW_COMPUTER",),
                    impact_level="high",
                )
                est_m.ingest_normalized_events([ev_m1, ev_m2])
                mix_loaded = est_m.load_events_as_of(ts)
                self.assertEqual(len(mix_loaded), 1)
                mix_eid = mix_loaded[0]["event_id"]

                gate_mix = evaluate_role0_outbound_gate(mix_loaded, pol)
                self.assertTrue(gate_mix["allow_llm"])
                self.assertEqual(gate_mix["stripped_licenses"], ["unknown_unregistered_license"])
                self.assertEqual(len(gate_mix["allowed_events"]), 1)
                self.assertEqual(gate_mix["allowed_events"][0]["title"], "电网设备招标推进")
                self.assertEqual(gate_mix["allowed_events"][0]["impact_sectors"], ["SW_POWER_EQUIP"])
                self.assertIsNone(gate_mix["allowed_events"][0]["effective_event_date"])

                r0_mix = run_role0_triage(
                    event_store=est_m,
                    budget_store=bst_m,
                    outbound_policy=pol,
                    trade_date="2026-12-18",
                    as_of_utc=ts,
                    run_id="r6-mix-run",
                    transport=lambda _req: (
                        200,
                        {},
                        json.dumps(
                            {
                                "choices": [
                                    {
                                        "finish_reason": "stop",
                                        "message": {
                                            "content": json.dumps(
                                                {
                                                    "triage_items": [
                                                        {
                                                            "event_id": mix_eid,
                                                            "proposed_impact_level": "medium",
                                                            "proposed_direction": "positive",
                                                            "proposed_sectors": ["SW_POWER_EQUIP"],
                                                            "rationale": "电网招标推进，关注电力设备订单。",
                                                        }
                                                    ]
                                                },
                                                ensure_ascii=False,
                                            )
                                        },
                                    }
                                ],
                                "usage": {"prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20},
                            }
                        ).encode("utf-8"),
                    ),
                )
                self.assertEqual(r0_mix["status"], "OK")
                self.assertEqual(r0_mix["triaged_count"], 1)
                self.assertEqual(r0_mix["stripped_licenses"], ["unknown_unregistered_license"])
                r0_mix2 = run_role0_triage(
                    event_store=est_m,
                    budget_store=bst_m,
                    outbound_policy=pol,
                    trade_date="2026-12-18",
                    as_of_utc=ts,
                    run_id="r6-mix-run-2",
                    transport=lambda _req: (_ for _ in ()).throw(AssertionError("must_be_idempotent")),
                )
                self.assertEqual(r0_mix2["status"], "NO_PENDING_EVENTS")

            # Stale revision/digest skip in _write_triage_queue_entries (P1-05)
            stale_clk = [instant("2026-12-18T08:00:00Z")]
            with (
                V3EventStore(tmp_p / "r6_stale_ev.sqlite3", clock=lambda: stale_clk[0]) as est_s,
                V3RoleBudgetStore(tmp_p / "r6_stale_bd.sqlite3", clock=lambda: stale_clk[0]) as bst_s,
            ):
                ev_s1 = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=stale1",
                    title="电网设备工程动态",
                    summary="初步消息。",
                    published_at="2026-12-18T07:50:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    run_id="r6-st-1",
                    subject="GRID",
                    action="build",
                    object_name="LINE",
                    report_period="2026-12",
                    impact_sectors=("SW_POWER_EQUIP",),
                    impact_level="medium",
                )
                est_s.ingest_normalized_events([ev_s1])
                st_eid = est_s.load_events_as_of("2026-12-18T08:00:00Z")[0]["event_id"]

                def mutate_ev_during_llm(_req):
                    stale_clk[0] = instant("2026-12-18T08:02:00Z")
                    ev_s2 = normalize_to_v3_event(
                        source_id="eastmoney_fast_news",
                        source_tier="tier_b_fast_news",
                        source_license="eastmoney_fastnews_public_feed",
                        locator="https://kuaixun.eastmoney.com/r6/stale2",
                        title="电网设备工程新进展",
                        summary="补充方向调整。",
                        published_at="2026-12-18T08:01:00Z",
                        received_at="2026-12-18T08:02:00Z",
                        run_id="r6-st-2",
                        subject="GRID",
                        action="build",
                        object_name="LINE",
                        report_period="2026-12",
                        impact_sectors=("SW_POWER_EQUIP",),
                        impact_level="high",
                        direction="negative",
                    )
                    est_s.ingest_normalized_events([ev_s2])
                    return (
                        200,
                        {},
                        json.dumps(
                            {
                                "choices": [
                                    {
                                        "finish_reason": "stop",
                                        "message": {
                                            "content": json.dumps(
                                                {
                                                    "triage_items": [
                                                        {
                                                            "event_id": st_eid,
                                                            "proposed_impact_level": "medium",
                                                            "proposed_direction": "positive",
                                                            "proposed_sectors": ["SW_POWER_EQUIP"],
                                                            "rationale": "初始消息说明。",
                                                        }
                                                    ]
                                                },
                                                ensure_ascii=False,
                                            )
                                        },
                                    }
                                ],
                                "usage": {"prompt_tokens": 5, "completion_tokens": 5, "total_tokens": 10},
                            }
                        ).encode("utf-8"),
                    )

                r0_st = run_role0_triage(
                    event_store=est_s,
                    budget_store=bst_s,
                    outbound_policy=pol,
                    trade_date="2026-12-18",
                    as_of_utc="2026-12-18T08:00:00Z",
                    run_id="r6-st-run",
                    transport=mutate_ev_during_llm,
                )
                self.assertEqual(r0_st["status"], "OK")
                self.assertEqual(r0_st["triaged_count"], 0)
                self.assertEqual(list_human_triage_queue(est_s), [])

            # 6. Exact Codex Round 6 counterexamples (P0-01..P0-03, P1-02, P1-09)
            from unittest.mock import patch

            r6_p01_cases = (
                "FOMC statement won't be approved",
                "No FOMC statement was approved",
                "FOMC statement will be effective",
                "FOMC statement remains unpublished",
                "FOMC declined to approve the plan",
            )
            with V3EventStore(tmp_p / "r6_p01_exact.sqlite3", clock=lambda: instant(ts)) as est_c1:
                for idx, txt in enumerate(r6_p01_cases):
                    ev_c = normalize_to_v3_event(
                        source_id="fed_press",
                        source_tier="tier_a_official",
                        source_license="fed_public_official",
                        locator=f"https://www.federalreserve.gov/newsevents/pressreleases/c6-{idx}.htm",
                        title=txt,
                        summary=txt,
                        published_at="2026-12-18T07:30:00Z",
                        received_at=ts,
                        run_id=f"r6-c1-{idx}",
                        subject="FOMC",
                        action="approve",
                        object_name=f"POL{idx}",
                        report_period="2026-12",
                        raw_time_span="2026-12-18",
                        event_date="2026-12-18",
                        date_precision="exact_day",
                        impact_sectors=("SW_BANK",),
                    )
                    self.assertFalse(ev_c["has_occurrence_cue"], f"Must reject occurrence for {txt}")
                    est_c1.ingest_normalized_events([ev_c])
                res_c1 = resolve_tier_a_events(est_c1, trade_date="2026-12-18", as_of_utc=ts)
                self.assertEqual(res_c1["auto_confirmed_count"], 0)
                self.assertEqual(len(res_c1["rejected_reasons"]), len(r6_p01_cases))

            # P0-02 race guard: stale pre-lock positive snapshot blocked when DB already has conflicting negative Tier A row
            with V3EventStore(tmp_p / "r6_p02_race.sqlite3", clock=lambda: instant("2026-12-18T09:00:00Z")) as est_r2:
                ev_r_pos = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/race-p.htm",
                    title="FOMC approved policy cut",
                    summary="Approved today.",
                    published_at="2026-12-18T07:30:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    run_id="r6-race-p",
                    subject="FOMC",
                    action="adjust",
                    object_name="SLF",
                    report_period="2026-12",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=("SW_BANK",),
                    direction="positive",
                    has_occurrence_cue=True,
                )
                est_r2.ingest_normalized_events([ev_r_pos])
                stale_pre_conflict = est_r2.load_events_as_of("2026-12-18T09:00:00Z")
                ev_r_neg = normalize_to_v3_event(
                    source_id="hkex_news",
                    source_tier="tier_a_official",
                    source_license="hkex_public_official",
                    locator="https://www.hkex.com.hk/news/race-n",
                    title="Official sanction adjustment announced",
                    summary="Announced tightening.",
                    published_at="2026-12-18T08:15:00Z",
                    received_at="2026-12-18T08:30:00Z",
                    run_id="r6-race-n",
                    subject="FOMC",
                    action="adjust",
                    object_name="SLF",
                    report_period="2026-12",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=("SW_BANK",),
                    direction="negative",
                    has_occurrence_cue=True,
                )
                est_r2.ingest_normalized_events([ev_r_neg])
                with patch.object(est_r2, "load_events_as_of", return_value=stale_pre_conflict):
                    res_r2 = resolve_tier_a_events(est_r2, trade_date="2026-12-18", as_of_utc="2026-12-18T09:00:00Z")
                self.assertEqual(res_r2["auto_confirmed_count"], 0)
                race_eid = stale_pre_conflict[0]["event_id"]
                self.assertEqual(res_r2["rejected_reasons"].get(race_eid), "conflicting_tier_a_occurrence_directions")

            # P0-03 custom sibling DB shares daily budget cap and unresolved lock
            acct2 = tmp_p / "acct_custom"
            acct2.mkdir()
            with (
                V3RoleBudgetStore(acct2 / "v3_budget_shadow_custom.sqlite3", clock=lambda: instant(ts)) as b_cust,
                V3RoleBudgetStore(acct2 / "v3_budget_replay_custom.sqlite3", clock=lambda: instant(ts)) as b_rep_c,
                V3RoleBudgetStore(acct2 / "v3_budget_formal.sqlite3", clock=lambda: instant(ts)) as b_form_c,
            ):
                b_cust.reserve_run_upfront(
                    run_id="cust-s1",
                    day=None,
                    model="deepseek-chat",
                    input_digest="dc1",
                    roles=("role0_event_triage_llm", "role1_analyst_llm", "role2_risk_reviewer_llm"),
                    record_kind="shadow",
                )
                b_rep_c.reserve_run_upfront(
                    run_id="cust-r1",
                    day=None,
                    model="deepseek-chat",
                    input_digest="dc2",
                    roles=("role0_event_triage_llm", "role1_analyst_llm", "role2_risk_reviewer_llm"),
                    record_kind="replay",
                )
                with self.assertRaisesRegex(V3BudgetDenied, "insufficient_v3_role_budget"):
                    b_form_c.reserve_run_upfront(run_id="cust-f1", day=None, model="deepseek-chat", input_digest="dcf")
                b_cust.claim_attempt(run_id="cust-s1", role="role0_event_triage_llm", attempt=1)
                with self.assertRaisesRegex(V3BudgetDenied, "unresolved_model_usage"):
                    b_form_c.reserve_run_upfront(run_id="cust-f2", day=None, model="deepseek-chat", input_digest="dcf2")

            # P1-02 double-escaped unicode & HTML entity leak checks
            for leak_s in (
                r'{\"api_key\":\"fake_secret_val_999\"}',
                r"api\u005fkey=fake_secret_val_999",
                r"api\\u005fkey=fake_secret_val_999",
                "600519&#46;SH",
            ):
                self.assertTrue(_scan_role0_prompt_clean([{"title": leak_s}]), f"Leak missed: {leak_s}")
            bad_html_resp = json.dumps(
                {
                    "choices": [
                        {
                            "finish_reason": "stop",
                            "message": {
                                "content": json.dumps(
                                    {
                                        "triage_items": [
                                            {
                                                "event_id": "e1",
                                                "proposed_impact_level": "medium",
                                                "proposed_direction": "positive",
                                                "proposed_sectors": ["SW_BANK"],
                                                "rationale": "关注 600519&#46;SH 表现",
                                            }
                                        ]
                                    },
                                    ensure_ascii=False,
                                )
                            },
                        }
                    ],
                    "usage": {"prompt_tokens": 5, "completion_tokens": 5, "total_tokens": 10},
                }
            ).encode("utf-8")
            with self.assertRaisesRegex(Invalid, "role0_rationale_guard_failed"):
                _validate_role0_response(bad_html_resp, allowed_event_ids={"e1"}, taxonomy=tax)

            # P1-09 backdated 08:00 Tier A exact-day evidence with explicit needs_verification=True preserves needs_verification=True
            with V3EventStore(tmp_p / "r6_p109.sqlite3", clock=lambda: instant("2026-12-18T10:00:00Z")) as est_nv9:
                ev_nv9_late = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/nv9-late.htm",
                    title="FOMC liquidity facility follow-up",
                    summary="Pending confirmation.",
                    published_at="2026-12-18T08:50:00Z",
                    received_at="2026-12-18T09:00:00Z",
                    run_id="r6-nv9-late",
                    subject="FOMC",
                    action="review",
                    object_name="SRF",
                    report_period="2026-12",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=("SW_BANK",),
                )
                ev_nv9_late["needs_verification"] = True
                est_nv9.ingest_normalized_events([ev_nv9_late])
                ev_nv9_early = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/nv9-early.htm",
                    title="FOMC announced exact-day SRF check",
                    summary="Requires verification.",
                    published_at="2026-12-18T07:50:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    run_id="r6-nv9-early",
                    subject="FOMC",
                    action="review",
                    object_name="SRF",
                    report_period="2026-12",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=("SW_BANK",),
                )
                ev_nv9_early["needs_verification"] = True
                est_nv9.ingest_normalized_events([ev_nv9_early])
                snap_nv9_0830 = est_nv9.load_events_as_of("2026-12-18T08:30:00Z")[0]
                self.assertTrue(snap_nv9_0830["needs_verification"])
                self.assertEqual(snap_nv9_0830["effective_status"], "needs_verification")

    def test_round7_regressions(self):
        import json
        import sqlite3
        import tempfile
        from contextlib import closing
        from pathlib import Path

        from market_intelligence.models import Invalid, instant
        from market_intelligence.v3_event_resolution import (
            V3BudgetDenied,
            V3RoleBudgetStore,
            _evaluate_tier_a_candidate,
            default_v3_outbound_policy_dict,
            evaluate_role0_outbound_gate,
            list_human_triage_queue,
            resolve_tier_a_events,
            run_role0_triage,
        )
        from market_intelligence.v3_event_store import V3EventStore
        from market_intelligence.v3_sources import (
            _extract_official_timing_fields,
            import_v1_news_evidence_db,
            normalize_to_v3_event,
        )

        ts = "2026-12-18T09:00:00Z"
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)

            # 1. P0-1: Conditional/hyphenated official cues block occurrence & pub_day exact_day fallback
            cond_titles = (
                "FOMC statement, when released, will address rates",
                "FOMC statement: to-be-approved policy",
                "Federal Reserve non-approved notice draft",
                "央行如果获批将实施降准",
            )
            with V3EventStore(tmp_p / "r7_p01.sqlite3", clock=lambda: instant(ts)) as est_c:
                for i, ctitle in enumerate(cond_titles):
                    _, ed_c, _, dp_c = _extract_official_timing_fields("fed_press", ctitle, "2026-12-18T07:00:00Z")
                    self.assertIsNone(ed_c, ctitle)
                    self.assertEqual(dp_c, "unresolved", ctitle)
                    ev_c = normalize_to_v3_event(
                        source_id="fed_press",
                        source_tier="tier_a_official",
                        source_license="fed_public_official",
                        locator=f"https://www.federalreserve.gov/newsevents/pressreleases/r7-c{i}.htm",
                        title=ctitle,
                        summary=ctitle,
                        published_at="2026-12-18T07:00:00Z",
                        received_at="2026-12-18T08:00:00Z",
                        run_id=f"r7-c{i}",
                        subject="FOMC",
                        action="issue_statement",
                        object_name=f"POL_C{i}",
                        report_period="2026-12",
                        impact_sectors=("SW_BANK",),
                    )
                    self.assertFalse(ev_c["has_occurrence_cue"], ctitle)
                    est_c.ingest_normalized_events([ev_c])
                self.assertEqual(
                    resolve_tier_a_events(est_c, trade_date="2026-12-18", as_of_utc=ts)["auto_confirmed_count"],
                    0,
                )

                # Control + P1-12: Valid release received at 2026-12-17T23:30:00Z (2026-12-18 07:30 CST) auto-confirms cleanly
                ev_sh = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/r7-sh.htm",
                    title="FOMC statement was released and announced",
                    summary="Released today.",
                    published_at="2026-12-17T23:20:00Z",
                    received_at="2026-12-17T23:30:00Z",
                    run_id="r7-sh",
                    subject="FOMC",
                    action="issue_statement",
                    object_name="federal_funds_rate",
                    report_period="2026-12",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=("SW_BANK",),
                    direction="positive",
                    has_occurrence_cue=True,
                )
                est_c.ingest_normalized_events([ev_sh])
                res_sh = resolve_tier_a_events(est_c, trade_date="2026-12-18", as_of_utc=ts)
                self.assertEqual(res_sh["auto_confirmed_count"], 1)

            # 2. P0-2 & P1-5: Non-underscore sibling v3_budget2.sqlite3 shares daily cap & cross-DB run_id uniqueness
            b_dir = tmp_p / "b7"
            b_dir.mkdir()
            with (
                V3RoleBudgetStore(b_dir / "v3_budget2.sqlite3", clock=lambda: instant(ts)) as b2,
                V3RoleBudgetStore(b_dir / "v3_budget_formal.sqlite3", clock=lambda: instant(ts)) as bf,
            ):
                b2.reserve_run_upfront(
                    run_id="shared-rid-1",
                    day=None,
                    model="deepseek-chat",
                    input_digest="d1",
                    roles=("role0_event_triage_llm", "role1_analyst_llm", "role2_risk_reviewer_llm"),
                    record_kind="shadow",
                )
                with self.assertRaisesRegex(V3BudgetDenied, "duplicate_or_existing_run_id"):
                    bf.reserve_run_upfront(run_id="shared-rid-1", day=None, model="deepseek-chat", input_digest="d2")
                b2.reserve_run_upfront(
                    run_id="b2-r2",
                    day=None,
                    model="deepseek-chat",
                    input_digest="d3",
                    roles=("role0_event_triage_llm", "role1_analyst_llm", "role2_risk_reviewer_llm"),
                    record_kind="shadow",
                )
                with self.assertRaisesRegex(V3BudgetDenied, "insufficient_v3_role_budget"):
                    bf.reserve_run_upfront(run_id="bf-over", day=None, model="deepseek-chat", input_digest="d4")
                b2.claim_attempt(run_id="shared-rid-1", role="role0_event_triage_llm", attempt=1)
                with self.assertRaisesRegex(V3BudgetDenied, "unresolved_model_usage"):
                    b2.reserve_run_upfront(
                        run_id="b2-blk",
                        day=None,
                        model="deepseek-chat",
                        input_digest="d5",
                        roles=("role0_event_triage_llm",),
                        record_kind="shadow",
                    )

            # 3. P1-1: expired_unverified & inactive blocked in _evaluate_tier_a_candidate
            err_inact, _ = _evaluate_tier_a_candidate(
                ev_hdr={"source_tier": "tier_a_official", "exact_4tuple": 1, "subject": "A", "action": "B", "object_name": "C", "report_period": "2026-12"},
                latest_row={"is_active": 0, "status": "upcoming", "date_precision": "exact_day", "event_date": "2026-12-18"},
                ev_rows=[],
                trade_date="2026-12-18",
            )
            self.assertEqual(err_inact, "inactive_event_cannot_auto_confirm")
            err_exp, _ = _evaluate_tier_a_candidate(
                ev_hdr={"source_tier": "tier_a_official", "exact_4tuple": 1, "subject": "A", "action": "B", "object_name": "C", "report_period": "2026-12"},
                latest_row={"is_active": 1, "status": "expired_unverified", "date_precision": "exact_day", "event_date": "2026-12-18"},
                ev_rows=[],
                trade_date="2026-12-18",
            )
            self.assertEqual(err_exp, "superseded_by_newer_state_version")

            # 4. P1-2: OOO backdated sector addition during Role 0 LLM call (same revision/status/latest digest) skips queue write
            pol = default_v3_outbound_policy_dict(allow_external_model_input=True)
            with (
                V3EventStore(tmp_p / "r7_ooo_q.sqlite3", clock=lambda: instant(ts)) as est_q,
                V3RoleBudgetStore(tmp_p / "r7_ooo_b.sqlite3", clock=lambda: instant(ts)) as bst_q,
            ):
                ev_q_late = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=q7late",
                    title="行业标准后续进展",
                    summary="跟踪。",
                    published_at="2026-12-18T07:50:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    run_id="r7-ql",
                    subject="STD",
                    action="review",
                    object_name="GRID7",
                    report_period="2026-12",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=("SW_POWER_EQUIP",),
                    impact_level="medium",
                )
                est_q.ingest_normalized_events([ev_q_late])
                q7_eid = est_q.load_events_as_of(ts)[0]["event_id"]

                def ooo_sector_during_llm(_req):
                    ev_q_early = normalize_to_v3_event(
                        source_id="eastmoney_fast_news",
                        source_tier="tier_b_fast_news",
                        source_license="eastmoney_fastnews_public_feed",
                        locator="https://kuaixun.eastmoney.com/r7/q7early",
                        title="补充行业范围",
                        summary="新增计算机板块。",
                        published_at="2026-12-18T06:50:00Z",
                        received_at="2026-12-18T07:00:00Z",
                        run_id="r7-qe",
                        subject="STD",
                        action="review",
                        object_name="GRID7",
                        report_period="2026-12",
                        raw_time_span="2026-12-18",
                        event_date="2026-12-18",
                        date_precision="exact_day",
                        impact_sectors=("SW_COMPUTER",),
                        impact_level="high",
                    )
                    est_q.ingest_normalized_events([ev_q_early])
                    return (
                        200,
                        {},
                        json.dumps(
                            {
                                "choices": [
                                    {
                                        "finish_reason": "stop",
                                        "message": {
                                            "content": json.dumps(
                                                {
                                                    "triage_items": [
                                                        {
                                                            "event_id": q7_eid,
                                                            "proposed_impact_level": "medium",
                                                            "proposed_direction": "positive",
                                                            "proposed_sectors": ["SW_POWER_EQUIP"],
                                                            "rationale": "电力设备行业追踪。",
                                                        }
                                                    ]
                                                },
                                                ensure_ascii=False,
                                            )
                                        },
                                    }
                                ],
                                "usage": {"prompt_tokens": 5, "completion_tokens": 5, "total_tokens": 10},
                            }
                        ).encode("utf-8"),
                    )

                r7_q_res = run_role0_triage(
                    event_store=est_q,
                    budget_store=bst_q,
                    outbound_policy=pol,
                    trade_date="2026-12-18",
                    as_of_utc=ts,
                    run_id="r7-q-run",
                    transport=ooo_sector_during_llm,
                )
                self.assertEqual(r7_q_res["triaged_count"], 0)
                self.assertEqual(list_human_triage_queue(est_q), [])

            # 5. P1-3: Mixed-license impact_level scrubbed & permitted digest keeps queue idempotent across new denied row
            with (
                V3EventStore(tmp_p / "r7_mix.sqlite3", clock=lambda: instant(ts)) as est_m,
                V3RoleBudgetStore(tmp_p / "r7_mix_b.sqlite3", clock=lambda: instant(ts)) as bst_m,
            ):
                ev_perm = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=r7perm",
                    title="电力行业动态",
                    summary="常规通知。",
                    published_at="2026-12-18T06:00:00Z",
                    received_at="2026-12-18T06:10:00Z",
                    run_id="r7-p1",
                    subject="M7",
                    action="track",
                    object_name="GRID",
                    report_period="2026-12",
                    impact_sectors=("SW_POWER_EQUIP",),
                    impact_level="low",
                )
                ev_deny1 = normalize_to_v3_event(
                    source_id="unknown_priv",
                    source_tier="tier_b_fast_news",
                    source_license="unknown_lic_1",
                    locator="https://example.invalid/r7d1",
                    title="高密内幕消息",
                    summary="摘要。",
                    published_at="2026-12-18T07:00:00Z",
                    received_at="2026-12-18T07:10:00Z",
                    run_id="r7-d1",
                    subject="M7",
                    action="track",
                    object_name="GRID",
                    report_period="2026-12",
                    impact_sectors=("SW_COMPUTER",),
                    impact_level="high",
                )
                est_m.ingest_normalized_events([ev_perm, ev_deny1])
                loaded_m = est_m.load_events_as_of(ts)
                mix_eid = loaded_m[0]["event_id"]
                gate_m = evaluate_role0_outbound_gate(loaded_m, pol)
                self.assertEqual(gate_m["allowed_events"][0]["impact_level"], "low")
                self.assertEqual(gate_m["allowed_events"][0]["_queue_evidence_digest"], ev_perm["evidence_digest"])

                run_role0_triage(
                    event_store=est_m,
                    budget_store=bst_m,
                    outbound_policy=pol,
                    trade_date="2026-12-18",
                    as_of_utc=ts,
                    run_id="r7-mix-1",
                    transport=lambda _r: (
                        200,
                        {},
                        json.dumps(
                            {
                                "choices": [
                                    {
                                        "finish_reason": "stop",
                                        "message": {
                                            "content": json.dumps(
                                                {
                                                    "triage_items": [
                                                        {
                                                            "event_id": mix_eid,
                                                            "proposed_impact_level": "low",
                                                            "proposed_direction": "neutral",
                                                            "proposed_sectors": ["SW_POWER_EQUIP"],
                                                            "rationale": "电力行业常规通知。",
                                                        }
                                                    ]
                                                },
                                                ensure_ascii=False,
                                            )
                                        },
                                    }
                                ],
                                "usage": {"prompt_tokens": 5, "completion_tokens": 5, "total_tokens": 10},
                            }
                        ).encode("utf-8"),
                    ),
                )
                ev_deny2 = normalize_to_v3_event(
                    source_id="unknown_priv2",
                    source_tier="tier_b_fast_news",
                    source_license="unknown_lic_2",
                    locator="https://example.invalid/r7d2",
                    title="新增未授权消息",
                    summary="新增摘要。",
                    published_at="2026-12-18T08:00:00Z",
                    received_at="2026-12-18T08:10:00Z",
                    run_id="r7-d2",
                    subject="M7",
                    action="track",
                    object_name="GRID",
                    report_period="2026-12",
                    impact_sectors=("SW_COMPUTER",),
                    impact_level="high",
                )
                est_m.ingest_normalized_events([ev_deny2])
                res_m2 = run_role0_triage(
                    event_store=est_m,
                    budget_store=bst_m,
                    outbound_policy=pol,
                    trade_date="2026-12-18",
                    as_of_utc=ts,
                    run_id="r7-mix-2",
                    transport=lambda _r: (_ for _ in ()).throw(AssertionError("must_stay_idempotent")),
                )
                self.assertEqual(res_m2["status"], "NO_PENDING_EVENTS")

            # 6. P1-4, P1-10, P1-11: future ack timestamp blocked, nvidia published_at > retrieved_at clamped, exact_day clears event_date_end
            with V3EventStore(tmp_p / "r7_misc.sqlite3", clock=lambda: instant(ts)) as est_x:
                ev_rng = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=rng",
                    title="四季度末会议",
                    summary="预计年内实施。",
                    published_at="2026-12-18T06:00:00Z",
                    received_at="2026-12-18T06:10:00Z",
                    run_id="r7-rng",
                    subject="ORG7",
                    action="meet",
                    object_name="CONF7",
                    report_period="2026-Q4",
                    raw_time_span="2026-Q4",
                    event_date="2026-10-01",
                    event_date_end="2026-12-31",
                    date_precision="quarter",
                    impact_sectors=("SW_BANK",),
                )
                ev_exact = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/r7-ex.htm",
                    title="ORG7 announced official meeting resolution",
                    summary="Resolved today.",
                    published_at="2026-12-18T07:00:00Z",
                    received_at="2026-12-18T07:10:00Z",
                    run_id="r7-ex",
                    subject="ORG7",
                    action="meet",
                    object_name="CONF7",
                    report_period="2026-Q4",
                    raw_time_span="2026-12-18",
                    event_date="2026-12-18",
                    date_precision="exact_day",
                    impact_sectors=("SW_BANK",),
                    has_occurrence_cue=True,
                )
                est_x.ingest_normalized_events([ev_rng, ev_exact])
                x_ev = est_x.load_events_as_of(ts)[0]
                self.assertEqual(x_ev["effective_date_precision"], "exact_day")
                self.assertIsNone(x_ev["event_date_end"])

                with self.assertRaisesRegex(Invalid, "ack_timestamp_after_clock"):
                    est_x.record_reminder_acks(
                        items=[{"event_id": x_ev["event_id"], "revision": x_ev["revision"], "trigger_reasons": ["x"]}],
                        broadcast_date="2026-12-25",
                        run_id="r7-ack-fut",
                        acked_at_utc="2026-12-25T08:00:00Z",
                    )

            v1_nv2 = tmp_p / "v1_nv2.sqlite3"
            with closing(sqlite3.connect(v1_nv2)) as c2, c2:
                c2.execute("CREATE TABLE daily_evidence (source TEXT, document TEXT)")
                c2.execute(
                    "INSERT INTO daily_evidence VALUES ('nvidia_ir', ?)",
                    (
                        json.dumps(
                            [
                                {
                                    "title": "NVIDIA Official Release R7",
                                    "item_url": "https://nvidianews.nvidia.com/news/r7",
                                    "published_at": "2026-12-10T05:00:00Z",
                                    "retrieved_at": "2026-12-10T03:00:00Z",
                                    "run_mode": "live_observation",
                                }
                            ]
                        ),
                    ),
                )
            with V3EventStore(tmp_p / "r7_nv2.sqlite3", clock=lambda: instant(ts)) as est_nv2:
                imp_nv2 = import_v1_news_evidence_db(v1_nv2, event_store=est_nv2)
                self.assertEqual(imp_nv2["events_ingested"]["created_events"], 1)
                nv2_loaded = est_nv2.load_events_as_of("2026-12-10T05:00:00Z")[0]
                self.assertEqual(nv2_loaded["evidence"][0]["received_at_utc"], "2026-12-10T05:00:00.000000Z")

    def test_round8_regressions(self):
        cal = build_builtin_v3_calendar()
        ts = "2026-12-18T08:00:00Z"
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)

            # 1. P0-1: Parenthetical negation "FOMC statement was not, in fact, released" blocked from Tier A auto-confirm
            neg_rss = (
                b'<?xml version="1.0" encoding="utf-8"?><rss version="2.0"><channel><title>Fed</title>'
                b"<item>"
                b"<title>FOMC statement was not, in fact, released</title>"
                b"<link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218neg.htm</link>"
                b"<pubDate>Fri, 18 Dec 2026 07:30:00 GMT</pubDate>"
                b"</item>"
                b"</channel></rss>"
            )
            neg_status, neg_events = parse_official_source_body(
                "fed_press",
                neg_rss,
                received_at="2026-12-18T08:00:00Z",
                run_id="r8-neg",
            )
            self.assertEqual(neg_status, "parsed")
            self.assertEqual(len(neg_events), 1)
            self.assertFalse(neg_events[0]["has_occurrence_cue"])
            self.assertEqual(neg_events[0]["date_precision"], "unresolved")
            self.assertIsNone(neg_events[0]["event_date"])

            # Control: positive phrasing with "no change" / "without objection" preserves occurrence cue
            _, _, occ_ctrl1 = infer_direction_and_cues("FOMC statement released with no change", "Policy update.")
            _, _, occ_ctrl2 = infer_direction_and_cues("FOMC approved statement without objection", "Policy update.")
            self.assertTrue(occ_ctrl1)
            self.assertTrue(occ_ctrl2)

            with V3EventStore(tmp_p / "r8_neg.sqlite3", clock=lambda: instant(ts)) as est_neg:
                est_neg.ingest_normalized_events(neg_events, record_kind="formal")
                res_neg = resolve_tier_a_events(est_neg, trade_date="2026-12-18", as_of_utc="2026-12-18T09:00:00Z")
                self.assertEqual(res_neg["auto_confirmed_count"], 0)

            # 2. P0-2: Windows uppercase budget filename V3_BUDGET2.SQLITE3 shares lock, run_id uniqueness & 8/day cap
            case_dir = tmp_p / "case_bd"
            case_dir.mkdir()
            with (
                V3RoleBudgetStore(case_dir / "v3_budget.sqlite3", clock=lambda: instant(ts)) as bd_low,
                V3RoleBudgetStore(case_dir / "V3_BUDGET2.SQLITE3", clock=lambda: instant(ts)) as bd_up,
            ):
                bd_low.reserve_run_upfront(
                    run_id="r8-shared-1",
                    day="2026-12-18",
                    model="deepseek-chat",
                    input_digest="d1",
                    roles=("role0_event_triage_llm", "role1_analyst_llm", "role2_risk_reviewer_llm"),
                    record_kind="formal",
                )
                with self.assertRaisesRegex(V3BudgetDenied, "duplicate_or_existing_run_id"):
                    bd_up.reserve_run_upfront(
                        run_id="r8-shared-1",
                        day="2026-12-18",
                        model="deepseek-chat",
                        input_digest="d1",
                        roles=("role0_event_triage_llm", "role1_analyst_llm", "role2_risk_reviewer_llm"),
                        record_kind="formal",
                    )
                bd_up.reserve_run_upfront(
                    run_id="r8-shared-2",
                    day="2026-12-18",
                    model="deepseek-chat",
                    input_digest="d2",
                    roles=("role0_event_triage_llm", "role1_analyst_llm", "role2_risk_reviewer_llm"),
                    record_kind="formal",
                )
                with self.assertRaisesRegex(V3BudgetDenied, "insufficient_v3_role_budget"):
                    bd_up.reserve_run_upfront(
                        run_id="r8-shared-3",
                        day="2026-12-18",
                        model="deepseek-chat",
                        input_digest="d3",
                        roles=("role0_event_triage_llm", "role1_analyst_llm", "role2_risk_reviewer_llm"),
                        record_kind="formal",
                    )

            # 3. P1-5 & P1-6: Obsolete cutoff skip, backfill-between-reads guard, and permitted-evidence-set digest
            pol = default_v3_outbound_policy_dict(allow_external_model_input=True)
            with (
                V3EventStore(tmp_p / "r8_r0_ev.sqlite3", clock=lambda: instant("2026-12-18T09:00:00Z")) as est_r8,
                V3RoleBudgetStore(tmp_p / "r8_r0_bd.sqlite3", clock=lambda: instant("2026-12-18T09:00:00Z")) as bst_r8,
            ):
                ev_0830 = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=r8p5a",
                    title="电网设备订单快讯",
                    summary="招标规模扩大。",
                    published_at="2026-12-18T08:25:00Z",
                    received_at="2026-12-18T08:30:00Z",
                    run_id="r8-p5a",
                    subject="GRID",
                    action="tender",
                    object_name="EQUIP",
                    report_period="2026-12",
                    impact_sectors=("SW_POWER_EQUIP",),
                    impact_level="high",
                )
                ev_0840 = normalize_to_v3_event(
                    source_id="eastmoney_fast_news",
                    source_tier="tier_b_fast_news",
                    source_license="eastmoney_public_feed",
                    locator="https://np-listapi.eastmoney.com/comm/web/getFastNewsList?id=r8p5b",
                    title="有色金属需求上升",
                    summary="同主题扩展至电力与有色。",
                    published_at="2026-12-18T08:35:00Z",
                    received_at="2026-12-18T08:40:00Z",
                    run_id="r8-p5b",
                    subject="GRID",
                    action="tender",
                    object_name="EQUIP",
                    report_period="2026-12",
                    impact_sectors=("SW_NON_FERROUS",),
                    impact_level="high",
                )
                est_r8.ingest_normalized_events([ev_0830, ev_0840])
                obs_res = run_role0_triage(
                    event_store=est_r8,
                    budget_store=bst_r8,
                    outbound_policy=pol,
                    trade_date="2026-12-18",
                    as_of_utc="2026-12-18T08:30:00Z",
                    run_id="r8-obsolete",
                    transport=lambda _r: (_ for _ in ()).throw(AssertionError("obsolete_snapshot_must_not_dispatch")),
                )
                self.assertEqual(obs_res["status"], "NO_PENDING_EVENTS")

            # P1-5a: Backfill arriving immediately after load_events_as_of returns is caught by snapshot fingerprint
            with (
                V3EventStore(tmp_p / "r8_r0_race_ev.sqlite3", clock=lambda: instant("2026-12-18T09:00:00Z")) as est_race,
                V3RoleBudgetStore(tmp_p / "r8_r0_race_bd.sqlite3", clock=lambda: instant("2026-12-18T09:00:00Z")) as bst_race,
            ):
                ev_race_1 = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=r8race1",
                    title="初始电网招标",
                    summary="初始行业。",
                    published_at="2026-12-18T08:20:00Z",
                    received_at="2026-12-18T08:30:00Z",
                    run_id="r8-rc1",
                    subject="RACE",
                    action="tender",
                    object_name="EQUIP",
                    report_period="2026-12",
                    impact_sectors=("SW_POWER_EQUIP",),
                    impact_level="medium",
                )
                ev_race_2 = normalize_to_v3_event(
                    source_id="eastmoney_fast_news",
                    source_tier="tier_b_fast_news",
                    source_license="eastmoney_public_feed",
                    locator="https://np-listapi.eastmoney.com/comm/web/getFastNewsList?id=r8race2",
                    title="倒序补录新行业",
                    summary="补录煤炭行业。",
                    published_at="2026-12-18T08:05:00Z",
                    received_at="2026-12-18T08:10:00Z",
                    run_id="r8-rc2",
                    subject="RACE",
                    action="tender",
                    object_name="EQUIP",
                    report_period="2026-12",
                    impact_sectors=("SW_COAL",),
                    impact_level="medium",
                )
                est_race.ingest_normalized_events([ev_race_1])
                orig_load = est_race.load_events_as_of

                def _race_load(*args, **kwargs):
                    snap = orig_load(*args, **kwargs)
                    est_race.ingest_normalized_events([ev_race_2])
                    return snap

                with patch.object(est_race, "load_events_as_of", side_effect=_race_load):
                    race_res = run_role0_triage(
                        event_store=est_race,
                        budget_store=bst_race,
                        outbound_policy=pol,
                        trade_date="2026-12-18",
                        as_of_utc="2026-12-18T08:35:00Z",
                        run_id="r8-race-run",
                        transport=lambda _r: (_ for _ in ()).throw(AssertionError("race_snapshot_must_not_dispatch")),
                    )
                self.assertEqual(race_res["status"], "NO_PENDING_EVENTS")
                self.assertEqual(est_race.db.execute("SELECT COUNT(*) FROM v3_role0_triage_queue").fetchone()[0], 0)

            # P1-6: Earlier permitted row changes _queue_evidence_digest and triggers re-triage
            with (
                V3EventStore(tmp_p / "r8_mix_ev.sqlite3", clock=lambda: instant("2026-12-18T09:00:00Z")) as est_m,
                V3RoleBudgetStore(tmp_p / "r8_mix_bd.sqlite3", clock=lambda: instant("2026-12-18T09:00:00Z")) as bst_m,
            ):
                e_perm_late = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=r8m2",
                    title="电网设备招标",
                    summary="特高压订单推进。",
                    published_at="2026-12-18T08:05:00Z",
                    received_at="2026-12-18T08:10:00Z",
                    run_id="r8-m2",
                    subject="ORG_M6",
                    action="act",
                    object_name="OBJ_M6",
                    report_period="2026-12",
                    impact_sectors=("SW_POWER_EQUIP",),
                    impact_level="medium",
                )
                e_den = normalize_to_v3_event(
                    source_id="eastmoney_fast_news",
                    source_tier="tier_b_fast_news",
                    source_license="unknown_unregistered_license",
                    locator="https://np-listapi.eastmoney.com/comm/web/getFastNewsList?id=r8m3",
                    title=" Denied title",
                    summary="Denied summary.",
                    published_at="2026-12-18T08:12:00Z",
                    received_at="2026-12-18T08:15:00Z",
                    run_id="r8-m3",
                    subject="ORG_M6",
                    action="act",
                    object_name="OBJ_M6",
                    report_period="2026-12",
                    impact_sectors=("SW_STEEL",),
                    impact_level="high",
                )
                est_m.ingest_normalized_events([e_perm_late, e_den])
                m_eid = est_m.load_events_as_of("2026-12-18T08:20:00Z")[0]["event_id"]

                def _mock_ok(_req):
                    return (
                        200,
                        {},
                        json.dumps(
                            {
                                "choices": [
                                    {
                                        "finish_reason": "stop",
                                        "message": {
                                            "content": json.dumps(
                                                {
                                                    "triage_items": [
                                                        {
                                                            "event_id": m_eid,
                                                            "proposed_impact_level": "medium",
                                                            "proposed_direction": "positive",
                                                            "proposed_sectors": ["SW_POWER_EQUIP"],
                                                            "rationale": "电网招标推进，关注电力设备订单。",
                                                        }
                                                    ]
                                                },
                                                ensure_ascii=False,
                                            )
                                        },
                                    }
                                ],
                                "usage": {"prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20},
                            }
                        ).encode("utf-8"),
                    )

                r_m1 = run_role0_triage(
                    event_store=est_m,
                    budget_store=bst_m,
                    outbound_policy=pol,
                    trade_date="2026-12-18",
                    as_of_utc="2026-12-18T08:20:00Z",
                    run_id="r8-m-run1",
                    transport=_mock_ok,
                )
                self.assertEqual(r_m1["triaged_count"], 1)

                # Adding an EARLIER permitted row changes permitted sectors & evidence set -> MUST trigger re-triage
                e_perm_early = normalize_to_v3_event(
                    source_id="wallstreetcn_lives",
                    source_tier="tier_b_fast_news",
                    source_license="wallstreetcn_public_feed",
                    locator="https://api-one.wallstcn.com/apiv1/content/lives?id=r8m1",
                    title="电网配网与半导体",
                    summary="新增电子半导体采购。",
                    published_at="2026-12-18T07:55:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    run_id="r8-m1",
                    subject="ORG_M6",
                    action="act",
                    object_name="OBJ_M6",
                    report_period="2026-12",
                    impact_sectors=("SW_ELECTRONICS",),
                    impact_level="medium",
                )
                est_m.ingest_normalized_events([e_perm_early])
                r_m2 = run_role0_triage(
                    event_store=est_m,
                    budget_store=bst_m,
                    outbound_policy=pol,
                    trade_date="2026-12-18",
                    as_of_utc="2026-12-18T08:20:00Z",
                    run_id="r8-m-run2",
                    transport=_mock_ok,
                )
                self.assertEqual(r_m2["triaged_count"], 1)
                self.assertEqual(r_m2["stripped_licenses"], ["unknown_unregistered_license"])

            # 4. P1-12a & P1-12b: multi_news_items max floor + publication-only daily_evidence PIT floor
            v1_pubonly = tmp_p / "v1_pubonly.sqlite3"
            with closing(sqlite3.connect(v1_pubonly)) as c3, c3:
                c3.execute(
                    "CREATE TABLE multi_news_items (id INTEGER PRIMARY KEY, source_id TEXT, item_url TEXT, title TEXT, published_at TEXT, retrieved_at TEXT, run_mode TEXT)"
                )
                c3.execute(
                    "INSERT INTO multi_news_items VALUES (1, 'fed_press', 'https://www.federalreserve.gov/newsevents/pressreleases/mni_r8.htm', 'Fed R8', '2026-12-10T05:00:00Z', '2026-12-10T03:00:00Z', 'live_observation')"
                )
                c3.execute("CREATE TABLE daily_evidence (source TEXT, document TEXT)")
                c3.execute(
                    "INSERT INTO daily_evidence VALUES ('nvidia_ir', ?)",
                    (
                        json.dumps(
                            [
                                {
                                    "title": "NVIDIA PubOnly R8",
                                    "item_url": "https://nvidianews.nvidia.com/news/pubonly-r8",
                                    "published_at": "2026-12-10T05:00:00Z",
                                    "run_mode": "live_observation",
                                }
                            ]
                        ),
                    ),
                )
            with V3EventStore(tmp_p / "r8_v1pit.sqlite3", clock=lambda: instant("2026-12-18T09:00:00Z")) as est_v1:
                with self.assertRaisesRegex(Invalid, "v1_import_received_at_backdate_forbidden:nvidia_ir"):
                    import_v1_news_evidence_db(
                        v1_pubonly,
                        event_store=est_v1,
                        received_at_override="2026-12-10T06:00:00Z",
                    )
                imp_v1 = import_v1_news_evidence_db(v1_pubonly, event_store=est_v1)
                self.assertEqual(imp_v1["events_ingested"]["created_events"], 2)
                vis_dec10 = est_v1.load_events_as_of("2026-12-10T23:59:59Z")
                self.assertEqual(len(vis_dec10), 1)
                self.assertEqual(vis_dec10[0]["evidence"][0]["source_id"], "fed_press")
                self.assertEqual(vis_dec10[0]["evidence"][0]["received_at_utc"], "2026-12-10T05:00:00.000000Z")
                vis_dec18 = est_v1.load_events_as_of("2026-12-18T09:00:00Z")
                self.assertEqual(len(vis_dec18), 2)

            # 5. P1-13 & P2-7: Human confirm & reschedule clear event_date_end; ACK rejects float/bool revision
            with V3EventStore(tmp_p / "r8_hum.sqlite3", clock=lambda: instant("2026-12-18T09:00:00Z")) as est_h:
                ev_q1 = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=r8q1",
                    title="Q4会议排期",
                    summary="拟于四季度召开。",
                    published_at="2026-12-18T06:00:00Z",
                    received_at="2026-12-18T06:10:00Z",
                    run_id="r8-q1",
                    raw_time_span="2026-Q4",
                    event_date="2026-10-01",
                    event_date_end="2026-12-31",
                    date_precision="quarter",
                    impact_sectors=("SW_BANK",),
                )
                ev_q2 = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=r8q2",
                    title="Q4政策排期",
                    summary="拟于四季度出台。",
                    published_at="2026-12-18T06:05:00Z",
                    received_at="2026-12-18T06:15:00Z",
                    run_id="r8-q2",
                    raw_time_span="2026-Q4",
                    event_date="2026-10-01",
                    event_date_end="2026-12-31",
                    date_precision="quarter",
                    impact_sectors=("SW_BANK",),
                )
                est_h.ingest_normalized_events([ev_q1, ev_q2])
                loaded_h = est_h.load_events_as_of("2026-12-18T09:00:00Z")
                apply_human_event_decision(
                    est_h,
                    event_id=loaded_h[0]["event_id"],
                    action="confirm",
                    trade_date="2026-12-18",
                    as_of_utc="2026-12-18T09:00:00Z",
                    direction="positive",
                    actual_event_date="2026-12-18",
                )
                apply_human_event_decision(
                    est_h,
                    event_id=loaded_h[1]["event_id"],
                    action="reschedule",
                    trade_date="2026-12-18",
                    as_of_utc="2026-12-18T09:00:00Z",
                    rescheduled_date="2026-12-22",
                )
                after_h = est_h.load_events_as_of("2026-12-18T09:00:00Z")
                self.assertEqual(after_h[0]["effective_date_precision"], "exact_day")
                self.assertIsNone(after_h[0]["event_date_end"])
                self.assertEqual(after_h[1]["effective_date_precision"], "exact_day")
                self.assertIsNone(after_h[1]["event_date_end"])

                for bad_rev in (1.9, True):
                    with self.assertRaisesRegex(Invalid, "invalid_ack_revision"):
                        est_h.record_reminder_acks(
                            items=[{"event_id": after_h[1]["event_id"], "revision": bad_rev, "trigger_reasons": ["x"]}],
                            broadcast_date="2026-12-18",
                            run_id="r8-badrev",
                            acked_at_utc="2026-12-18T09:00:00Z",
                        )

            # 6. P1 New-1 & P1 New-2: Revision-less V2 import preserves 07:00 Dec 23 PIT date & rejects invalid/future V2 ACKs
            v2_norev_db = tmp_p / "v2_norev.sqlite3"
            with V2EventStore(v2_norev_db) as v2n:
                c_early = NormalizedEventCandidate(
                    evidence_id="e_r8_early",
                    source_id="fed_press",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/r8_e1.htm",
                    title="美联储利率决议",
                    summary="预定2026年12月23日召开。",
                    source_timezone="America/New_York",
                    published_at="2026-12-18T06:50:00Z",
                    received_at="2026-12-18T07:00:00Z",
                    raw_time_span="2026-12-23",
                    event_date="2026-12-23",
                    event_date_end=None,
                    date_precision="exact_day",
                    subject="FOMC_R8",
                    action="meet",
                    object_name="RATE_R8",
                    report_period="2026-12",
                    canonical_key="ck_r8_norev",
                    impact_sectors=("SW_BANK",),
                    impact_level="high",
                    is_official_reschedule=False,
                    needs_verification=False,
                    ambiguity_reason=None,
                    run_id="r-v2-e1",
                )
                c_late = NormalizedEventCandidate(
                    evidence_id="e_r8_late",
                    source_id="hkex_news",
                    source_license="hkex_public_official",
                    locator="https://www.hkexnews.hk/r8_e2",
                    title="美联储利率决议改期",
                    summary="官方改期至2026年12月24日。",
                    source_timezone="Asia/Hong_Kong",
                    published_at="2026-12-18T07:50:00Z",
                    received_at="2026-12-18T08:00:00Z",
                    raw_time_span="2026-12-24",
                    event_date="2026-12-24",
                    event_date_end=None,
                    date_precision="exact_day",
                    subject="FOMC_R8",
                    action="meet",
                    object_name="RATE_R8",
                    report_period="2026-12",
                    canonical_key="ck_r8_norev",
                    impact_sectors=("SW_BANK",),
                    impact_level="high",
                    is_official_reschedule=True,
                    needs_verification=False,
                    ambiguity_reason=None,
                    run_id="r-v2-e2",
                )
                v2n.ingest_candidates([c_early, c_late])
                v2n_eid = v2n.db.execute("SELECT event_id FROM v2_events LIMIT 1").fetchone()[0]
                v2n.db.execute("DELETE FROM v2_event_revisions")
                v2n.db.execute(
                    """
                    INSERT INTO v2_event_reminder_acks (
                        event_id, revision, broadcast_date, reminder_key, run_id, trigger_reasons_json, acked_at
                    ) VALUES (?, 2, '2026-12-25', 'k-fut-bd', 'r-ack-fut', '["initial_broadcast"]', '2026-12-18T07:30:00Z')
                    """,
                    (v2n_eid,),
                )
                v2n.db.commit()

            with V3EventStore(tmp_p / "v3_norev.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as est_nr:
                imp_nr = est_nr.import_from_v2_event_db(v2_norev_db, record_kind="formal")
                self.assertEqual(imp_nr["imported_events"], 1)
                self.assertEqual(imp_nr["acks_imported"], 0)
                self.assertGreaterEqual(imp_nr["acks_skipped_invalid"], 1)
                pit07 = est_nr.load_events_as_of("2026-12-18T07:00:00Z")[0]
                pit08 = est_nr.load_events_as_of("2026-12-18T08:00:00Z")[0]
                self.assertEqual(pit07["effective_event_date"], "2026-12-23")
                self.assertEqual(pit08["effective_event_date"], "2026-12-24")
                rem_nr = est_nr.query_due_reminders("2026-12-18", cal, as_of_utc="2026-12-18T09:00:00Z")
                self.assertEqual(len(rem_nr["due_reminders"]), 1)

    def test_round9_regressions(self):
        ts = "2026-12-18T08:00:00Z"
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)

            # 1. P0-1: Parentheses & abbreviated periods inside negation gap block occurrence & Tier A auto-confirm
            for idx, headline in enumerate(
                (
                    "FOMC statement was not (in fact) released",
                    "FOMC statement was not, per the Fed's 2 p.m. update, released",
                ),
                start=1,
            ):
                rss = (
                    b'<?xml version="1.0" encoding="utf-8"?><rss version="2.0"><channel><title>Fed</title>'
                    b"<item>"
                    b"<title>" + headline.encode("utf-8") + b"</title>"
                    b"<link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218r9_"
                    + str(idx).encode("ascii")
                    + b".htm</link>"
                    b"<pubDate>Fri, 18 Dec 2026 07:30:00 GMT</pubDate>"
                    b"</item>"
                    b"</channel></rss>"
                )
                st_r9, evs_r9 = parse_official_source_body(
                    "fed_press",
                    rss,
                    received_at=ts,
                    run_id=f"r9-neg-{idx}",
                )
                self.assertEqual(st_r9, "parsed")
                self.assertEqual(len(evs_r9), 1)
                self.assertFalse(evs_r9[0]["has_occurrence_cue"], headline)
                self.assertEqual(evs_r9[0]["date_precision"], "unresolved", headline)
                self.assertIsNone(evs_r9[0]["event_date"], headline)
                with V3EventStore(tmp_p / f"r9_neg_{idx}.sqlite3", clock=lambda: instant(ts)) as est_n:
                    est_n.ingest_normalized_events(evs_r9, record_kind="formal")
                    res_n = resolve_tier_a_events(est_n, trade_date="2026-12-18", as_of_utc="2026-12-18T09:00:00Z")
                    self.assertEqual(res_n["auto_confirmed_count"], 0, headline)

            # Controls remain active
            _, _, occ_c1 = infer_direction_and_cues("FOMC statement released with no change", "Policy update.")
            _, _, occ_c2 = infer_direction_and_cues("FOMC approved statement without objection", "Policy update.")
            self.assertTrue(occ_c1)
            self.assertTrue(occ_c2)

            # 2. P1-5: Revisionless V2 import vs full revisions on multi-step official reschedules
            for label, steps in [
                (
                    "3row",
                    [
                        ("e3_1", "2026-12-18T07:00:00Z", "2026-12-23", False),
                        ("e3_2", "2026-12-18T08:00:00Z", "2026-12-24", True),
                        ("e3_3", "2026-12-18T09:00:00Z", "2026-12-24", False),
                    ],
                ),
                (
                    "4row",
                    [
                        ("e4_1", "2026-12-18T07:00:00Z", "2026-12-23", False),
                        ("e4_2", "2026-12-18T08:00:00Z", "2026-12-24", True),
                        ("e4_3", "2026-12-18T09:00:00Z", "2026-12-26", True),
                        ("e4_4", "2026-12-18T10:00:00Z", "2026-12-26", False),
                    ],
                ),
            ]:
                v2_with_rev = tmp_p / f"v2_{label}_rev.sqlite3"
                v2_multi = tmp_p / f"v2_{label}.sqlite3"
                for db_p, drop_revs in ((v2_with_rev, False), (v2_multi, True)):
                    with V2EventStore(db_p) as v2m:
                        for eid_s, rec_s, dt_s, resch_b in steps:
                            v2m.ingest_candidates(
                                [
                                    NormalizedEventCandidate(
                                        evidence_id=f"{eid_s}_{int(drop_revs)}",
                                        source_id="fed_press",
                                        source_license="fed_public_official",
                                        locator=f"https://www.federalreserve.gov/newsevents/{label}_{eid_s}.htm",
                                        title="美联储利率决议安排",
                                        summary="官方时间更新。",
                                        source_timezone="America/New_York",
                                        published_at=rec_s,
                                        received_at=rec_s,
                                        raw_time_span=dt_s,
                                        event_date=dt_s,
                                        event_date_end=None,
                                        date_precision="exact_day",
                                        subject=f"FOMC_{label}",
                                        action="meet",
                                        object_name="RATE",
                                        report_period="2026-12",
                                        canonical_key=f"ck_r9_{label}",
                                        impact_sectors=("SW_BANK",),
                                        impact_level="high",
                                        is_official_reschedule=resch_b,
                                        needs_verification=False,
                                        ambiguity_reason=None,
                                        run_id=f"r-{eid_s}",
                                    )
                                ]
                            )
                        if drop_revs:
                            v2m.db.execute("DELETE FROM v2_event_revisions")
                            if label == "4row":
                                m4_eid = v2m.db.execute("SELECT event_id FROM v2_events LIMIT 1").fetchone()[0]
                                v2m.db.execute(
                                    """
                                    INSERT INTO v2_event_reminder_acks (
                                        event_id, revision, broadcast_date, reminder_key, run_id, trigger_reasons_json, acked_at
                                    ) VALUES (?, 2, '2026-12-18', 'k-4row-ambig', 'r-4row', '["initial_broadcast"]', '2026-12-18T08:00:00Z')
                                    """,
                                    (m4_eid,),
                                )
                            v2m.db.commit()

                with V3EventStore(tmp_p / f"v3_{label}_rev.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as est_r:
                    imp_r = est_r.import_from_v2_event_db(v2_with_rev, record_kind="formal")
                    self.assertEqual(imp_r["ambiguous_revisionless_events"], 0)
                    r07 = est_r.load_events_as_of("2026-12-18T07:00:00Z")[0]
                    r08 = est_r.load_events_as_of("2026-12-18T08:00:00Z")[0]
                    r09 = est_r.load_events_as_of("2026-12-18T09:00:00Z")[0]
                    self.assertEqual((r07["effective_event_date"], r07["effective_status"], r07["revision"], r07["effective_conflict"]), ("2026-12-23", "upcoming", 1, False))
                    self.assertEqual((r08["effective_event_date"], r08["effective_status"], r08["revision"], r08["effective_conflict"]), ("2026-12-24", "rescheduled", 2, False))
                    if label == "3row":
                        self.assertEqual((r09["effective_event_date"], r09["effective_status"], r09["revision"], r09["effective_conflict"]), ("2026-12-24", "rescheduled", 2, False))
                    else:
                        r10 = est_r.load_events_as_of("2026-12-18T10:00:00Z")[0]
                        self.assertEqual((r09["effective_event_date"], r09["effective_status"], r09["revision"], r09["effective_conflict"]), ("2026-12-26", "rescheduled", 3, False))
                        self.assertEqual((r10["effective_event_date"], r10["effective_status"], r10["revision"], r10["effective_conflict"]), ("2026-12-26", "rescheduled", 3, False))

                with V3EventStore(tmp_p / f"v3_{label}.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as est_m:
                    imp_m = est_m.import_from_v2_event_db(v2_multi, record_kind="formal")
                    p07 = est_m.load_events_as_of("2026-12-18T07:00:00Z")[0]
                    p08 = est_m.load_events_as_of("2026-12-18T08:00:00Z")[0]
                    p09 = est_m.load_events_as_of("2026-12-18T09:00:00Z")[0]
                    self.assertEqual((p07["effective_event_date"], p07["effective_status"], p07["revision"]), ("2026-12-23", "upcoming", 1))
                    if label == "3row":
                        self.assertEqual(imp_m["ambiguous_revisionless_events"], 0)
                        self.assertEqual((p08["effective_event_date"], p08["effective_status"], p08["revision"]), ("2026-12-24", "rescheduled", 2))
                        self.assertEqual((p09["effective_event_date"], p09["effective_status"], p09["revision"]), ("2026-12-24", "rescheduled", 2))
                    else:
                        self.assertEqual(imp_m["ambiguous_revisionless_events"], 1)
                        self.assertEqual(imp_m["acks_imported"], 0)
                        self.assertGreaterEqual(imp_m["acks_skipped_invalid"], 1)
                        self.assertEqual((p08["effective_event_date"], p08["effective_date_precision"], p08["effective_status"], p08["effective_conflict"]), (None, "unresolved", "needs_verification", True))
                        self.assertEqual((p09["effective_event_date"], p09["effective_date_precision"], p09["effective_status"], p09["effective_conflict"]), (None, "unresolved", "needs_verification", True))
                        p10 = est_m.load_events_as_of("2026-12-18T10:00:00Z")[0]
                        self.assertEqual((p10["effective_event_date"], p10["effective_status"], p10["revision"]), ("2026-12-26", "rescheduled", 3))

            # 3. P2-2a & P2-2b: Stale update during claim_attempt aborts cleanly before transport; rescheduled skipped from candidates
            pol = default_v3_outbound_policy_dict(allow_external_model_input=True)
            with (
                V3EventStore(tmp_p / "r9_claim_ev.sqlite3", clock=lambda: instant(ts)) as est_c,
                V3RoleBudgetStore(tmp_p / "r9_claim_bd.sqlite3", clock=lambda: instant(ts)) as bst_c,
            ):
                ev_c1 = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=r9c1",
                    title="电网设备工程开标",
                    summary="首批招标开始。",
                    published_at="2026-12-18T07:50:00Z",
                    received_at=ts,
                    run_id="r9-c1",
                    subject="GRID_R9",
                    action="tender",
                    object_name="EQUIP",
                    report_period="2026-12",
                    impact_sectors=("SW_POWER_EQUIP",),
                    impact_level="medium",
                )
                ev_c2 = normalize_to_v3_event(
                    source_id="wallstreetcn_lives",
                    source_tier="tier_b_fast_news",
                    source_license="wallstreetcn_public_feed",
                    locator="https://api-one.wallstcn.com/apiv1/content/lives?id=r9c2",
                    title="电网工程新增煤炭配套",
                    summary="新增关联行业。",
                    published_at="2026-12-18T07:55:00Z",
                    received_at=ts,
                    run_id="r9-c2",
                    subject="GRID_R9",
                    action="tender",
                    object_name="EQUIP",
                    report_period="2026-12",
                    impact_sectors=("SW_COAL",),
                    impact_level="medium",
                )
                est_c.ingest_normalized_events([ev_c1])
                orig_claim = bst_c.claim_attempt
                tr_calls = 0

                def _mutate_during_claim(**kw):
                    res = orig_claim(**kw)
                    est_c.ingest_normalized_events([ev_c2])
                    return res

                def _trap_tr(_req):
                    nonlocal tr_calls
                    tr_calls += 1
                    return 200, {}, b"{}"

                with patch.object(bst_c, "claim_attempt", side_effect=_mutate_during_claim):
                    aborted = run_role0_triage(
                        event_store=est_c,
                        budget_store=bst_c,
                        outbound_policy=pol,
                        trade_date="2026-12-18",
                        as_of_utc=ts,
                        run_id="r9-stale-claim",
                        transport=_trap_tr,
                    )
                self.assertEqual(aborted["status"], "STALE_SNAPSHOT_ABORTED")
                self.assertEqual(aborted["reason"], "stale_event_state_before_dispatch")
                self.assertEqual(tr_calls, 0)
                self.assertEqual(aborted["triage_items"], [])
                self.assertEqual(list_human_triage_queue(est_c, include_resolved=True), [])
                att_row = bst_c.db.execute("SELECT status FROM v3_budget_attempts WHERE run_id='r9-stale-claim'").fetchone()
                self.assertEqual(att_row["status"], "failed_unbilled")

                # Rescheduled Tier B event is never repeatedly dispatched by Role 0
                c_eid = est_c.load_events_as_of(ts)[0]["event_id"]
                apply_human_event_decision(
                    est_c,
                    event_id=c_eid,
                    action="reschedule",
                    trade_date="2026-12-18",
                    as_of_utc=ts,
                    rescheduled_date="2026-12-24",
                )
                r_resched = run_role0_triage(
                    event_store=est_c,
                    budget_store=bst_c,
                    outbound_policy=pol,
                    trade_date="2026-12-18",
                    as_of_utc=ts,
                    run_id="r9-resched-skip",
                    transport=lambda _r: (_ for _ in ()).throw(AssertionError("rescheduled_must_not_dispatch")),
                )
                self.assertEqual(r_resched["status"], "NO_PENDING_EVENTS")

    def test_round10_regressions(self):
        ts = "2026-12-18T08:00:00Z"
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)

            # 1. Official RSS P0 negation with abbreviations & parenthesized punctuation blocks occurrence cue & auto-confirm
            for idx, headline in enumerate(
                (
                    "FOMC statement was not, per Dr. Powell, released",
                    "FOMC statement was not, per Gov. Powell, released",
                    "FOMC statement was not, per Chmn. Powell, released",
                    "FOMC statement was not, per Ph.D. Powell, released",
                    "FOMC statement was not (e.g. Prof. Smith) released",
                    "FOMC statement was not (contrary to reports!) released",
                    "FOMC statement was not (why? the committee lacked a quorum) released",
                ),
                start=1,
            ):
                rss = (
                    b'<?xml version="1.0" encoding="utf-8"?><rss version="2.0"><channel><title>Fed</title>'
                    b"<item>"
                    b"<title>" + headline.encode("utf-8") + b"</title>"
                    b"<link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218r10_neg_"
                    + str(idx).encode("ascii")
                    + b".htm</link>"
                    b"<pubDate>Fri, 18 Dec 2026 07:30:00 GMT</pubDate>"
                    b"</item>"
                    b"</channel></rss>"
                )
                st_neg, evs_neg = parse_official_source_body(
                    "fed_press",
                    rss,
                    received_at=ts,
                    run_id=f"r10-neg-{idx}",
                )
                self.assertEqual(st_neg, "parsed")
                self.assertEqual(len(evs_neg), 1)
                self.assertFalse(evs_neg[0]["has_occurrence_cue"], headline)
                self.assertEqual(evs_neg[0]["date_precision"], "unresolved", headline)
                self.assertIsNone(evs_neg[0]["event_date"], headline)
                with V3EventStore(tmp_p / f"r10_neg_{idx}.sqlite3", clock=lambda: instant(ts)) as est_neg:
                    est_neg.ingest_normalized_events(evs_neg, record_kind="formal")
                    res_neg = resolve_tier_a_events(est_neg, trade_date="2026-12-18", as_of_utc="2026-12-18T09:00:00Z")
                    self.assertEqual(res_neg["auto_confirmed_count"], 0, headline)

            # 2. Official RSS P1 positive controls (through RSS parser where summary=title & true sentence boundaries)
            for idx, headline in enumerate(
                (
                    "FOMC statement released with no change",
                    "FOMC approved statement without objection",
                    "No rate change expected. FOMC statement released.",
                    "No Rate Cut Today. FOMC Statement Released.",
                    "No change at the Fed. FOMC statement released.",
                    "No drop in GDP. FOMC statement released.",
                    "No rate cut at 2 p.m. EST. FOMC statement released.",
                ),
                start=1,
            ):
                rss_pos = (
                    b'<?xml version="1.0" encoding="utf-8"?><rss version="2.0"><channel><title>Fed</title>'
                    b"<item>"
                    b"<title>" + headline.encode("utf-8") + b"</title>"
                    b"<link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218r10_pos_"
                    + str(idx).encode("ascii")
                    + b".htm</link>"
                    b"<pubDate>Fri, 18 Dec 2026 07:30:00 GMT</pubDate>"
                    b"</item>"
                    b"</channel></rss>"
                )
                st_pos, evs_pos = parse_official_source_body(
                    "fed_press",
                    rss_pos,
                    received_at=ts,
                    run_id=f"r10-pos-{idx}",
                )
                self.assertEqual(st_pos, "parsed")
                self.assertEqual(len(evs_pos), 1)
                self.assertTrue(evs_pos[0]["has_occurrence_cue"], headline)
                self.assertEqual(evs_pos[0]["date_precision"], "exact_day", headline)
                self.assertEqual(evs_pos[0]["event_date"], "2026-12-18", headline)

            # 2b. Scaling sanity on long parenthesized / punctuation strings (linear, bounded runtime)
            import time as _time
            from market_intelligence import v3_sources as _v3s
            _, _, occ_in_bound = infer_direction_and_cues(
                ("No rate cut! " * 6) + "FOMC statement released.",
                "Policy update.",
            )
            self.assertTrue(occ_in_bound)
            t0_scale = _time.perf_counter()
            for mult in (1, 8):
                long_blob = "FOMC statement was not (" + ("contrary to reports! " * (120 * mult)) + ") released"
                parts_sc = _v3s._split_sentences(long_blob)
                self.assertEqual(len(parts_sc), 1)
                self.assertTrue(_v3s._matches_per_sentence(_v3s._NEGATED_OCC_RE, long_blob))
                long_pos = ("No rate cut! " * (120 * mult)) + "FOMC statement released."
                parts_pos = _v3s._split_sentences(long_pos)
                self.assertEqual(len(parts_pos), 120 * mult + 1)
                self.assertFalse(_v3s._matches_per_sentence(_v3s._NEGATED_OCC_RE, long_pos))
                _, _, _ = infer_direction_and_cues(long_blob, long_blob)
            self.assertLess(_time.perf_counter() - t0_scale, 2.0)

            # 3. Mixed conflict+reschedule, standalone conflict, and month-to-exact V2 imports
            def _make_v2_cand(eid_s: str, rec_s: str, dt_s: str | None, prec_s: str, resch_b: bool, key_s: str) -> NormalizedEventCandidate:
                return NormalizedEventCandidate(
                    evidence_id=eid_s,
                    source_id="fed_press",
                    source_license="fed_public_official",
                    locator=f"https://www.federalreserve.gov/newsevents/{key_s}_{eid_s}.htm",
                    title="美联储政策日程",
                    summary="官方说明。",
                    source_timezone="America/New_York",
                    published_at=rec_s,
                    received_at=rec_s,
                    raw_time_span=dt_s or "2026-12",
                    event_date=dt_s,
                    event_date_end=None,
                    date_precision=prec_s,
                    subject=f"FOMC_{key_s}",
                    action="meet",
                    object_name="RATE",
                    report_period="2026-12",
                    canonical_key=key_s,
                    impact_sectors=("SW_BANK",),
                    impact_level="high",
                    is_official_reschedule=resch_b,
                    needs_verification=(prec_s != "exact_day"),
                    ambiguity_reason=None,
                    run_id=f"r-{eid_s}",
                )

            # 3a. Direction A (reschedule -> conflict) and Direction A + trailing no-op row without revisions: uniquely determined!
            v2_dir_a = tmp_p / "v2_dir_a.sqlite3"
            with V2EventStore(v2_dir_a) as v2a:
                for eid_s, rec_s, dt_s, resch_b in (
                    ("da_1", "2026-12-18T07:00:00Z", "2026-12-23", False),
                    ("da_2", "2026-12-18T08:00:00Z", "2026-12-24", True),
                    ("da_3", "2026-12-18T09:00:00Z", "2026-12-25", False),
                ):
                    v2a.ingest_candidates([_make_v2_cand(eid_s, rec_s, dt_s, "exact_day", resch_b, "ck_dir_a")])
                v2a.db.execute("DELETE FROM v2_event_revisions")
                v2a.db.commit()
            with V3EventStore(tmp_p / "v3_dir_a.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as esta:
                impa = esta.import_from_v2_event_db(v2_dir_a, record_kind="formal")
                self.assertEqual(impa["ambiguous_revisionless_events"], 0)
                a07 = esta.load_events_as_of("2026-12-18T07:00:00Z")[0]
                a08 = esta.load_events_as_of("2026-12-18T08:00:00Z")[0]
                a09 = esta.load_events_as_of("2026-12-18T09:00:00Z")[0]
                self.assertEqual((a07["effective_event_date"], a07["effective_status"], a07["revision"], a07["effective_conflict"]), ("2026-12-23", "upcoming", 1, False))
                self.assertEqual((a08["effective_event_date"], a08["effective_status"], a08["revision"], a08["effective_conflict"]), ("2026-12-24", "rescheduled", 2, False))
                self.assertEqual((a09["effective_event_date"], a09["effective_status"], a09["revision"], a09["effective_conflict"], a09["needs_verification"]), ("2026-12-24", "rescheduled", 3, True, True))

            v2_dir_a_noop = tmp_p / "v2_dir_a_noop.sqlite3"
            with V2EventStore(v2_dir_a_noop) as v2an:
                for eid_s, rec_s, dt_s, resch_b in (
                    ("dan_1", "2026-12-18T07:00:00Z", "2026-12-23", False),
                    ("dan_2", "2026-12-18T08:00:00Z", "2026-12-24", True),
                    ("dan_3", "2026-12-18T09:00:00Z", "2026-12-25", False),
                    ("dan_4", "2026-12-18T10:00:00Z", "2026-12-26", False),
                ):
                    v2an.ingest_candidates([_make_v2_cand(eid_s, rec_s, dt_s, "exact_day", resch_b, "ck_dir_a_noop")])
                v2an.db.execute("DELETE FROM v2_event_revisions")
                v2an.db.commit()
            with V3EventStore(tmp_p / "v3_dir_a_noop.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as estan:
                impan = estan.import_from_v2_event_db(v2_dir_a_noop, record_kind="formal")
                self.assertEqual(impan["ambiguous_revisionless_events"], 0)
                an07 = estan.load_events_as_of("2026-12-18T07:00:00Z")[0]
                an08 = estan.load_events_as_of("2026-12-18T08:00:00Z")[0]
                an09 = estan.load_events_as_of("2026-12-18T09:00:00Z")[0]
                an10 = estan.load_events_as_of("2026-12-18T10:00:00Z")[0]
                self.assertEqual((an07["effective_event_date"], an07["effective_status"], an07["revision"], an07["effective_conflict"], an07["needs_verification"]), ("2026-12-23", "upcoming", 1, False, False))
                self.assertEqual((an08["effective_event_date"], an08["effective_status"], an08["revision"], an08["effective_conflict"], an08["needs_verification"]), ("2026-12-24", "rescheduled", 2, False, False))
                self.assertEqual((an09["effective_event_date"], an09["effective_status"], an09["revision"], an09["effective_conflict"], an09["needs_verification"]), ("2026-12-24", "rescheduled", 3, True, True))
                self.assertEqual((an10["effective_event_date"], an10["effective_status"], an10["revision"], an10["effective_conflict"], an10["needs_verification"]), ("2026-12-24", "rescheduled", 3, True, True))

            # 3b. Direction B (conflict -> reschedule): exact with revisions; fail-closed & skip ACK without revisions
            v2_dir_b_rev = tmp_p / "v2_dir_b_rev.sqlite3"
            v2_dir_b_norev = tmp_p / "v2_dir_b_norev.sqlite3"
            for db_p, drop_revs in ((v2_dir_b_rev, False), (v2_dir_b_norev, True)):
                with V2EventStore(db_p) as v2b:
                    for eid_s, rec_s, dt_s, resch_b in (
                        ("db_1", "2026-12-18T07:00:00Z", "2026-12-23", False),
                        ("db_2", "2026-12-18T08:00:00Z", "2026-12-24", False),
                        ("db_3", "2026-12-18T09:00:00Z", "2026-12-25", True),
                    ):
                        v2b.ingest_candidates([_make_v2_cand(f"{eid_s}_{int(drop_revs)}", rec_s, dt_s, "exact_day", resch_b, "ck_dir_b")])
                    if drop_revs:
                        b_eid = v2b.db.execute("SELECT event_id FROM v2_events LIMIT 1").fetchone()[0]
                        v2b.db.execute("DELETE FROM v2_event_revisions")
                        v2b.db.execute(
                            """
                            INSERT INTO v2_event_reminder_acks (
                                event_id, revision, broadcast_date, reminder_key, run_id, trigger_reasons_json, acked_at
                            ) VALUES (?, 2, '2026-12-18', 'k-ambig', 'r-ambig', '["initial_broadcast"]', '2026-12-18T08:00:00Z')
                            """,
                            (b_eid,),
                        )
                        v2b.db.commit()
            with V3EventStore(tmp_p / "v3_dir_b_rev.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as estb_r:
                impb_r = estb_r.import_from_v2_event_db(v2_dir_b_rev, record_kind="formal")
                self.assertEqual(impb_r["ambiguous_revisionless_events"], 0)
                br07 = estb_r.load_events_as_of("2026-12-18T07:00:00Z")[0]
                br08 = estb_r.load_events_as_of("2026-12-18T08:00:00Z")[0]
                br09 = estb_r.load_events_as_of("2026-12-18T09:00:00Z")[0]
                self.assertEqual((br07["effective_event_date"], br07["effective_status"], br07["revision"], br07["effective_conflict"], br07["needs_verification"]), ("2026-12-23", "upcoming", 1, False, False))
                self.assertEqual((br08["effective_event_date"], br08["effective_status"], br08["revision"], br08["effective_conflict"], br08["needs_verification"]), ("2026-12-23", "upcoming", 2, True, True))
                self.assertEqual((br09["effective_event_date"], br09["effective_status"], br09["revision"], br09["effective_conflict"], br09["needs_verification"]), ("2026-12-25", "rescheduled", 3, False, False))
            with V3EventStore(tmp_p / "v3_dir_b_norev.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as estb_n:
                impb_n = estb_n.import_from_v2_event_db(v2_dir_b_norev, record_kind="formal")
                self.assertEqual(impb_n["ambiguous_revisionless_events"], 1)
                self.assertEqual(impb_n["acks_imported"], 0)
                self.assertGreaterEqual(impb_n["acks_skipped_invalid"], 1)
                bn07 = estb_n.load_events_as_of("2026-12-18T07:00:00Z")[0]
                bn08 = estb_n.load_events_as_of("2026-12-18T08:00:00Z")[0]
                bn09 = estb_n.load_events_as_of("2026-12-18T09:00:00Z")[0]
                self.assertEqual((bn07["effective_event_date"], bn07["effective_status"], bn07["revision"], bn07["effective_conflict"]), ("2026-12-23", "upcoming", 1, False))
                self.assertEqual((bn08["effective_event_date"], bn08["effective_date_precision"], bn08["effective_status"], bn08["effective_conflict"], bn08["needs_verification"]), (None, "unresolved", "needs_verification", True, True))
                self.assertNotEqual(bn08["effective_status"], "rescheduled")
                self.assertEqual((bn09["effective_event_date"], bn09["effective_status"], bn09["revision"], bn09["effective_conflict"]), ("2026-12-25", "rescheduled", 3, False))

            # 3c. Standalone conflict & month-to-exact controls without revisions remain uniquely determined
            v2_conf = tmp_p / "v2_conf.sqlite3"
            with V2EventStore(v2_conf) as v2c:
                for eid_s, rec_s, dt_s in (
                    ("dc_1", "2026-12-18T07:00:00Z", "2026-12-23"),
                    ("dc_2", "2026-12-18T08:00:00Z", "2026-12-24"),
                    ("dc_3", "2026-12-18T09:00:00Z", "2026-12-25"),
                ):
                    v2c.ingest_candidates([_make_v2_cand(eid_s, rec_s, dt_s, "exact_day", False, "ck_conf")])
                v2c.db.execute("DELETE FROM v2_event_revisions")
                v2c.db.commit()
            with V3EventStore(tmp_p / "v3_conf.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as est_cf:
                imp_cf = est_cf.import_from_v2_event_db(v2_conf, record_kind="formal")
                self.assertEqual(imp_cf["ambiguous_revisionless_events"], 0)
                c07 = est_cf.load_events_as_of("2026-12-18T07:00:00Z")[0]
                c08 = est_cf.load_events_as_of("2026-12-18T08:00:00Z")[0]
                c09 = est_cf.load_events_as_of("2026-12-18T09:00:00Z")[0]
                self.assertEqual((c07["effective_event_date"], c07["effective_status"], c07["effective_conflict"], c07["needs_verification"], c07["revision"]), ("2026-12-23", "upcoming", False, False, 1))
                self.assertEqual((c08["effective_event_date"], c08["effective_status"], c08["effective_conflict"], c08["needs_verification"], c08["revision"]), ("2026-12-23", "upcoming", True, True, 2))
                self.assertEqual((c09["effective_event_date"], c09["effective_status"], c09["effective_conflict"], c09["needs_verification"], c09["revision"]), ("2026-12-23", "upcoming", True, True, 2))

            v2_m2e = tmp_p / "v2_m2e.sqlite3"
            with V2EventStore(v2_m2e) as v2m2e:
                v2m2e.ingest_candidates([_make_v2_cand("m_1", "2026-12-18T07:00:00Z", None, "month", False, "ck_m2e")])
                v2m2e.ingest_candidates([_make_v2_cand("m_2", "2026-12-18T08:00:00Z", "2026-12-24", "exact_day", False, "ck_m2e")])
                v2m2e.db.execute("DELETE FROM v2_event_revisions")
                v2m2e.db.commit()
            with V3EventStore(tmp_p / "v3_m2e.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as est_m2e:
                imp_m2e = est_m2e.import_from_v2_event_db(v2_m2e, record_kind="formal")
                self.assertEqual(imp_m2e["ambiguous_revisionless_events"], 0)
                m07 = est_m2e.load_events_as_of("2026-12-18T07:00:00Z")[0]
                m08 = est_m2e.load_events_as_of("2026-12-18T08:00:00Z")[0]
                self.assertEqual((m07["effective_event_date"], m07["effective_date_precision"], m07["effective_status"], m07["needs_verification"], m07["revision"]), (None, "month", "upcoming", True, 1))
                self.assertEqual((m08["effective_event_date"], m08["effective_date_precision"], m08["effective_status"], m08["needs_verification"], m08["revision"], m08["effective_conflict"]), ("2026-12-24", "exact_day", "upcoming", False, 2, False))

    def test_round12_regressions(self):
        import statistics as _stats
        import time as _time
        from market_intelligence import v3_sources as _v3s

        ts = "2026-12-18T08:00:00Z"
        cal = build_builtin_v3_calendar()
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)

            # 1. Official RSS P0 negations: Dep. Gov., unseen comma appositive, long parenthetical & comma aside, U.S. non-terminal
            neg_headlines = (
                "FOMC statement was not, per Dep. Gov. Powell, released",
                "FOMC statement was not, per Actg. Unseen. Powell, released",
                "FOMC statement was not (according to the written account of the meeting by the committee secretary and the chair) released",
                "FOMC statement was not, according to the written account of the meeting by the committee secretary and the chair, released",
                "No U.S. FOMC statement was released.",
                "The U.S. FOMC statement was not released.",
            )
            for idx, headline in enumerate(neg_headlines, start=1):
                rss = (
                    b'<?xml version="1.0" encoding="utf-8"?><rss version="2.0"><channel><title>Fed</title>'
                    b"<item>"
                    b"<title>" + headline.encode("utf-8") + b"</title>"
                    b"<link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218r12_neg_"
                    + str(idx).encode("ascii")
                    + b".htm</link>"
                    b"<pubDate>Fri, 18 Dec 2026 07:30:00 GMT</pubDate>"
                    b"</item>"
                    b"</channel></rss>"
                )
                st_n, evs_n = parse_official_source_body("fed_press", rss, received_at=ts, run_id=f"r12-neg-{idx}")
                self.assertEqual(st_n, "parsed")
                self.assertEqual(len(evs_n), 1)
                self.assertFalse(evs_n[0]["has_occurrence_cue"], headline)
                self.assertEqual(evs_n[0]["date_precision"], "unresolved", headline)
                self.assertIsNone(evs_n[0]["event_date"], headline)
                with V3EventStore(tmp_p / f"r12_neg_{idx}.sqlite3", clock=lambda: instant(ts)) as est_n:
                    est_n.ingest_normalized_events(evs_n, record_kind="formal")
                    res_n = resolve_tier_a_events(est_n, trade_date="2026-12-18", as_of_utc="2026-12-18T09:00:00Z")
                    self.assertEqual(res_n["auto_confirmed_count"], 0, headline)

            # 2. Official RSS P1 true-sentence-boundary positives (sentence-final p.m., in the U.S., quoted start)
            pos_headlines = (
                "No rate cut at 2 p.m. FOMC statement released.",
                "No change in the U.S. FOMC statement released.",
                'No rate cut expected. "FOMC statement released."',
                "No rate cut today, officials said. FOMC statement released, effective immediately.",
            )
            for idx, headline in enumerate(pos_headlines, start=1):
                rss_p = (
                    b'<?xml version="1.0" encoding="utf-8"?><rss version="2.0"><channel><title>Fed</title>'
                    b"<item>"
                    b"<title>" + headline.encode("utf-8") + b"</title>"
                    b"<link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218r12_pos_"
                    + str(idx).encode("ascii")
                    + b".htm</link>"
                    b"<pubDate>Fri, 18 Dec 2026 07:30:00 GMT</pubDate>"
                    b"</item>"
                    b"</channel></rss>"
                )
                st_p, evs_p = parse_official_source_body("fed_press", rss_p, received_at=ts, run_id=f"r12-pos-{idx}")
                self.assertEqual(st_p, "parsed")
                self.assertEqual(len(evs_p), 1)
                self.assertTrue(evs_p[0]["has_occurrence_cue"], headline)
                self.assertEqual(evs_p[0]["date_precision"], "exact_day", headline)
                self.assertEqual(evs_p[0]["event_date"], "2026-12-18", headline)

            # 3. Linear 1x vs 8x median scaling across splitter & negated cue matching
            for fn_name, gen_fn in (
                (
                    "paren_punct",
                    lambda m: "FOMC statement was not (" + ("contrary to reports! " * (120 * m)) + ") released",
                ),
                (
                    "true_bounds",
                    lambda m: ("No rate cut! " * (120 * m)) + "FOMC statement released.",
                ),
            ):
                s1, s8 = gen_fn(1), gen_fn(8)
                t1_samples = []
                t8_samples = []
                for _ in range(5):
                    t0 = _time.perf_counter()
                    _v3s._split_sentences(s1)
                    _v3s._matches_per_sentence(_v3s._NEGATED_OCC_RE, s1)
                    t1_samples.append(_time.perf_counter() - t0)
                    t0 = _time.perf_counter()
                    _v3s._split_sentences(s8)
                    _v3s._matches_per_sentence(_v3s._NEGATED_OCC_RE, s8)
                    t8_samples.append(_time.perf_counter() - t0)
                med1 = _stats.median(t1_samples)
                med8 = _stats.median(t8_samples)
                self.assertLessEqual(med8, max(med1 * 20.0, 0.25), fn_name)
                self.assertLess(med8, 1.0, fn_name)

            # Helper for V2 PIT fixtures
            def _v2_cand(eid_s: str, rec_s: str, dt_s: str | None, prec_s: str, resch_b: bool, key_s: str) -> NormalizedEventCandidate:
                return NormalizedEventCandidate(
                    evidence_id=eid_s,
                    source_id="fed_press",
                    source_license="fed_public_official",
                    locator=f"https://www.federalreserve.gov/newsevents/{key_s}_{eid_s}.htm",
                    title="美联储政策日程",
                    summary="官方说明。",
                    source_timezone="America/New_York",
                    published_at=rec_s,
                    received_at=rec_s,
                    raw_time_span=dt_s or "2026-12",
                    event_date=dt_s,
                    event_date_end="2026-12-26" if prec_s == "date_range" else None,
                    date_precision=prec_s,
                    subject=f"FOMC_{key_s}",
                    action="meet",
                    object_name="RATE",
                    report_period="2026-12",
                    canonical_key=key_s,
                    impact_sectors=("SW_BANK",),
                    impact_level="high",
                    is_official_reschedule=resch_b,
                    needs_verification=(prec_s != "exact_day"),
                    ambiguity_reason=None,
                    run_id=f"r-{eid_s}",
                )

            # 4. P1 #2: Revisionless lifecycle history (awaiting_verification) fails closed & skips ACK
            v2_lc = tmp_p / "v2_lc_norev.sqlite3"
            with V2EventStore(v2_lc) as v2l:
                v2l.ingest_candidates([_v2_cand("lc_1", "2026-12-18T06:00:00Z", "2026-12-24", "exact_day", False, "ck_lc")])
                v2l.ingest_candidates([_v2_cand("lc_2", "2026-12-18T07:00:00Z", "2026-12-25", "exact_day", True, "ck_lc")])
                v2l.advance_lifecycle("2026-12-25", cal)
                lc_eid = v2l.db.execute("SELECT event_id FROM v2_events LIMIT 1").fetchone()[0]
                v2l.db.execute(
                    """
                    INSERT INTO v2_event_reminder_acks (
                        event_id, revision, broadcast_date, reminder_key, run_id, trigger_reasons_json, acked_at
                    ) VALUES (?, 2, '2026-12-18', 'k-lc-ambig', 'r-lc', '["initial_broadcast"]', '2026-12-18T07:30:00Z')
                    """,
                    (lc_eid,),
                )
                v2l.db.execute("DELETE FROM v2_event_revisions")
                v2l.db.commit()
            with V3EventStore(tmp_p / "v3_lc_norev.sqlite3", clock=lambda: instant("2026-12-30T12:00:00Z")) as est_lc:
                implc = est_lc.import_from_v2_event_db(v2_lc, record_kind="formal")
                self.assertEqual(implc["ambiguous_revisionless_events"], 1)
                self.assertEqual(implc["acks_imported"], 0)
                self.assertGreaterEqual(implc["acks_skipped_invalid"], 1)
                lc07 = est_lc.load_events_as_of("2026-12-18T07:00:00Z")[0]
                self.assertEqual((lc07["effective_event_date"], lc07["effective_date_precision"], lc07["effective_status"], lc07["effective_conflict"]), (None, "unresolved", "needs_verification", True))

            # 5. P1 #3: Out-of-order V2 evidence (link_id=1 at 08:00, link_id=2 at 07:00 is_official_reschedule=True)
            v2_ooo_rev = tmp_p / "v2_ooo_rev.sqlite3"
            v2_ooo_norev = tmp_p / "v2_ooo_norev.sqlite3"
            for db_p, drop_r in ((v2_ooo_rev, False), (v2_ooo_norev, True)):
                with V2EventStore(db_p) as v2o:
                    v2o.ingest_candidates([_v2_cand(f"ooo_1_{int(drop_r)}", "2026-12-18T08:00:00Z", "2026-12-23", "exact_day", False, "ck_ooo")])
                    v2o.ingest_candidates([_v2_cand(f"ooo_2_{int(drop_r)}", "2026-12-18T07:00:00Z", "2026-12-24", "exact_day", True, "ck_ooo")])
                    if drop_r:
                        v2o.db.execute("DELETE FROM v2_event_revisions")
                        v2o.db.commit()
            with V3EventStore(tmp_p / "v3_ooo_rev.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as est_or:
                impor = est_or.import_from_v2_event_db(v2_ooo_rev, record_kind="formal")
                self.assertEqual(impor["ambiguous_revisionless_events"], 0)
                or07 = est_or.load_events_as_of("2026-12-18T07:00:00Z")[0]
                or08 = est_or.load_events_as_of("2026-12-18T08:00:00Z")[0]
                self.assertEqual((or07["effective_event_date"], or07["effective_status"], or07["revision"], or07["effective_conflict"], or07["needs_verification"]), ("2026-12-24", "rescheduled", 2, False, False))
                self.assertEqual((or08["effective_event_date"], or08["effective_status"], or08["revision"], or08["effective_conflict"], or08["needs_verification"]), ("2026-12-24", "rescheduled", 2, False, False))
            with V3EventStore(tmp_p / "v3_ooo_norev.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as est_on:
                impon = est_on.import_from_v2_event_db(v2_ooo_norev, record_kind="formal")
                self.assertEqual(impon["ambiguous_revisionless_events"], 1)
                on07 = est_on.load_events_as_of("2026-12-18T07:00:00Z")[0]
                on08 = est_on.load_events_as_of("2026-12-18T08:00:00Z")[0]
                self.assertEqual((on07["effective_event_date"], on07["effective_date_precision"], on07["effective_status"], on07["effective_conflict"], on07["needs_verification"]), (None, "unresolved", "needs_verification", True, True))
                self.assertEqual((on08["effective_event_date"], on08["effective_status"], on08["revision"], on08["effective_conflict"]), ("2026-12-24", "rescheduled", 2, False))

            # 6. P1 #4: Intact revisions reschedule -> awaiting_verification keeps cleared conflict=False
            v2_lc_int = tmp_p / "v2_lc_intact.sqlite3"
            with V2EventStore(v2_lc_int) as v2li:
                v2li.ingest_candidates([_v2_cand("li_1", "2026-12-18T05:00:00Z", "2026-12-23", "exact_day", False, "ck_li")])
                v2li.ingest_candidates([_v2_cand("li_2", "2026-12-18T05:30:00Z", "2026-12-24", "exact_day", False, "ck_li")])
                v2li.ingest_candidates([_v2_cand("li_3", "2026-12-18T06:00:00Z", "2026-12-18", "exact_day", True, "ck_li")])
                v2li.advance_lifecycle("2026-12-18", cal)
            with V3EventStore(tmp_p / "v3_lc_intact.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as est_li:
                est_li.import_from_v2_event_db(v2_lc_int, record_kind="formal")
                li06 = est_li.load_events_as_of("2026-12-18T06:00:00Z")[0]
                li07 = est_li.load_events_as_of("2026-12-18T07:00:00Z")[0]
                self.assertEqual((li06["effective_status"], li06["effective_conflict"], li06["needs_verification"]), ("rescheduled", False, False))
                self.assertEqual((li07["effective_status"], li07["effective_conflict"], li07["needs_verification"]), ("needs_verification", False, True))

            # 7. P1 #5: Intact revisions month -> exact_day preserves needs_verification=True before upgrade
            v2_m_int = tmp_p / "v2_m_intact.sqlite3"
            with V2EventStore(v2_m_int) as v2mi:
                v2mi.ingest_candidates([_v2_cand("mi_1", "2026-12-18T07:00:00Z", None, "month", False, "ck_mi")])
                v2mi.ingest_candidates([_v2_cand("mi_2", "2026-12-18T08:00:00Z", "2026-12-24", "exact_day", False, "ck_mi")])
            with V3EventStore(tmp_p / "v3_m_intact.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as est_mi:
                est_mi.import_from_v2_event_db(v2_m_int, record_kind="formal")
                mi07 = est_mi.load_events_as_of("2026-12-18T07:00:00Z")[0]
                mi08 = est_mi.load_events_as_of("2026-12-18T08:00:00Z")[0]
                self.assertEqual((mi07["effective_date_precision"], mi07["effective_status"], mi07["needs_verification"]), ("month", "upcoming", True))
                self.assertEqual((mi08["effective_date_precision"], mi08["effective_status"], mi08["needs_verification"]), ("exact_day", "upcoming", False))

            # 8. P2 #1: Revisionless date_range -> exact_day preserves event_date_end before upgrade and clears on upgrade
            v2_dr = tmp_p / "v2_dr_norev.sqlite3"
            with V2EventStore(v2_dr) as v2d:
                v2d.ingest_candidates([_v2_cand("dr_1", "2026-12-18T07:00:00Z", "2026-12-23", "date_range", False, "ck_dr")])
                v2d.ingest_candidates([_v2_cand("dr_2", "2026-12-18T08:00:00Z", "2026-12-24", "exact_day", False, "ck_dr")])
                v2d.db.execute("DELETE FROM v2_event_revisions")
                v2d.db.commit()
            with V3EventStore(tmp_p / "v3_dr_norev.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as est_dr:
                impdr = est_dr.import_from_v2_event_db(v2_dr, record_kind="formal")
                self.assertEqual(impdr["ambiguous_revisionless_events"], 0)
                dr07 = est_dr.load_events_as_of("2026-12-18T07:00:00Z")[0]
                dr08 = est_dr.load_events_as_of("2026-12-18T08:00:00Z")[0]
                self.assertEqual((dr07["effective_event_date"], dr07["event_date_end"], dr07["effective_date_precision"], dr07["needs_verification"]), ("2026-12-23", "2026-12-26", "date_range", True))
                self.assertEqual((dr08["effective_event_date"], dr08["event_date_end"], dr08["effective_date_precision"], dr08["needs_verification"]), ("2026-12-24", None, "exact_day", False))

    def test_round13_regressions(self):
        import statistics as _stats
        import time as _time
        from market_intelligence import v3_sources as _v3s

        ts = "2026-12-18T08:00:00Z"
        cal = build_builtin_v3_calendar()
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)

            # 1. P0 #1 + P0 #2 + P0 #3: comma appositive w/ p.m., future will/per comma aside, U.S. genitive/clause, interrogatives
            neg_block_rss = (
                "Fed did not, according to a 2 p.m. Federal Reserve update, cut rates.",
                "No official copy of the U.S. FOMC statement was released.",
                "Nothing in the U.S. FOMC statement was released.",
                "Critics said the U.S. FOMC statement was not released.",
                "Was the FOMC statement released?",
                "Did the Fed approve rate cuts?",
                "美联储是否批准了降息？",
            )
            for idx, headline in enumerate(neg_block_rss, start=1):
                rss = (
                    b'<?xml version="1.0" encoding="utf-8"?><rss version="2.0"><channel><title>Fed</title><item>'
                    b"<title>" + headline.encode("utf-8") + b"</title>"
                    b"<link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218r13_neg_"
                    + str(idx).encode("ascii")
                    + b".htm</link>"
                    b"<pubDate>Fri, 18 Dec 2026 07:30:00 GMT</pubDate></item></channel></rss>"
                )
                st_n, evs_n = parse_official_source_body("fed_press", rss, received_at=ts, run_id=f"r13-neg-{idx}")
                self.assertEqual(st_n, "parsed")
                self.assertEqual(len(evs_n), 1)
                self.assertFalse(evs_n[0]["has_occurrence_cue"], headline)
                self.assertEqual(evs_n[0]["date_precision"], "unresolved", headline)
                self.assertIsNone(evs_n[0]["event_date"], headline)
                with V3EventStore(tmp_p / f"r13_neg_{idx}.sqlite3", clock=lambda: instant(ts)) as est_n:
                    est_n.ingest_normalized_events(evs_n, record_kind="formal")
                    res_n = resolve_tier_a_events(est_n, trade_date="2026-12-18", as_of_utc="2026-12-18T09:00:00Z")
                    self.assertEqual(res_n["auto_confirmed_count"], 0, headline)

            future_comma_rss = (
                ("The FOMC statement will, per a 2 p.m. Federal Reserve update, be released tomorrow.", "2026-12-19", "missing_explicit_occurrence_evidence"),
                ("The FOMC statement will, according to a senior Fed official, be announced tomorrow.", "2026-12-19", "missing_explicit_occurrence_evidence"),
                ("The FOMC statement will be issued next week.", None, "non_exact_event_date"),
            )
            for idx, (headline, expected_dt, expected_reason) in enumerate(future_comma_rss, start=1):
                rss_f = (
                    b'<?xml version="1.0" encoding="utf-8"?><rss version="2.0"><channel><title>Fed</title><item>'
                    b"<title>" + headline.encode("utf-8") + b"</title>"
                    b"<link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218r13_fut_"
                    + str(idx).encode("ascii")
                    + b".htm</link>"
                    b"<pubDate>Fri, 18 Dec 2026 07:30:00 GMT</pubDate></item></channel></rss>"
                )
                _, evs_f = parse_official_source_body("fed_press", rss_f, received_at=ts, run_id=f"r13-fut-{idx}")
                self.assertEqual(len(evs_f), 1, headline)
                self.assertTrue(evs_f[0]["exact_4tuple"], headline)
                self.assertFalse(evs_f[0]["has_occurrence_cue"], headline)
                self.assertEqual(evs_f[0]["event_date"], expected_dt, headline)
                with V3EventStore(tmp_p / f"r13_fut_{idx}.sqlite3", clock=lambda: instant(ts)) as est_f:
                    est_f.ingest_normalized_events(evs_f, record_kind="formal")
                    res_f = resolve_tier_a_events(est_f, trade_date="2026-12-19", as_of_utc="2026-12-19T16:00:00Z")
                    self.assertEqual(res_f["auto_confirmed_count"], 0, headline)
                    self.assertEqual(list(res_f["rejected_reasons"].values()), [expected_reason], headline)

            # 2. P1 #1 + positive controls: present-tense official verbs & U.S. true boundaries
            pos_rss = (
                (
                    "fed_press",
                    "Federal Reserve issues FOMC statement",
                    "https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218r13_pos_1.htm",
                ),
                (
                    "nvidia_ir",
                    "NVIDIA announces Financial Results for Third Quarter Fiscal 2027",
                    "https://nvidianews.nvidia.com/news/r13_pos_2",
                ),
                (
                    "fed_press",
                    "Fed approves rate cut in the U.S. Today markets rallied.",
                    "https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218r13_pos_3.htm",
                ),
                (
                    "fed_press",
                    "Did the Fed approve the cut? The board officially announced approval today.",
                    "https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218r13_pos_4.htm",
                ),
                (
                    "fed_press",
                    "No change in the U.S. FOMC statement released.",
                    "https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218r13_pos_5.htm",
                ),
            )
            for idx, (src_id, headline, link_url) in enumerate(pos_rss, start=1):
                rss_p = (
                    b'<?xml version="1.0" encoding="utf-8"?><rss version="2.0"><channel><title>Official</title><item>'
                    b"<title>" + headline.encode("utf-8") + b"</title>"
                    b"<link>" + link_url.encode("ascii") + b"</link>"
                    b"<pubDate>Fri, 18 Dec 2026 07:30:00 GMT</pubDate></item></channel></rss>"
                )
                _, evs_p = parse_official_source_body(src_id, rss_p, received_at=ts, run_id=f"r13-pos-{idx}")
                self.assertEqual(len(evs_p), 1, headline)
                self.assertTrue(evs_p[0]["has_occurrence_cue"], headline)
                self.assertEqual(evs_p[0]["date_precision"], "exact_day", headline)
                self.assertEqual(evs_p[0]["event_date"], "2026-12-18", headline)

            # Auto-confirm proof for present-tense FOMC issues headline
            _, fed_issue_evs = parse_official_source_body(
                "fed_press",
                b'<?xml version="1.0" encoding="utf-8"?><rss version="2.0"><channel><title>Fed</title><item><title>Federal Reserve issues FOMC statement</title><link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218issue.htm</link><pubDate>Fri, 18 Dec 2026 14:00:00 GMT</pubDate></item></channel></rss>',
                received_at="2026-12-18T14:05:00Z",
                run_id="r13-issue-confirm",
            )
            with V3EventStore(tmp_p / "r13_issue_confirm.sqlite3", clock=lambda: instant("2026-12-18T14:05:00Z")) as est_ic:
                est_ic.ingest_normalized_events(fed_issue_evs, record_kind="formal")
                res_ic = resolve_tier_a_events(est_ic, trade_date="2026-12-18", as_of_utc="2026-12-18T14:05:00Z")
                self.assertEqual(res_ic["auto_confirmed_count"], 1)

            # 3. P1 #2 + R15-P2#1: Tight 250*m baseline separating linear 8x from superlinear growth across splitter, matcher, and inference
            from unittest import mock as _mock
            scale_cases = (
                ("abbrev_dots", lambda m: "FOMC statement was not (per 2 p.m. EST, U.S. Fed) " + ("per Dep. Gov. Powell " * (250 * m)) + "released."),
                ("dotted_multi", lambda m: ("per Dep. Gov. Powell U.S. 2 p.m. EST, " * (250 * m)) + "FOMC statement was not released."),
                ("paren_punct", lambda m: "FOMC statement was not (" + ("contrary to reports! " * (250 * m)) + ") released"),
                ("true_bounds", lambda m: ("No rate cut! " * (250 * m)) + "FOMC statement released."),
                ("issues_loop", lambda m: ("issues an item " * (250 * m)) + "FOMC statement was not released."),
                ("approved_loop", lambda m: ("FOMC statement approved " * (250 * m)) + "was not released."),
                ("long_aside", lambda m: "The draft was not, " + ("staff said, " * (250 * m)) + "released."),
                ("unmatched_tuple", lambda m: ("FOMC statement drafted, budget released, " * (250 * m)) + "end."),
                ("clock_deadline", lambda m: ("the 2 p.m. deadline, " * (250 * m)) + "FOMC statement was not released."),
                ("word_pm_deadline", lambda m: ("word p.m. Deadline " * (250 * m)) + "FOMC statement was not released."),
                ("issues_item", lambda m: ("issues an item " * (250 * m)) + "FOMC statement drafted."),
            )
            for sc_name, sc_gen in scale_cases:
                s1, s8 = sc_gen(1), sc_gen(8)
                split_1, split_8 = [], []
                match_1, match_8 = [], []
                inf_1, inf_8 = [], []
                for _ in range(5):
                    t0 = _time.perf_counter()
                    _v3s._split_sentences(s1)
                    split_1.append(_time.perf_counter() - t0)
                    t0 = _time.perf_counter()
                    _v3s._split_sentences(s8)
                    split_8.append(_time.perf_counter() - t0)

                    t0 = _time.perf_counter()
                    _v3s._matches_per_sentence(_v3s._NEGATED_OCC_RE, s1)
                    match_1.append(_time.perf_counter() - t0)
                    t0 = _time.perf_counter()
                    _v3s._matches_per_sentence(_v3s._NEGATED_OCC_RE, s8)
                    match_8.append(_time.perf_counter() - t0)

                    with _mock.patch.object(_v3s, "sanitize_utf8_text", side_effect=lambda raw, *a, **kw: str(raw)):
                        t0 = _time.perf_counter()
                        _v3s.infer_direction_and_cues(s1, "")
                        inf_1.append(_time.perf_counter() - t0)
                        t0 = _time.perf_counter()
                        _v3s.infer_direction_and_cues(s8, "")
                        inf_8.append(_time.perf_counter() - t0)
                for fn_label, arr1, arr8 in (("split", split_1, split_8), ("match", match_1, match_8), ("infer", inf_1, inf_8)):
                    m1, m8 = _stats.median(arr1), _stats.median(arr8)
                    self.assertLessEqual(m8, max(m1 * 12.0, 0.010), f"{sc_name}:{fn_label}: m1={m1:.5f} m8={m8:.5f}")
                    self.assertLess(m8, 0.35, f"{sc_name}:{fn_label}: m8={m8:.5f}")
            # Explicit 4-tuple O(n) check on unmatched tuple/cue density
            ut1 = ("FOMC statement drafted, budget released, " * 250) + "end."
            ut8 = ("FOMC statement drafted, budget released, " * 2000) + "end."
            ut_a1, ut_a8 = [], []
            for _ in range(5):
                t0 = _time.perf_counter()
                _v3s._check_official_4tuple_occurrence("fed_press", ut1)
                ut_a1.append(_time.perf_counter() - t0)
                t0 = _time.perf_counter()
                _v3s._check_official_4tuple_occurrence("fed_press", ut8)
                ut_a8.append(_time.perf_counter() - t0)
            um1, um8 = _stats.median(ut_a1), _stats.median(ut_a8)
            self.assertLessEqual(um8, max(um1 * 12.0, 0.010), f"unmatched_4t: um1={um1:.5f} um8={um8:.5f}")
            self.assertLess(um8, 0.35, f"unmatched_4t: um8={um8:.5f}")

            def _v2_c(eid_s: str, rec_s: str, dt_s: str | None, prec_s: str, resch_b: bool, key_s: str) -> NormalizedEventCandidate:
                return NormalizedEventCandidate(
                    evidence_id=eid_s,
                    source_id="fed_press",
                    source_license="fed_public_official",
                    locator=f"https://www.federalreserve.gov/newsevents/{key_s}_{eid_s}.htm",
                    title="美联储政策日程",
                    summary="官方说明。",
                    source_timezone="America/New_York",
                    published_at=rec_s,
                    received_at=rec_s,
                    raw_time_span=dt_s or "2026-12",
                    event_date=dt_s,
                    event_date_end="2026-12-26" if prec_s == "date_range" else None,
                    date_precision=prec_s,
                    subject=f"FOMC_{key_s}",
                    action="meet",
                    object_name="RATE",
                    report_period="2026-12",
                    canonical_key=key_s,
                    impact_sectors=("SW_BANK",),
                    impact_level="high",
                    is_official_reschedule=resch_b,
                    needs_verification=(prec_s != "exact_day"),
                    ambiguity_reason=None,
                    run_id=f"r-{eid_s}",
                )

            # 4. P1 #3: Out-of-order revision conflict stamped at 07:00 referencing unseen 08:00 Dec 23 must not leak Dec 23 at 07:00
            v2_p3 = tmp_p / "v2_r13_p3.sqlite3"
            with V2EventStore(v2_p3) as v2o3:
                v2o3.ingest_candidates([_v2_c("o3_1", "2026-12-18T08:00:00Z", "2026-12-23", "exact_day", False, "ck_o3")])
                v2o3.ingest_candidates([_v2_c("o3_2", "2026-12-18T07:00:00Z", "2026-12-20", "exact_day", False, "ck_o3")])
                v2o3.db.execute("UPDATE v2_event_revisions SET effective_received_at = '2026-12-18T07:00:00Z'")
                v2o3.db.commit()
            with V3EventStore(tmp_p / "v3_r13_p3.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as eo3:
                eo3.import_from_v2_event_db(v2_p3, record_kind="formal")
                r07 = eo3.load_events_as_of("2026-12-18T07:00:00Z")[0]
                r08 = eo3.load_events_as_of("2026-12-18T08:00:00Z")[0]
                self.assertEqual((r07["effective_event_date"], r07["effective_conflict"], r07["needs_verification"]), ("2026-12-20", False, False))
                self.assertEqual((r08["effective_event_date"], r08["effective_conflict"], r08["needs_verification"]), ("2026-12-23", True, True))

            # 5. P1 #4: Revisionless lifecycle (07:00 -> advance_lifecycle -> 08:00 no-op -> 09:00 resched) fails closed at 08:00 & skips ACK
            v2_p4 = tmp_p / "v2_r13_p4.sqlite3"
            with V2EventStore(v2_p4) as v2o4:
                v2o4.ingest_candidates([_v2_c("o4_1", "2026-12-18T07:00:00Z", "2026-12-18", "exact_day", False, "ck_o4")])
                v2o4.advance_lifecycle("2026-12-18", cal)
                v2o4.ingest_candidates([_v2_c("o4_2", "2026-12-18T08:00:00Z", "2026-12-18", "exact_day", False, "ck_o4")])
                v2o4.ingest_candidates([_v2_c("o4_3", "2026-12-18T09:00:00Z", "2026-12-25", "exact_day", True, "ck_o4")])
                o4_eid = v2o4.db.execute("SELECT event_id FROM v2_events LIMIT 1").fetchone()[0]
                v2o4.db.execute(
                    """
                    INSERT INTO v2_event_reminder_acks (
                        event_id, revision, broadcast_date, reminder_key, run_id, trigger_reasons_json, acked_at
                    ) VALUES (?, 2, '2026-12-18', 'k-r13-p4', 'r-o4', '["initial_broadcast"]', '2026-12-18T08:30:00Z')
                    """,
                    (o4_eid,),
                )
                v2o4.db.execute("DELETE FROM v2_event_revisions")
                v2o4.db.commit()
            with V3EventStore(tmp_p / "v3_r13_p4.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as eo4:
                impo4 = eo4.import_from_v2_event_db(v2_p4, record_kind="formal")
                self.assertEqual(impo4["ambiguous_revisionless_events"], 1)
                self.assertEqual(impo4["acks_imported"], 0)
                self.assertGreaterEqual(impo4["acks_skipped_invalid"], 1)
                a08 = eo4.load_events_as_of("2026-12-18T08:00:00Z")[0]
                a09 = eo4.load_events_as_of("2026-12-18T09:00:00Z")[0]
                self.assertEqual((a08["effective_status"], a08["effective_date_precision"], a08["needs_verification"]), ("needs_verification", "unresolved", True))
                self.assertEqual((a09["effective_status"], a09["effective_event_date"], a09["needs_verification"]), ("rescheduled", "2026-12-25", False))

            # 6. P1 #5 + P1 #6: awaiting_verification terminal cutoff enforces needs_verification=True while per-evidence row keeps month=1 / exact_day=0
            v2_p5_rev = tmp_p / "v2_r13_p5_rev.sqlite3"
            v2_p5_norev = tmp_p / "v2_r13_p5_norev.sqlite3"
            for db_p5, drop_rev in ((v2_p5_rev, False), (v2_p5_norev, True)):
                with V2EventStore(db_p5) as v2o5:
                    v2o5.ingest_candidates([_v2_c(f"o5_1_{int(drop_rev)}", "2026-12-18T07:00:00Z", None, "month", False, "ck_o5")])
                    v2o5.ingest_candidates([_v2_c(f"o5_2_{int(drop_rev)}", "2026-12-18T08:00:00Z", "2026-12-18", "exact_day", False, "ck_o5")])
                    v2o5.advance_lifecycle("2026-12-18", cal)
                    if drop_rev:
                        v2o5.db.execute("DELETE FROM v2_event_revisions")
                        v2o5.db.commit()
            with V3EventStore(tmp_p / "v3_r13_p5_rev.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as eo5r:
                eo5r.import_from_v2_event_db(v2_p5_rev, record_kind="formal")
                ev_nvers = eo5r.db.execute("SELECT parsed_date_precision, parsed_needs_verification FROM v3_event_evidence ORDER BY evidence_id").fetchall()
                self.assertEqual([tuple(x) for x in ev_nvers], [("month", 1), ("exact_day", 0)])
                f12r = eo5r.load_events_as_of("2026-12-18T12:00:00Z")[0]
                self.assertEqual((f12r["effective_status"], f12r["needs_verification"]), ("needs_verification", True))
            with V3EventStore(tmp_p / "v3_r13_p5_norev.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as eo5n:
                eo5n.import_from_v2_event_db(v2_p5_norev, record_kind="formal")
                f12n = eo5n.load_events_as_of("2026-12-18T12:00:00Z")[0]
                self.assertEqual((f12n["effective_status"], f12n["needs_verification"]), ("needs_verification", True))

            # 7. P2 #1: Intact same-start exact_day -> no-op date_range keeps exact_day precision & needs_verification=False
            v2_p2 = tmp_p / "v2_r13_p2.sqlite3"
            with V2EventStore(v2_p2) as v2o2:
                v2o2.ingest_candidates([_v2_c("o2_1", "2026-12-18T07:00:00Z", "2026-12-23", "exact_day", False, "ck_o2")])
                v2o2.ingest_candidates([_v2_c("o2_2", "2026-12-18T08:00:00Z", "2026-12-23", "date_range", False, "ck_o2")])
            with V3EventStore(tmp_p / "v3_r13_p2.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as eo2:
                eo2.import_from_v2_event_db(v2_p2, record_kind="formal")
                p08 = eo2.load_events_as_of("2026-12-18T08:00:00Z")[0]
                self.assertEqual((p08["effective_date_precision"], p08["needs_verification"]), ("exact_day", False))

    def test_round14_regressions(self):
        cal = build_builtin_v3_calendar()
        ts = "2026-12-18T14:05:00Z"
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)

            # 1. All 6 Round 14 P0 negatives must never auto-confirm
            p0_negs = (
                "Federal Reserve released FOMC statement at 2 p.m. Eastern Daylight Time?",
                "Federal Reserve released FOMC statement at 9 a.m. Eastern Daylight Time?",
                "The FOMC statement was not, according to a 2 p.m. Federal Reserve Board monetary policy update on Friday, released.",
                "The board did not say the U.S. FOMC statement was released.",
                "FOMC statement (released?)",
                "Was any FOMC statement released",
                "美联储是否正式发布 FOMC statement",
                "Was the FOMC statement released? The Fed issued a separate annual report.",
                "Before the FOMC statement is released, investors await guidance.",
                "Until the FOMC statement is released, markets wait for guidance.",
                "Focus shifts to issues with the Federal Reserve's FOMC statement",
                "Federal Reserve issues remain unresolved in FOMC statement",
                "Before releasing the FOMC statement, officials consulted banks.",
            )
            for idx, headline in enumerate(p0_negs, start=1):
                rss = (
                    b'<?xml version="1.0" encoding="utf-8"?><rss version="2.0"><channel><title>Fed</title><item>'
                    b"<title>" + headline.encode("utf-8") + b"</title>"
                    b"<link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218r14_neg_"
                    + str(idx).encode("ascii")
                    + b".htm</link>"
                    b"<pubDate>Fri, 18 Dec 2026 14:00:00 GMT</pubDate></item></channel></rss>"
                )
                _, evs_n = parse_official_source_body("fed_press", rss, received_at=ts, run_id=f"r14-neg-{idx}")
                self.assertEqual(len(evs_n), 1)
                self.assertFalse(evs_n[0]["has_occurrence_cue"], headline)
                with V3EventStore(tmp_p / f"r14_neg_{idx}.sqlite3", clock=lambda: instant(ts)) as est_n:
                    est_n.ingest_normalized_events(evs_n, record_kind="formal")
                    res_n = resolve_tier_a_events(est_n, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_n["auto_confirmed_count"], 0, headline)

            # 2. P1 #1 + positive controls (U.S. boundary, before-clause past, present-tense verbs, same-tuple question+decl)
            p1_poss = (
                ("fed_press", "No rate cut in the U.S. FOMC statement has been released.", "https://www.federalreserve.gov/newsevents/pressreleases/r14_pos_1.htm"),
                ("fed_press", "No rate cut in the U.S. FOMC statement released.", "https://www.federalreserve.gov/newsevents/pressreleases/r14_pos_2.htm"),
                ("fed_press", "Before the bell, the Fed released the FOMC statement.", "https://www.federalreserve.gov/newsevents/pressreleases/r14_pos_3.htm"),
                ("fed_press", "Was the FOMC statement released? The Fed officially announced the FOMC statement today.", "https://www.federalreserve.gov/newsevents/pressreleases/r14_pos_4.htm"),
                ("fed_press", "Federal Reserve issues FOMC statement", "https://www.federalreserve.gov/newsevents/pressreleases/r14_pos_5.htm"),
                ("nvidia_ir", "NVIDIA announces Financial Results for Third Quarter Fiscal 2027", "https://nvidianews.nvidia.com/news/r14_pos_6"),
            )
            for idx, (src_id, headline, link_url) in enumerate(p1_poss, start=1):
                rss_p = (
                    b'<?xml version="1.0" encoding="utf-8"?><rss version="2.0"><channel><title>Official</title><item>'
                    b"<title>" + headline.encode("utf-8") + b"</title>"
                    b"<link>" + link_url.encode("ascii") + b"</link>"
                    b"<pubDate>Fri, 18 Dec 2026 14:00:00 GMT</pubDate></item></channel></rss>"
                )
                _, evs_p = parse_official_source_body(src_id, rss_p, received_at=ts, run_id=f"r14-pos-{idx}")
                self.assertEqual(len(evs_p), 1, headline)
                self.assertTrue(evs_p[0]["has_occurrence_cue"], headline)
                self.assertEqual(evs_p[0]["date_precision"], "exact_day", headline)
                self.assertEqual(evs_p[0]["event_date"], "2026-12-18", headline)
                with V3EventStore(tmp_p / f"r14_pos_{idx}.sqlite3", clock=lambda: instant(ts)) as est_p:
                    est_p.ingest_normalized_events(evs_p, record_kind="formal")
                    res_p = resolve_tier_a_events(est_p, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_p["auto_confirmed_count"], 1, headline)

            def _v2_c14(
                eid_s: str,
                rec_s: str,
                dt_s: str | None,
                prec_s: str,
                resch_b: bool,
                key_s: str,
                *,
                secs: tuple[str, ...] = ("SW_BANK",),
                span: str | None = None,
                end: str | None = None,
            ) -> NormalizedEventCandidate:
                return NormalizedEventCandidate(
                    evidence_id=eid_s,
                    source_id="fed_press",
                    source_license="fed_public_official",
                    locator=f"https://www.federalreserve.gov/newsevents/{key_s}_{eid_s}.htm",
                    title="半导体行业会议" if "SW_ELECTRONICS" in secs else "美联储政策日程",
                    summary="半导体芯片政策说明。" if "SW_ELECTRONICS" in secs else "官方说明。",
                    source_timezone="America/New_York",
                    published_at=rec_s,
                    received_at=rec_s,
                    raw_time_span=span or dt_s or "2026-12",
                    event_date=dt_s,
                    event_date_end=end,
                    date_precision=prec_s,
                    subject=f"FOMC_{key_s}",
                    action="meet",
                    object_name="RATE",
                    report_period="2026-12",
                    canonical_key=key_s,
                    impact_sectors=secs,
                    impact_level="high",
                    is_official_reschedule=resch_b,
                    needs_verification=(prec_s != "exact_day"),
                    ambiguity_reason=None,
                    run_id=f"r-{eid_s}",
                )

            # 3. P1 #2 (range endpoint & actual_event_date non-leakage) + P1 #7 (confirmed impact_level at effective cutoff)
            v2_14a = tmp_p / "v2_r14_2a.sqlite3"
            with V2EventStore(v2_14a) as va:
                va.ingest_candidates([_v2_c14("a1", "2026-12-18T08:00:00Z", "2026-12-23", "date_range", False, "k14a", span="2026-12-23..2026-12-26", end="2026-12-26")])
                va.ingest_candidates([_v2_c14("a2", "2026-12-18T07:00:00Z", "2026-12-22", "date_range", False, "k14a", span="2026-12-22..2026-12-24", end="2026-12-24")])
            with V3EventStore(tmp_p / "v3_r14_2a.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as ea:
                ea.import_from_v2_event_db(v2_14a, record_kind="formal")
                a07 = ea.load_events_as_of("2026-12-18T07:00:00Z")[0]
                a08 = ea.load_events_as_of("2026-12-18T08:00:00Z")[0]
                self.assertEqual((a07["effective_event_date"], a07["event_date_end"]), ("2026-12-22", "2026-12-24"))
                self.assertEqual((a08["effective_event_date"], a08["event_date_end"]), ("2026-12-23", "2026-12-26"))

            v2_14b = tmp_p / "v2_r14_2b.sqlite3"
            with V2EventStore(v2_14b) as vb:
                vb.ingest_candidates([_v2_c14("b1", "2026-12-18T07:00:00Z", None, "month", False, "k14b")])
                bid = vb.db.execute("SELECT event_id FROM v2_events LIMIT 1").fetchone()[0]
                vb.resolve_event(bid, final_status="confirmed", impact_level="medium", effective_at="2026-12-18T08:00:00Z")
                vb.ingest_candidates([_v2_c14("b2", "2026-12-18T09:00:00Z", "2026-12-25", "exact_day", False, "k14b")])
            with V3EventStore(tmp_p / "v3_r14_2b.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as eb:
                eb.import_from_v2_event_db(v2_14b, record_kind="formal")
                b08 = eb.load_events_as_of("2026-12-18T08:00:00Z")[0]
                self.assertIsNone(b08["actual_event_date"])
                self.assertEqual((b08["effective_status"], b08["impact_level"]), ("confirmed", "medium"))

            # 4. P1 #3 (earlier evidence & evidence-only sector cutoff)
            v2_14c = tmp_p / "v2_r14_3.sqlite3"
            with V2EventStore(v2_14c) as vc:
                vc.ingest_candidates([_v2_c14("c1", "2026-12-18T08:00:00Z", "2026-12-23", "exact_day", False, "k14c", secs=("SW_BANK",))])
                vc.ingest_candidates([_v2_c14("c2", "2026-12-18T07:00:00Z", "2026-12-23", "exact_day", False, "k14c", secs=("SW_BANK",))])
                cid = vc.db.execute("SELECT event_id FROM v2_events LIMIT 1").fetchone()[0]
                vc.ingest_candidates([_v2_c14("c3", "2026-12-18T09:00:00Z", "2026-12-23", "exact_day", False, "k14c", secs=("SW_ELECTRONICS",))])
                vc.resolve_event(cid, final_status="confirmed", impact_level="medium", effective_at="2026-12-18T12:00:00Z")
            with V3EventStore(tmp_p / "v3_r14_3.sqlite3", clock=lambda: instant("2026-12-18T12:30:00Z")) as ec:
                ec.import_from_v2_event_db(v2_14c, record_kind="formal")
                c07 = ec.load_events_as_of("2026-12-18T07:00:00Z")
                c09 = ec.load_events_as_of("2026-12-18T09:00:00Z")[0]
                c12 = ec.load_events_as_of("2026-12-18T12:00:00Z")[0]
                self.assertEqual(len(c07), 1)
                self.assertEqual(c07[0]["effective_event_date"], "2026-12-23")
                self.assertIn("SW_ELECTRONICS", c09["impact_sectors"])
                self.assertEqual((c12["effective_status"], c12["impact_level"]), ("confirmed", "medium"))

            # 5. P1 #4 (deferred conflict revision marks interim conflict at 08:00 when Dec 23 + Dec 25 visible)
            v2_14d = tmp_p / "v2_r14_4.sqlite3"
            with V2EventStore(v2_14d) as vd:
                vd.ingest_candidates([_v2_c14("d1", "2026-12-18T07:00:00Z", "2026-12-23", "exact_day", False, "k14d")])
                vd.ingest_candidates([_v2_c14("d2", "2026-12-18T08:00:00Z", "2026-12-25", "exact_day", False, "k14d")])
                vd.db.execute("UPDATE v2_event_revisions SET new_event_date = '2026-12-26', effective_received_at = '2026-12-18T07:30:00Z' WHERE change_type = 'conflict_flagged'")
                vd.ingest_candidates([_v2_c14("d3", "2026-12-18T09:00:00Z", "2026-12-26", "exact_day", False, "k14d")])
                vd.db.commit()
            with V3EventStore(tmp_p / "v3_r14_4.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as ed:
                ed.import_from_v2_event_db(v2_14d, record_kind="formal")
                d08 = ed.load_events_as_of("2026-12-18T08:00:00Z")[0]
                self.assertTrue(d08["effective_conflict"])
                self.assertTrue(d08["needs_verification"])

            # 6. P1 #5 (prune at 08:00 & cancelled->rescheduled stay inactive for active_only=True)
            v2_14e = tmp_p / "v2_r14_5.sqlite3"
            with V2EventStore(v2_14e) as ve:
                ve.ingest_candidates([_v2_c14("e1", "2026-12-18T07:00:00Z", "2026-12-23", "exact_day", False, "k14e_p")])
                eid_p = ve.db.execute("SELECT event_id FROM v2_events WHERE canonical_key='k14e_p'").fetchone()[0]
                ve.resolve_event(eid_p, final_status="confirmed", impact_level="low", effective_at="2026-12-18T08:00:00Z")
                ve.ingest_candidates([_v2_c14("f1", "2026-12-18T07:00:00Z", "2026-12-23", "exact_day", False, "k14e_c")])
                eid_c = ve.db.execute("SELECT event_id FROM v2_events WHERE canonical_key='k14e_c'").fetchone()[0]
                ve.resolve_event(eid_c, final_status="cancelled", impact_level="medium", effective_at="2026-12-18T08:00:00Z")
                ve.ingest_candidates([_v2_c14("f2", "2026-12-18T09:00:00Z", "2026-12-25", "exact_day", True, "k14e_c")])
            with V3EventStore(tmp_p / "v3_r14_5.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as ee:
                ee.import_from_v2_event_db(v2_14e, record_kind="formal")
                self.assertEqual(len(ee.load_events_as_of("2026-12-18T08:00:00Z", active_only=True)), 0)
                self.assertEqual(len(ee.load_events_as_of("2026-12-18T09:00:00Z", active_only=True)), 0)

            # 7. P1 #6 (revisionless lifecycle due cutoff at 15:00+08:00=07:00Z fails closed at 08:00Z)
            v2_14f = tmp_p / "v2_r14_6.sqlite3"
            with V2EventStore(v2_14f) as vf:
                vf.ingest_candidates([_v2_c14("g1", "2026-12-18T06:00:00Z", "2026-12-18", "exact_day", False, "k14f")])
                vf.advance_lifecycle("2026-12-18", cal)
                vf.ingest_candidates([_v2_c14("g2", "2026-12-18T09:00:00Z", "2026-12-25", "exact_day", True, "k14f")])
                vf.db.execute("DELETE FROM v2_event_revisions")
                vf.db.commit()
            with V3EventStore(tmp_p / "v3_r14_6.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as ef:
                impf = ef.import_from_v2_event_db(v2_14f, record_kind="formal")
                self.assertEqual(impf["ambiguous_revisionless_events"], 1)
                g0630 = ef.load_events_as_of("2026-12-18T06:30:00Z")[0]
                g0800 = ef.load_events_as_of("2026-12-18T08:00:00Z")[0]
                self.assertEqual((g0630["effective_status"], g0630["needs_verification"]), ("upcoming", False))
                self.assertEqual((g0800["effective_status"], g0800["needs_verification"]), ("needs_verification", True))

    def test_round15_regressions(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            ts = "2026-12-18T09:00:00Z"

            def _rss(title_s: str, suffix: str) -> bytes:
                return (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<rss version="2.0"><channel><title>Fed</title><link>https://www.federalreserve.gov/</link><description>Press</description>'
                    f"<item><title>{title_s}</title>"
                    f"<link>https://www.federalreserve.gov/newsevents/pressreleases/r15_{suffix}.htm</link>"
                    "<pubDate>Fri, 18 Dec 2026 07:00:00 GMT</pubDate></item>"
                    "</channel></rss>"
                ).encode("utf-8")

            # 1. R15 P0 #1-#8 negative RSS cases must NEVER auto-confirm
            r15_neg = (
                "Federal Reserve released FOMC statement at 2 p.m. New York time?",
                "Federal Reserve released FOMC statement at 2 p.m. U.S. Eastern Daylight Time?",
                "No section in the U.S. FOMC statement was released.",
                "The FOMC statement, a draft, was not, according to a report presented by the chair to both committees and every policy staff member on Friday, released.",
                "Who released the FOMC statement",
                "Which FOMC statement was released",
                "美联储何时正式发布 FOMC statement",
                "The FOMC statement was approved for release after the bell.",
                "FOMC statement (released?); the Fed issued its annual report.",
                "FOMC statement (released?), and the Fed issued its annual report.",
                "The Fed issued its annual report after drafting the FOMC statement.",
                "Until the FOMC statement is effective, banks will monitor incoming data.",
                "After the Fed issues its FOMC statement, markets will know the decision.",
                "The Federal Reserve reviews issues the FOMC statement omits.",
            )
            for idx, ttl in enumerate(r15_neg):
                with V3EventStore(tmp_p / f"r15_neg_{idx}.sqlite3", clock=lambda: instant(ts)) as est_n:
                    st_n, evs_n = parse_official_source_body(
                        "fed_press", _rss(ttl, f"neg_{idx}"), received_at=ts, run_id=f"r15-n-{idx}", taxonomy=est_n.taxonomy
                    )
                    self.assertEqual(st_n, "parsed")
                    est_n.ingest_normalized_events(evs_n, record_kind="formal")
                    res_n = resolve_tier_a_events(est_n, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_n["auto_confirmed_count"], 0, ttl)

            # 2. R15 P0 #6 + P1 #1-#2 positive controls + non-superseded date binding
            r15_pos = (
                "The Fed released a new FOMC statement, replacing the one dated December 17, 2026.",
                "The Fed did not cut rates. The FOMC statement was released.",
                "No rate cut today. the Fed released the FOMC statement.",
                "FOMC statement was approved",
                "Federal Reserve issues FOMC statement",
            )
            for idx, ttl in enumerate(r15_pos):
                with V3EventStore(tmp_p / f"r15_pos_{idx}.sqlite3", clock=lambda: instant(ts)) as est_p:
                    st_p, evs_p = parse_official_source_body(
                        "fed_press", _rss(ttl, f"pos_{idx}"), received_at=ts, run_id=f"r15-p-{idx}", taxonomy=est_p.taxonomy
                    )
                    self.assertEqual(st_p, "parsed")
                    est_p.ingest_normalized_events(evs_p, record_kind="formal")
                    res_p = resolve_tier_a_events(est_p, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_p["auto_confirmed_count"], 1, ttl)
                    row_p = est_p.load_events_as_of(ts)[0]
                    self.assertEqual(row_p["actual_event_date"], "2026-12-18", ttl)

            def _c15(eid_s, rec_s, dt_s, prec_s, resch_b, key_s, *, span=None, end=None, imp="medium"):
                return NormalizedEventCandidate(
                    evidence_id=eid_s,
                    source_id="fed_press",
                    source_license="fed_public_official",
                    locator=f"https://www.federalreserve.gov/newsevents/{key_s}_{eid_s}.htm",
                    title="美联储政策日程",
                    summary="官方说明。",
                    source_timezone="America/New_York",
                    published_at=rec_s,
                    received_at=rec_s,
                    raw_time_span=span or dt_s or "2026-12",
                    event_date=dt_s,
                    event_date_end=end,
                    date_precision=prec_s,
                    subject=f"FOMC_{key_s}",
                    action="meet",
                    object_name="RATE",
                    report_period="2026-12",
                    canonical_key=key_s,
                    impact_sectors=("SW_BANK",),
                    impact_level=imp,
                    is_official_reschedule=resch_b,
                    needs_verification=(prec_s != "exact_day"),
                    ambiguity_reason=None,
                    run_id=f"r-{eid_s}",
                )

            # 3. R15 P1 #3: no future high impact leak at 09:30 after cancellation + low reschedule
            v_p3 = tmp_p / "v2_r15_3.sqlite3"
            with V2EventStore(v_p3) as v3:
                v3.ingest_candidates([_c15("1", "2026-12-18T07:00:00Z", "2026-12-23", "exact_day", False, "k15_3", imp="medium")])
                e3 = v3.db.execute("SELECT event_id FROM v2_events LIMIT 1").fetchone()[0]
                v3.resolve_event(e3, final_status="cancelled", impact_level="medium", effective_at="2026-12-18T08:00:00Z")
                v3.ingest_candidates([_c15("2", "2026-12-18T09:00:00Z", "2026-12-25", "exact_day", True, "k15_3", imp="low")])
                v3.ingest_candidates([_c15("3", "2026-12-18T10:00:00Z", "2026-12-26", "exact_day", True, "k15_3", imp="high")])
            with V3EventStore(tmp_p / "v3_r15_3.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as s3:
                s3.import_from_v2_event_db(v_p3, record_kind="formal")
                r0930 = s3.load_events_as_of("2026-12-18T09:30:00Z", active_only=False)[0]
                self.assertEqual(r0930["impact_level"], "medium")

            # 4. R15 P1 #4: operator status transition at 08:00 not deferred behind 09:00 reschedule
            v_p4 = tmp_p / "v2_r15_4.sqlite3"
            with V2EventStore(v_p4) as v4:
                v4.ingest_candidates([_c15("1", "2026-12-18T07:00:00Z", "2026-12-23", "exact_day", False, "k15_4", imp="unknown")])
                v4.ingest_candidates([_c15("2", "2026-12-18T09:00:00Z", "2026-12-25", "exact_day", True, "k15_4", imp="low")])
                e4 = v4.db.execute("SELECT event_id FROM v2_events LIMIT 1").fetchone()[0]
                v4.resolve_event(e4, final_status="confirmed", impact_level="medium", effective_at="2026-12-18T08:00:00Z")
            with V3EventStore(tmp_p / "v3_r15_4.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as s4:
                s4.import_from_v2_event_db(v_p4, record_kind="formal")
                r08 = s4.load_events_as_of("2026-12-18T08:00:00Z", active_only=False)[0]
                self.assertEqual((r08["effective_status"], r08["impact_level"], r08["effective_event_date"]), ("confirmed", "medium", "2026-12-23"))

            # 5. R15 P1 #5: date-less confirmation at 08:00 does not fabricate Dec 25 actual_event_date at 09:00
            v_p5 = tmp_p / "v2_r15_5.sqlite3"
            with V2EventStore(v_p5) as v5:
                v5.ingest_candidates([_c15("1", "2026-12-18T07:00:00Z", None, "month", False, "k15_5")])
                e5 = v5.db.execute("SELECT event_id FROM v2_events LIMIT 1").fetchone()[0]
                v5.resolve_event(e5, final_status="confirmed", impact_level="medium", effective_at="2026-12-18T08:00:00Z")
                v5.ingest_candidates([_c15("2", "2026-12-18T09:00:00Z", "2026-12-25", "exact_day", False, "k15_5")])
            with V3EventStore(tmp_p / "v3_r15_5.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as s5:
                s5.import_from_v2_event_db(v_p5, record_kind="formal")
                r08 = s5.load_events_as_of("2026-12-18T08:00:00Z", active_only=False)[0]
                r09 = s5.load_events_as_of("2026-12-18T09:00:00Z", active_only=False)[0]
                self.assertIsNone(r08["actual_event_date"])
                self.assertIsNone(r09["actual_event_date"])

            # 6. R15 P1 #6: cancellation then explicit medium confirmation restores active_only=True visibility
            v_p6 = tmp_p / "v2_r15_6.sqlite3"
            with V2EventStore(v_p6) as v6:
                v6.ingest_candidates([_c15("1", "2026-12-18T07:00:00Z", "2026-12-23", "exact_day", False, "k15_6")])
                e6 = v6.db.execute("SELECT event_id FROM v2_events LIMIT 1").fetchone()[0]
                v6.resolve_event(e6, final_status="cancelled", impact_level="medium", effective_at="2026-12-18T08:00:00Z")
                v6.resolve_event(e6, final_status="confirmed", impact_level="medium", effective_at="2026-12-18T09:00:00Z")
            with V3EventStore(tmp_p / "v3_r15_6.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as s6:
                s6.import_from_v2_event_db(v_p6, record_kind="formal")
                self.assertEqual(len(s6.load_events_as_of("2026-12-18T08:00:00Z", active_only=True)), 0)
                a09 = s6.load_events_as_of("2026-12-18T09:00:00Z", active_only=True)
                self.assertEqual(len(a09), 1)
                self.assertEqual(a09[0]["effective_status"], "confirmed")

            # 7. R15 P1 #7: same-start date_range merge retains Dec 26 endpoint consistently
            v_p7 = tmp_p / "v2_r15_7.sqlite3"
            with V2EventStore(v_p7) as v7:
                v7.ingest_candidates([_c15("1", "2026-12-18T07:00:00Z", "2026-12-23", "date_range", False, "k15_7", span="2026-12-23..2026-12-26", end="2026-12-26")])
                v7.ingest_candidates([_c15("2", "2026-12-18T08:00:00Z", "2026-12-23", "date_range", False, "k15_7", span="2026-12-23..2026-12-28", end="2026-12-28")])
            with V3EventStore(tmp_p / "v3_r15_7.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as s7:
                s7.import_from_v2_event_db(v_p7, record_kind="formal")
                self.assertEqual(s7.load_events_as_of("2026-12-18T08:00:00Z")[0]["event_date_end"], "2026-12-26")
                self.assertEqual(s7.load_events_as_of("2026-12-18T12:00:00Z")[0]["event_date_end"], "2026-12-26")

            # 8. R15 P1 #8: revisionless pre-due Dec 23 same-date reschedules preserve valid rev-2 ACK on Dec 18
            v_p8 = tmp_p / "v2_r15_8.sqlite3"
            with V2EventStore(v_p8) as v8:
                v8.ingest_candidates([_c15("1", "2026-12-18T07:00:00Z", "2026-12-23", "exact_day", False, "k15_8")])
                v8.ingest_candidates([_c15("2", "2026-12-18T09:00:00Z", "2026-12-23", "exact_day", True, "k15_8")])
                e8 = v8.db.execute("SELECT event_id FROM v2_events LIMIT 1").fetchone()[0]
                v8.db.execute(
                    "INSERT INTO v2_event_reminder_acks (event_id, revision, broadcast_date, reminder_key, run_id, trigger_reasons_json, acked_at) "
                    "VALUES (?, 2, '2026-12-18', 'k-r15-8', 'r-r15-8', '[\"initial_broadcast\"]', '2026-12-18T10:00:00Z')",
                    (e8,),
                )
                v8.db.execute("DELETE FROM v2_event_revisions")
                v8.db.commit()
            with V3EventStore(tmp_p / "v3_r15_8.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as s8:
                imp8 = s8.import_from_v2_event_db(v_p8, record_kind="formal")
                self.assertEqual(imp8["ambiguous_revisionless_events"], 0)
                self.assertEqual(imp8["acks_imported"], 1)

    def test_round16_regressions(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            ts = "2026-12-18T09:00:00Z"

            def _rss(title_s: str, suffix: str) -> bytes:
                return (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<rss version="2.0"><channel><title>Fed</title><link>https://www.federalreserve.gov/</link><description>Press</description>'
                    f"<item><title>{title_s}</title>"
                    f"<link>https://www.federalreserve.gov/newsevents/pressreleases/r16_{suffix}.htm</link>"
                    "<pubDate>Fri, 18 Dec 2026 07:00:00 GMT</pubDate></item>"
                    "</channel></rss>"
                ).encode("utf-8")

            r16_neg = (
                "Federal Reserve released FOMC statement at 2 p.m. New York time？",
                "Federal Reserve released FOMC statement at 2 p.m. London?",
                "No annex in the U.S. FOMC statement was released.",
                "The draft was not, staff said, given intense criticism from senior members of the committee over the inclusion of unfamiliar policy assumptions in the document, released as the FOMC statement, the Secretary said.",
                "What time was the FOMC statement released",
                "美联储什么时候正式发布 FOMC statement",
                "The FOMC statement remains under review and meeting minutes were released.",
                "The Fed approved the FOMC statement for release next session.",
                "After the Fed issues its FOMC statement at 2 p.m. EDT, markets will know the decision.",
                "Apple Inc. announced results yesterday.",
            )
            for idx, ttl in enumerate(r16_neg):
                with V3EventStore(tmp_p / f"r16_neg_{idx}.sqlite3", clock=lambda: instant(ts)) as est_n:
                    st_n, evs_n = parse_official_source_body(
                        "fed_press", _rss(ttl, f"neg_{idx}"), received_at=ts, run_id=f"r16-n-{idx}", taxonomy=est_n.taxonomy
                    )
                    self.assertEqual(st_n, "parsed")
                    est_n.ingest_normalized_events(evs_n, record_kind="formal")
                    res_n = resolve_tier_a_events(est_n, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_n["auto_confirmed_count"], 0, ttl)

            r16_pos = (
                "The Fed released a new FOMC statement, replacing the previous one dated December 17, 2026.",
                "Was the FOMC statement released on December 17, 2026? The Fed officially announced the FOMC statement today.",
                "No response came from Example Corp. the Fed released the FOMC statement.",
                "Details are at https://example.com. the Fed released the FOMC statement.",
                "Reach us at info@example.com. the Fed released the FOMC statement.",
                "No paper by Smith et al. the Fed released the FOMC statement.",
                "The no-rate-cut FOMC statement was released.",
                "Federal Reserve released FOMC statement for immediate release.",
            )
            for idx, ttl in enumerate(r16_pos):
                with V3EventStore(tmp_p / f"r16_pos_{idx}.sqlite3", clock=lambda: instant(ts)) as est_p:
                    st_p, evs_p = parse_official_source_body(
                        "fed_press", _rss(ttl, f"pos_{idx}"), received_at=ts, run_id=f"r16-p-{idx}", taxonomy=est_p.taxonomy
                    )
                    self.assertEqual(st_p, "parsed")
                    est_p.ingest_normalized_events(evs_p, record_kind="formal")
                    res_p = resolve_tier_a_events(est_p, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_p["auto_confirmed_count"], 1, ttl)
                    self.assertEqual(est_p.load_events_as_of(ts)[0]["actual_event_date"], "2026-12-18", ttl)

            def _c16(eid_s, rec_s, dt_s, prec_s, resch_b, key_s, *, span=None, end=None, imp="medium"):
                return NormalizedEventCandidate(
                    evidence_id=eid_s,
                    source_id="fed_press",
                    source_license="fed_public_official",
                    locator=f"https://www.federalreserve.gov/newsevents/{key_s}_{eid_s}.htm",
                    title="美联储政策日程",
                    summary="官方说明。",
                    source_timezone="America/New_York",
                    published_at=rec_s,
                    received_at=rec_s,
                    raw_time_span=span or dt_s or "2026-12",
                    event_date=dt_s,
                    event_date_end=end,
                    date_precision=prec_s,
                    subject=f"FOMC_{key_s}",
                    action="meet",
                    object_name="RATE",
                    report_period="2026-12",
                    canonical_key=key_s,
                    impact_sectors=("SW_BANK",),
                    impact_level=imp,
                    is_official_reschedule=resch_b,
                    needs_verification=(prec_s != "exact_day"),
                    ambiguity_reason=None,
                    run_id=f"r-{eid_s}",
                )

            # P1 #3: low-impact confirmation (pruned) + subsequent V2 date_upgraded retains confirmed (not cancelled)
            v_p3 = tmp_p / "v2_r16_3.sqlite3"
            with V2EventStore(v_p3) as v3:
                v3.ingest_candidates([_c16("1", "2026-12-18T07:00:00Z", None, "month", False, "k16_3", imp="low")])
                e3 = v3.db.execute("SELECT event_id FROM v2_events LIMIT 1").fetchone()[0]
                v3.resolve_event(e3, final_status="confirmed", impact_level="low", effective_at="2026-12-18T08:00:00Z")
                v3.ingest_candidates([_c16("2", "2026-12-18T09:00:00Z", "2026-12-23", "exact_day", False, "k16_3", imp="low")])
            with V3EventStore(tmp_p / "v3_r16_3.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as s3:
                s3.import_from_v2_event_db(v_p3, record_kind="formal")
                r09 = s3.load_events_as_of("2026-12-18T09:00:00Z", active_only=False)[0]
                self.assertEqual(r09["effective_status"], "confirmed")
                self.assertFalse(r09["is_active"])

            # P1 #4: natural-language date_range ("December 23 to 26, 2026") preserves Dec 26 across later ISO range merge
            v_p4 = tmp_p / "v2_r16_4.sqlite3"
            with V2EventStore(v_p4) as v4:
                v4.ingest_candidates([_c16("1", "2026-12-18T07:00:00Z", "2026-12-23", "date_range", False, "k16_4", span="December 23 to 26, 2026", end="2026-12-26")])
                v4.ingest_candidates([_c16("2", "2026-12-18T08:00:00Z", "2026-12-23", "date_range", False, "k16_4", span="2026-12-23..2026-12-28", end="2026-12-28")])
            with V3EventStore(tmp_p / "v3_r16_4.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as s4:
                s4.import_from_v2_event_db(v_p4, record_kind="formal")
                self.assertEqual(s4.load_events_as_of("2026-12-18T07:00:00Z")[0]["event_date_end"], "2026-12-26")
                self.assertEqual(s4.load_events_as_of("2026-12-18T08:00:00Z")[0]["event_date_end"], "2026-12-26")

    def test_round17_regressions(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            ts = "2026-12-18T09:00:00Z"

            def _rss(title_s: str, suffix: str) -> bytes:
                return (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<rss version="2.0"><channel><title>Fed</title><link>https://www.federalreserve.gov/</link><description>Press</description>'
                    f"<item><title>{title_s}</title>"
                    f"<link>https://www.federalreserve.gov/newsevents/pressreleases/r17_{suffix}.htm</link>"
                    "<pubDate>Fri, 18 Dec 2026 07:00:00 GMT</pubDate></item>"
                    "</channel></rss>"
                ).encode("utf-8")

            r17_neg = (
                "Federal Reserve released FOMC statement at 2 p.m. Washington D.C. time?",
                "Few tables in the U.S. FOMC statement were released.",
                "The draft was not, a, b, c, d, e, f, g, h, released as the FOMC statement, staff said.",
                "On what date was the FOMC statement released",
                "What was released was the FOMC statement",
                "The board published an analysis of the FOMC statement.",
                "The board approved release of the FOMC statement.",
                "Release of the FOMC statement was approved by the board.",
                "Until 9 a.m. Fed Chair announces the FOMC statement, investors should wait.",
                "Before 9 a.m. Fed Chair announces the FOMC statement, investors should wait.",
            )
            for idx, ttl in enumerate(r17_neg):
                with V3EventStore(tmp_p / f"r17_neg_{idx}.sqlite3", clock=lambda: instant(ts)) as est_n:
                    st_n, evs_n = parse_official_source_body(
                        "fed_press", _rss(ttl, f"neg_{idx}"), received_at=ts, run_id=f"r17-n-{idx}", taxonomy=est_n.taxonomy
                    )
                    self.assertEqual(st_n, "parsed")
                    est_n.ingest_normalized_events(evs_n, record_kind="formal")
                    res_n = resolve_tier_a_events(est_n, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_n["auto_confirmed_count"], 0, ttl)

            r17_pos = (
                "The Fed published the FOMC statement, replacing its December 16, 2026 version.",
                "No update from Nvidia Corp. the Fed released the FOMC statement.",
                "No update from Nvidia Corp. FOMC statement was released.",
                'No reply at "info@example.com." the Fed released the FOMC statement.',
                "The FOMC statement on their no rate cut policy was released by the board.",
                "Federal Reserve released FOMC statement for immediate release.",
            )
            for idx, ttl in enumerate(r17_pos):
                with V3EventStore(tmp_p / f"r17_pos_{idx}.sqlite3", clock=lambda: instant(ts)) as est_p:
                    st_p, evs_p = parse_official_source_body(
                        "fed_press", _rss(ttl, f"pos_{idx}"), received_at=ts, run_id=f"r17-p-{idx}", taxonomy=est_p.taxonomy
                    )
                    self.assertEqual(st_p, "parsed")
                    est_p.ingest_normalized_events(evs_p, record_kind="formal")
                    res_p = resolve_tier_a_events(est_p, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_p["auto_confirmed_count"], 1, ttl)
                    self.assertEqual(est_p.load_events_as_of(ts)[0]["actual_event_date"], "2026-12-18", ttl)

            # Cross-year English and Chinese natural-language date_range PIT preservation when 08:00 ISO arrives before 07:00 row
            def _c17(eid_s, rec_s, span, key_s):
                return NormalizedEventCandidate(
                    evidence_id=eid_s,
                    source_id="fed_press",
                    source_license="fed_public_official",
                    locator=f"https://www.federalreserve.gov/newsevents/{key_s}_{eid_s}.htm",
                    title="美联储政策日程",
                    summary="官方说明。",
                    source_timezone="America/New_York",
                    published_at=rec_s,
                    received_at=rec_s,
                    raw_time_span=span,
                    event_date="2026-12-23",
                    event_date_end="2027-01-02" if eid_s == "2" else "2026-12-28",
                    date_precision="date_range",
                    subject=f"FOMC_{key_s}",
                    action="meet",
                    object_name="RATE",
                    report_period="2026-12",
                    canonical_key=key_s,
                    impact_sectors=("SW_BANK",),
                    impact_level="medium",
                    is_official_reschedule=False,
                    needs_verification=True,
                    ambiguity_reason=None,
                    run_id=f"r-{eid_s}",
                )

            for key_s, span_s in (
                ("k17_en_two", "December 23, 2026 to January 2, 2027"),
                ("k17_en_one", "December 23 to January 2, 2027"),
                ("k17_en_dmy", "23 December 2026 to 2 January 2027"),
                ("k17_cn_two", "2026年12月23日至2027年1月2日"),
                ("k17_cn_one", "2026年12月23日至1月2日"),
            ):
                vdb = tmp_p / f"v2_{key_s}.sqlite3"
                with V2EventStore(vdb) as v:
                    v.ingest_candidates([_c17("1", "2026-12-18T08:00:00Z", "2026-12-23..2026-12-28", key_s)])
                    v.ingest_candidates([_c17("2", "2026-12-18T07:00:00Z", span_s, key_s)])
                with V3EventStore(tmp_p / f"v3_{key_s}.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as s:
                    s.import_from_v2_event_db(vdb, record_kind="formal")
                    self.assertEqual(s.load_events_as_of("2026-12-18T07:00:00Z")[0]["event_date_end"], "2027-01-02", span_s)

    def test_round18_regressions(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            ts = "2026-12-18T09:00:00Z"

            def _rss(title_s: str, suffix: str) -> bytes:
                return (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<rss version="2.0"><channel><title>Fed</title><link>https://www.federalreserve.gov/</link><description>Press</description>'
                    f"<item><title>{title_s}</title>"
                    f"<link>https://www.federalreserve.gov/newsevents/pressreleases/r18_{suffix}.htm</link>"
                    "<pubDate>Fri, 18 Dec 2026 07:00:00 GMT</pubDate></item>"
                    "</channel></rss>"
                ).encode("utf-8")

            r18_neg = (
                "Federal Reserve published the FOMC statement schedule.",
                "The staff report referencing the FOMC statement was published.",
                "A published staff report cites the FOMC statement.",
                "The FOMC statement was referenced in a published staff report.",
                "The Fed released a schedule of FOMC statement releases.",
                "The Fed announced the FOMC statement would follow.",
                "In a hypothetical scenario, the Fed released the FOMC statement.",
            )
            for idx, ttl in enumerate(r18_neg):
                with V3EventStore(tmp_p / f"r18_neg_{idx}.sqlite3", clock=lambda: instant(ts)) as est_n:
                    st_n, evs_n = parse_official_source_body(
                        "fed_press", _rss(ttl, f"neg_{idx}"), received_at=ts, run_id=f"r18-n-{idx}", taxonomy=est_n.taxonomy
                    )
                    self.assertEqual(st_n, "parsed")
                    est_n.ingest_normalized_events(evs_n, record_kind="formal")
                    res_n = resolve_tier_a_events(est_n, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_n["auto_confirmed_count"], 0, ttl)

            r18_pos = (
                ("Federal Reserve released FOMC statement for the December 17, 2026 policy meeting.", "issue_statement"),
                ("Federal Reserve released FOMC statement for the policy meeting on December 17, 2026.", "issue_statement"),
                ("Fed released a corrected FOMC statement.", "issue_statement"),
                ("The Fed released FOMC minutes.", "release_minutes"),
                ("The Fed released FOMC minutes. The FOMC statement was not released.", "release_minutes"),
            )
            for idx, (ttl, exp_action) in enumerate(r18_pos):
                with V3EventStore(tmp_p / f"r18_pos_{idx}.sqlite3", clock=lambda: instant(ts)) as est_p:
                    st_p, evs_p = parse_official_source_body(
                        "fed_press", _rss(ttl, f"pos_{idx}"), received_at=ts, run_id=f"r18-p-{idx}", taxonomy=est_p.taxonomy
                    )
                    self.assertEqual(st_p, "parsed")
                    est_p.ingest_normalized_events(evs_p, record_kind="formal")
                    res_p = resolve_tier_a_events(est_p, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_p["auto_confirmed_count"], 1, ttl)
                    row_p = est_p.load_events_as_of(ts)[0]
                    self.assertEqual(row_p["actual_event_date"], "2026-12-18", ttl)
                    self.assertEqual(row_p["action"], exp_action, ttl)

            def _c18(eid_s, rec_s, span, key_s, end_s):
                return NormalizedEventCandidate(
                    evidence_id=eid_s,
                    source_id="fed_press",
                    source_license="fed_public_official",
                    locator=f"https://www.federalreserve.gov/newsevents/{key_s}_{eid_s}.htm",
                    title="美联储政策日程",
                    summary="官方说明。",
                    source_timezone="America/New_York",
                    published_at=rec_s,
                    received_at=rec_s,
                    raw_time_span=span,
                    event_date="2026-12-23",
                    event_date_end=end_s,
                    date_precision="date_range",
                    subject=f"FOMC_{key_s}",
                    action="meet",
                    object_name="RATE",
                    report_period="2026-12",
                    canonical_key=key_s,
                    impact_sectors=("SW_BANK",),
                    impact_level="medium",
                    is_official_reschedule=False,
                    needs_verification=True,
                    ambiguity_reason=None,
                    run_id=f"r-{eid_s}",
                )

            for key_s, cands in (
                (
                    "k18_iso_first",
                    [
                        _c18("1", "2026-12-18T08:00:00Z", "2026-12-23..2026-12-28", "k18_iso_first", "2026-12-28"),
                        _c18("2", "2026-12-18T07:00:00Z", "2026-12-23 through 2026-12-25 (notice extends until 2027-01-02)", "k18_iso_first", "2026-12-25"),
                    ],
                ),
                (
                    "k18_through_first",
                    [
                        _c18("2", "2026-12-18T07:00:00Z", "2026-12-23 through 2026-12-25 (notice extends until 2027-01-02)", "k18_through_first", "2026-12-25"),
                        _c18("1", "2026-12-18T08:00:00Z", "2026-12-23..2026-12-28", "k18_through_first", "2026-12-28"),
                    ],
                ),
            ):
                vdb = tmp_p / f"v2_{key_s}.sqlite3"
                with V2EventStore(vdb) as v:
                    v.ingest_candidates(cands)
                with V3EventStore(tmp_p / f"v3_{key_s}.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as s:
                    s.import_from_v2_event_db(vdb, record_kind="formal")
                    self.assertEqual(s.load_events_as_of("2026-12-18T07:00:00Z")[0]["event_date_end"], "2026-12-25", key_s)
                    self.assertEqual(s.load_events_as_of("2026-12-18T08:00:00Z")[0]["event_date_end"], "2026-12-25", key_s)

    def test_round19_regressions(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            ts = "2026-12-18T19:00:00Z"

            def _rss(title_s: str, suffix: str) -> bytes:
                return (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<rss version="2.0"><channel><title>Fed</title><link>https://www.federalreserve.gov/</link><description>Press</description>'
                    f"<item><title>{title_s}</title>"
                    f"<link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218_{suffix}.htm</link>"
                    "<description>Official release.</description>"
                    f"<pubDate>Fri, 18 Dec 2026 19:00:00 GMT</pubDate></item></channel></rss>"
                ).encode("utf-8")

            r19_neg = (
                "The FOMC statement’s accompanying tables were released.",
                "FOMC statement released by the Bank of England.",
                "The FOMC statement was approved internally.",
                "The FOMC statement received internal-only approval and was approved internally.",
                'Federal Reserve debunks headline "FOMC statement released".',
                "Federal Reserve released FOMC statement in June 2021.",
                "The draft was not, staff said, approved, though a briefing happened later.",
            )
            for idx, ttl in enumerate(r19_neg):
                with V3EventStore(tmp_p / f"r19_neg_{idx}.sqlite3", clock=lambda: instant(ts)) as est_n:
                    st_n, evs_n = parse_official_source_body(
                        "fed_press", _rss(ttl, f"neg_{idx}"), received_at=ts, run_id=f"r19-n-{idx}", taxonomy=est_n.taxonomy
                    )
                    self.assertEqual(st_n, "parsed")
                    est_n.ingest_normalized_events(evs_n, record_kind="formal")
                    res_n = resolve_tier_a_events(est_n, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_n["auto_confirmed_count"], 0, ttl)

            r19_pos = (
                ("The Fed released FOMC minutes from a meeting where the FOMC statement was issued.", "release_minutes"),
                ("Federal Reserve released FOMC statement for the December 16–December 17, 2026 policy meeting.", "issue_statement"),
                ("Federal Reserve released FOMC statement after the Dec. 16-December 17, 2026 meeting.", "issue_statement"),
                ("Federal Reserve released FOMC statement for its policy meeting ended December 17, 2026.", "issue_statement"),
            )
            for idx, (ttl, exp_action) in enumerate(r19_pos):
                with V3EventStore(tmp_p / f"r19_pos_{idx}.sqlite3", clock=lambda: instant(ts)) as est_p:
                    st_p, evs_p = parse_official_source_body(
                        "fed_press", _rss(ttl, f"pos_{idx}"), received_at=ts, run_id=f"r19-p-{idx}", taxonomy=est_p.taxonomy
                    )
                    self.assertEqual(st_p, "parsed")
                    est_p.ingest_normalized_events(evs_p, record_kind="formal")
                    res_p = resolve_tier_a_events(est_p, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_p["auto_confirmed_count"], 1, ttl)
                    row_p = est_p.load_events_as_of(ts)[0]
                    self.assertEqual(row_p["actual_event_date"], "2026-12-18", ttl)
                    self.assertEqual(row_p["action"], exp_action, ttl)

            def _c19(eid_s, rec_s, span, key_s, end_s):
                return NormalizedEventCandidate(
                    evidence_id=eid_s,
                    source_id="fed_press",
                    source_license="fed_public_official",
                    locator=f"https://www.federalreserve.gov/newsevents/{key_s}_{eid_s}.htm",
                    title="美联储政策日程",
                    summary="官方说明。",
                    source_timezone="America/New_York",
                    published_at=rec_s,
                    received_at=rec_s,
                    raw_time_span=span,
                    event_date="2026-12-23",
                    event_date_end=end_s,
                    date_precision="date_range",
                    subject=f"FOMC_{key_s}",
                    action="meet",
                    object_name="RATE",
                    report_period="2026-12",
                    canonical_key=key_s,
                    impact_sectors=("SW_BANK",),
                    impact_level="medium",
                    is_official_reschedule=False,
                    needs_verification=True,
                    ambiguity_reason=None,
                    run_id=f"r-{eid_s}",
                )

            for key_s, order_pair, exp_end in (
                (
                    "k19_through_08",
                    [
                        _c19("1", "2026-12-18T08:00:00Z", "2026-12-23..2026-12-28", "k19_through_08", "2026-12-28"),
                        _c19("2", "2026-12-18T07:00:00Z", "2026-12-23 through 2026-12-25 (notice extends until 2027-01-02)", "k19_through_08", "2026-12-25"),
                    ],
                    "2026-12-25",
                ),
                (
                    "k19_cross_08",
                    [
                        _c19("1", "2026-12-18T08:00:00Z", "2026-12-23..2026-12-28", "k19_cross_08", "2026-12-28"),
                        _c19("2", "2026-12-18T07:00:00Z", "December 23, 2026 to January 2, 2027", "k19_cross_08", "2027-01-02"),
                    ],
                    "2027-01-02",
                ),
            ):
                vdb = tmp_p / f"v2_{key_s}.sqlite3"
                with V2EventStore(vdb) as v:
                    v.ingest_candidates(order_pair)
                with V3EventStore(tmp_p / f"v3_{key_s}.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as s:
                    s.import_from_v2_event_db(vdb, record_kind="formal")
                    self.assertEqual(s.load_events_as_of("2026-12-18T07:00:00Z")[0]["event_date_end"], exp_end, key_s)
                    self.assertEqual(s.load_events_as_of("2026-12-18T08:00:00Z")[0]["event_date_end"], exp_end, key_s)

    def test_round20_regressions(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            ts = "2026-12-18T19:00:00Z"

            def _rss(title_s: str, suffix: str) -> bytes:
                return (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<rss version="2.0"><channel><title>Fed</title><link>https://www.federalreserve.gov/</link><description>Press</description>'
                    f"<item><title>{title_s}</title>"
                    f"<link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218_{suffix}.htm</link>"
                    "<description>Official release.</description>"
                    f"<pubDate>Fri, 18 Dec 2026 19:00:00 GMT</pubDate></item></channel></rss>"
                ).encode("utf-8")

            r20_neg = (
                "Bank of Korea released the FOMC statement.",
                "The report that the FOMC statement was released is incorrect.",
                'Officials called the report a hoax. "FOMC statement released."',
                'The claim is false. Headline: "FOMC statement was released," it alleged.',
            )
            for idx, ttl in enumerate(r20_neg):
                with V3EventStore(tmp_p / f"r20_neg_{idx}.sqlite3", clock=lambda: instant(ts)) as est_n:
                    st_n, evs_n = parse_official_source_body(
                        "fed_press", _rss(ttl, f"neg_{idx}"), received_at=ts, run_id=f"r20-n-{idx}", taxonomy=est_n.taxonomy
                    )
                    self.assertEqual(st_n, "parsed")
                    est_n.ingest_normalized_events(evs_n, record_kind="formal")
                    res_n = resolve_tier_a_events(est_n, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_n["auto_confirmed_count"], 0, ttl)

            r20_pos = (
                ("Federal Reserve released the FOMC statement alongside ECB policy remarks.", "2026-12-18", "issue_statement"),
                ("While ECB held rates steady, Federal Reserve released the FOMC statement.", "2026-12-18", "issue_statement"),
                ("Federal Reserve released the FOMC statement and did not raise rates.", "2026-12-18", "issue_statement"),
                ("Federal Reserve released the FOMC statement at noon on 2026-12-16 after the meeting on 2026-12-15.", "2026-12-16", "issue_statement"),
                ("Federal Reserve released the FOMC statement at noon on 2026-12-16, after the meeting on 2026-12-15.", "2026-12-16", "issue_statement"),
            )
            for idx, (ttl, exp_date, exp_action) in enumerate(r20_pos):
                with V3EventStore(tmp_p / f"r20_pos_{idx}.sqlite3", clock=lambda: instant(ts)) as est_p:
                    st_p, evs_p = parse_official_source_body(
                        "fed_press", _rss(ttl, f"pos_{idx}"), received_at=ts, run_id=f"r20-p-{idx}", taxonomy=est_p.taxonomy
                    )
                    self.assertEqual(st_p, "parsed")
                    est_p.ingest_normalized_events(evs_p, record_kind="formal")
                    res_p = resolve_tier_a_events(est_p, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_p["auto_confirmed_count"], 1, ttl)
                    row_p = est_p.load_events_as_of(ts)[0]
                    self.assertEqual(row_p["actual_event_date"], exp_date, ttl)
                    self.assertEqual(row_p["action"], exp_action, ttl)

            def _c20(eid_s, rec_s, span, key_s, end_s):
                return NormalizedEventCandidate(
                    evidence_id=eid_s,
                    source_id="fed_press",
                    source_license="fed_public_official",
                    locator=f"https://www.federalreserve.gov/newsevents/{key_s}_{eid_s}.htm",
                    title="美联储政策日程",
                    summary="官方说明。",
                    source_timezone="America/New_York",
                    published_at=rec_s,
                    received_at=rec_s,
                    raw_time_span=span,
                    event_date="2026-12-23",
                    event_date_end=end_s,
                    date_precision="date_range",
                    subject=f"FOMC_{key_s}",
                    action="meet",
                    object_name="RATE",
                    report_period="2026-12",
                    canonical_key=key_s,
                    impact_sectors=("SW_BANK",),
                    impact_level="medium",
                    is_official_reschedule=False,
                    needs_verification=True,
                    ambiguity_reason=None,
                    run_id=f"r-{eid_s}",
                )

            for key_s, order_pair, exp_end in (
                (
                    "k20_cn_08_first",
                    [
                        _c20("1", "2026-12-18T08:00:00Z", "2026-12-23..2026-12-28", "k20_cn_08_first", "2026-12-28"),
                        _c20("2", "2026-12-18T07:00:00Z", "12月23日至1月2日", "k20_cn_08_first", "2027-01-02"),
                    ],
                    "2027-01-02",
                ),
                (
                    "k20_cn_07_first",
                    [
                        _c20("2", "2026-12-18T07:00:00Z", "12月23日至1月2日", "k20_cn_07_first", "2027-01-02"),
                        _c20("1", "2026-12-18T08:00:00Z", "2026-12-23..2026-12-28", "k20_cn_07_first", "2026-12-28"),
                    ],
                    "2027-01-02",
                ),
                (
                    "k20_notice_single",
                    [
                        _c20("1", "2026-12-18T07:00:00Z", "2026-12-23 window (notice extends until 2027-01-02)", "k20_notice_single", "2026-12-25"),
                    ],
                    "2026-12-25",
                ),
                (
                    "k20_notice_mixed",
                    [
                        _c20("1", "2026-12-18T07:00:00Z", "12月23日至12月25日 (2026-12-23, notice extends until 2027-01-02)", "k20_notice_mixed", "2026-12-25"),
                        _c20("2", "2026-12-18T08:00:00Z", "2026-12-23..2026-12-28", "k20_notice_mixed", "2026-12-28"),
                    ],
                    "2026-12-25",
                ),
            ):
                vdb = tmp_p / f"v2_{key_s}.sqlite3"
                with V2EventStore(vdb) as v:
                    v.ingest_candidates(order_pair)
                with V3EventStore(tmp_p / f"v3_{key_s}.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as s:
                    s.import_from_v2_event_db(vdb, record_kind="formal")
                    self.assertEqual(s.load_events_as_of("2026-12-18T07:00:00Z")[0]["event_date_end"], exp_end, key_s)
                    self.assertEqual(s.load_events_as_of("2026-12-18T08:00:00Z")[0]["event_date_end"], exp_end, key_s)

    def test_round21_regressions(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            ts = "2026-12-18T19:00:00Z"

            def _rss(title_s: str, suffix: str) -> bytes:
                return (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<rss version="2.0"><channel><title>Fed</title><link>https://www.federalreserve.gov/</link><description>Press</description>'
                    f"<item><title>{title_s}</title>"
                    f"<link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218_{suffix}.htm</link>"
                    "<description>Official release.</description>"
                    f"<pubDate>Fri, 18 Dec 2026 19:00:00 GMT</pubDate></item></channel></rss>"
                ).encode("utf-8")

            r21_neg = (
                "Bank of Korea, however, released the FOMC statement.",
                "The FOMC statement was released jointly by the Bank of England and the Bank of Korea.",
                '"FOMC statement released." Officials immediately called the report a hoax.',
                'Officials called the report a hoax. Market chatter surged today. "FOMC statement released."',
                'Headline "FOMC statement released" circulated. Officials debunked the claim.',
            )
            for idx, ttl in enumerate(r21_neg):
                with V3EventStore(tmp_p / f"r21_neg_{idx}.sqlite3", clock=lambda: instant(ts)) as est_n:
                    st_n, evs_n = parse_official_source_body(
                        "fed_press", _rss(ttl, f"neg_{idx}"), received_at=ts, run_id=f"r21-n-{idx}", taxonomy=est_n.taxonomy
                    )
                    self.assertEqual(st_n, "parsed")
                    est_n.ingest_normalized_events(evs_n, record_kind="formal")
                    res_n = resolve_tier_a_events(est_n, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_n["auto_confirmed_count"], 0, ttl)

            r21_pos = (
                ("The Federal Reserve released the FOMC statement, while a memo was issued by the ECB.", "2026-12-18", "issue_statement"),
                ("Federal Reserve released the FOMC statement following its meeting (December 16, 2026) on December 17, 2026.", "2026-12-17", "issue_statement"),
                ("Federal Reserve released the FOMC statement following the meeting that ended on December 17, 2026.", "2026-12-18", "issue_statement"),
            )
            for idx, (ttl, exp_date, exp_action) in enumerate(r21_pos):
                with V3EventStore(tmp_p / f"r21_pos_{idx}.sqlite3", clock=lambda: instant(ts)) as est_p:
                    st_p, evs_p = parse_official_source_body(
                        "fed_press", _rss(ttl, f"pos_{idx}"), received_at=ts, run_id=f"r21-p-{idx}", taxonomy=est_p.taxonomy
                    )
                    self.assertEqual(st_p, "parsed")
                    est_p.ingest_normalized_events(evs_p, record_kind="formal")
                    res_p = resolve_tier_a_events(est_p, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_p["auto_confirmed_count"], 1, ttl)
                    row_p = est_p.load_events_as_of(ts)[0]
                    self.assertEqual(row_p["actual_event_date"], exp_date, ttl)
                    self.assertEqual(row_p["action"], exp_action, ttl)

            def _c21(eid_s, rec_s, span, key_s, end_s):
                return NormalizedEventCandidate(
                    evidence_id=eid_s,
                    source_id="fed_press",
                    source_license="fed_public_official",
                    locator=f"https://www.federalreserve.gov/newsevents/{key_s}_{eid_s}.htm",
                    title="美联储政策日程",
                    summary="官方说明。",
                    source_timezone="America/New_York",
                    published_at=rec_s,
                    received_at=rec_s,
                    raw_time_span=span,
                    event_date="2026-12-23",
                    event_date_end=end_s,
                    date_precision="date_range",
                    subject=f"FOMC_{key_s}",
                    action="meet",
                    object_name="RATE",
                    report_period="2026-12",
                    canonical_key=key_s,
                    impact_sectors=("SW_BANK",),
                    impact_level="medium",
                    is_official_reschedule=False,
                    needs_verification=True,
                    ambiguity_reason=None,
                    run_id=f"r-{eid_s}",
                )

            # 1. Adding 08:00 range must NOT turn prior opaque 07:00 replay from Dec 25 into None
            v2_early = tmp_p / "v2_r21_early.sqlite3"
            with V2EventStore(v2_early) as v_early:
                v_early.ingest_candidates([_c21("1", "2026-12-18T07:00:00Z", "2026-12-23 window", "k21_add08", "2026-12-25")])
            with V3EventStore(tmp_p / "v3_r21_before.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as s_bef:
                s_bef.import_from_v2_event_db(v2_early, record_kind="formal")
                self.assertEqual(s_bef.load_events_as_of("2026-12-18T07:00:00Z")[0]["event_date_end"], "2026-12-25")
            with V2EventStore(v2_early) as v_add:
                v_add.ingest_candidates([_c21("2", "2026-12-18T08:00:00Z", "2026-12-23..2026-12-28", "k21_add08", "2026-12-28")])
            with V3EventStore(tmp_p / "v3_r21_after.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as s_aft:
                s_aft.import_from_v2_event_db(v2_early, record_kind="formal")
                self.assertEqual(s_aft.load_events_as_of("2026-12-18T07:00:00Z")[0]["event_date_end"], "2026-12-25")

            # 2. Trailing ISO notice range does not displace preceding event range
            v2_ntc = tmp_p / "v2_r21_notice_iso.sqlite3"
            with V2EventStore(v2_ntc) as v_ntc:
                v_ntc.ingest_candidates([
                    _c21("1", "2026-12-18T07:00:00Z", "December 23–25, 2026 (notice window: 2026-12-23 to 2027-01-02)", "k21_ntc_iso", "2026-12-25"),
                    _c21("2", "2026-12-18T08:00:00Z", "2026-12-23..2026-12-28", "k21_ntc_iso", "2026-12-28"),
                ])
            with V3EventStore(tmp_p / "v3_r21_ntc.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as s_ntc:
                s_ntc.import_from_v2_event_db(v2_ntc, record_kind="formal")
                self.assertEqual(s_ntc.load_events_as_of("2026-12-18T07:00:00Z")[0]["event_date_end"], "2026-12-25")
                self.assertEqual(s_ntc.load_events_as_of("2026-12-18T08:00:00Z")[0]["event_date_end"], "2026-12-25")

            # 3. Invalid raw calendar endpoint ("2026-99-99") in V2 DB is never replayed
            v2_inv = tmp_p / "v2_r21_inv.sqlite3"
            with V2EventStore(v2_inv) as v_inv:
                v_inv.ingest_candidates([_c21("1", "2026-12-18T07:00:00Z", "2026-12-23 window", "k21_inv", "2026-12-25")])
                v_inv.db.execute("UPDATE v2_events SET event_date_end='2026-99-99' WHERE canonical_key='k21_inv'")
                v_inv.db.commit()
            with V3EventStore(tmp_p / "v3_r21_inv.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as s_inv:
                s_inv.import_from_v2_event_db(v2_inv, record_kind="formal")
                self.assertIsNone(s_inv.load_events_as_of("2026-12-18T07:00:00Z")[0]["event_date_end"])

    def test_round22_regressions(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            ts = "2026-12-18T19:00:00Z"

            def _rss(title_s: str, suffix: str) -> bytes:
                return (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<rss version="2.0"><channel><title>Fed</title><link>https://www.federalreserve.gov/</link><description>Press</description>'
                    f"<item><title>{title_s}</title>"
                    f"<link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218_{suffix}.htm</link>"
                    "<description>Official release.</description>"
                    f"<pubDate>Fri, 18 Dec 2026 19:00:00 GMT</pubDate></item></channel></rss>"
                ).encode("utf-8")

            r22_neg = (
                "The Bank of Korea's committee released the FOMC statement.",
                "The FOMC statement was released by the Bank of Korea's board.",
                "The Federal Reserve and the ECB released the FOMC statement.",
                "The FOMC statement was released jointly by the Federal Reserve and the ECB.",
                '"FOMC statement released." Officials denied the report.',
                '"FOMC statement released." The Fed rejected the unfounded claim.',
                '"FOMC statement released." Officials disputed the rumor.',
                '"FOMC statement released." The report is unconfirmed.',
            )
            for idx, ttl in enumerate(r22_neg):
                with V3EventStore(tmp_p / f"r22_neg_{idx}.sqlite3", clock=lambda: instant(ts)) as est_n:
                    st_n, evs_n = parse_official_source_body(
                        "fed_press", _rss(ttl, f"neg_{idx}"), received_at=ts, run_id=f"r22-n-{idx}", taxonomy=est_n.taxonomy
                    )
                    self.assertEqual(st_n, "parsed")
                    est_n.ingest_normalized_events(evs_n, record_kind="formal")
                    res_n = resolve_tier_a_events(est_n, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_n["auto_confirmed_count"], 0, ttl)

            r22_pos = (
                ("The Federal Reserve released the FOMC statement by noon.", "2026-12-18", "issue_statement"),
                ("Federal Reserve released the FOMC statement following its meeting, which took place on December 17, 2026.", "2026-12-18", "issue_statement"),
            )
            for idx, (ttl, exp_date, exp_action) in enumerate(r22_pos):
                with V3EventStore(tmp_p / f"r22_pos_{idx}.sqlite3", clock=lambda: instant(ts)) as est_p:
                    st_p, evs_p = parse_official_source_body(
                        "fed_press", _rss(ttl, f"pos_{idx}"), received_at=ts, run_id=f"r22-p-{idx}", taxonomy=est_p.taxonomy
                    )
                    self.assertEqual(st_p, "parsed")
                    est_p.ingest_normalized_events(evs_p, record_kind="formal")
                    res_p = resolve_tier_a_events(est_p, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_p["auto_confirmed_count"], 1, ttl)
                    row_p = est_p.load_events_as_of(ts)[0]
                    self.assertEqual(row_p["actual_event_date"], exp_date, ttl)
                    self.assertEqual(row_p["action"], exp_action, ttl)

            def _c22(eid_s, rec_s, span, key_s, end_s):
                return NormalizedEventCandidate(
                    evidence_id=eid_s,
                    source_id="fed_press",
                    source_license="fed_public_official",
                    locator=f"https://www.federalreserve.gov/newsevents/{key_s}_{eid_s}.htm",
                    title="美联储政策日程",
                    summary="官方说明。",
                    source_timezone="America/New_York",
                    published_at=rec_s,
                    received_at=rec_s,
                    raw_time_span=span,
                    event_date="2026-12-23",
                    event_date_end=end_s,
                    date_precision="date_range",
                    subject=f"FOMC_{key_s}",
                    action="meet",
                    object_name="RATE",
                    report_period="2026-12",
                    canonical_key=key_s,
                    impact_sectors=("SW_BANK",),
                    impact_level="medium",
                    is_official_reschedule=False,
                    needs_verification=True,
                    ambiguity_reason=None,
                    run_id=f"r-{eid_s}",
                )

            # Chronological opaque V2 ranges keep Dec 25 at 07:00Z; reversed opaque V2 ingest fails closed
            # to None at 07:00Z (never leaking a future 08:00 endpoint because V2 omits per-evidence end)
            for order_k, pair, exp_07 in (
                (
                    "k22_op_07",
                    [
                        _c22("1", "2026-12-18T07:00:00Z", "window A", "k22_op_07", "2026-12-25"),
                        _c22("2", "2026-12-18T08:00:00Z", "window B", "k22_op_07", "2026-12-25"),
                    ],
                    "2026-12-25",
                ),
                (
                    "k22_op_08",
                    [
                        _c22("2", "2026-12-18T08:00:00Z", "window B", "k22_op_08", "2026-12-28"),
                        _c22("1", "2026-12-18T07:00:00Z", "window A", "k22_op_08", "2026-12-25"),
                    ],
                    None,
                ),
            ):
                vdb = tmp_p / f"v2_{order_k}.sqlite3"
                with V2EventStore(vdb) as v:
                    v.ingest_candidates(pair)
                with V3EventStore(tmp_p / f"v3_{order_k}.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as s:
                    s.import_from_v2_event_db(vdb, record_kind="formal")
                    self.assertEqual(s.load_events_as_of("2026-12-18T07:00:00Z")[0]["event_date_end"], exp_07, order_k)
                    self.assertEqual(
                        s.load_events_as_of("2026-12-18T08:00:00Z")[0]["event_date_end"],
                        pair[0].event_date_end,
                        order_k,
                    )

            # Malformed 12月250日 with invalid stored endpoint must never parse Dec 25
            v2_bad_cn = tmp_p / "v2_r22_bad_cn.sqlite3"
            with V2EventStore(v2_bad_cn) as v_bad:
                v_bad.ingest_candidates([_c22("1", "2026-12-18T07:00:00Z", "12月23日至12月250日", "k22_bad_cn", "2026-12-25")])
                v_bad.db.execute("UPDATE v2_events SET event_date_end='2026-99-99' WHERE canonical_key='k22_bad_cn'")
                v_bad.db.commit()
            with V3EventStore(tmp_p / "v3_r22_bad_cn.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as s_bad:
                s_bad.import_from_v2_event_db(v2_bad_cn, record_kind="formal")
                self.assertIsNone(s_bad.load_events_as_of("2026-12-18T07:00:00Z")[0]["event_date_end"])

    def test_round23_regressions(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            ts = "2026-12-18T19:00:00Z"

            def _rss(title_s: str, suffix: str) -> bytes:
                return (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<rss version="2.0"><channel><title>Fed</title><link>https://www.federalreserve.gov/</link><description>Press</description>'
                    f"<item><title>{title_s}</title>"
                    f"<link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218_{suffix}.htm</link>"
                    "<description>Official release.</description>"
                    f"<pubDate>Fri, 18 Dec 2026 19:00:00 GMT</pubDate></item></channel></rss>"
                ).encode("utf-8")

            r23_neg = (
                "The Federal Reserve, together with the ECB, released the FOMC statement.",
                "The FOMC statement was released jointly by the Federal Reserve as well as the ECB.",
                '"FOMC statement released." Officials said it wasn\'t released.',
                '"FOMC statement released." Officials said it wasn\u2019t released.',
            )
            for idx, ttl in enumerate(r23_neg):
                with V3EventStore(tmp_p / f"r23_neg_{idx}.sqlite3", clock=lambda: instant(ts)) as est_n:
                    st_n, evs_n = parse_official_source_body(
                        "fed_press", _rss(ttl, f"neg_{idx}"), received_at=ts, run_id=f"r23-n-{idx}", taxonomy=est_n.taxonomy
                    )
                    self.assertEqual(st_n, "parsed")
                    est_n.ingest_normalized_events(evs_n, record_kind="formal")
                    res_n = resolve_tier_a_events(est_n, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_n["auto_confirmed_count"], 0, ttl)

            r23_pos = (
                ("Federal Reserve released the FOMC statement following its meeting, which had taken place on December 17, 2026.", "2026-12-18", "issue_statement"),
                ("The Federal Reserve released the FOMC statement by late afternoon.", "2026-12-18", "issue_statement"),
            )
            for idx, (ttl, exp_date, exp_action) in enumerate(r23_pos):
                with V3EventStore(tmp_p / f"r23_pos_{idx}.sqlite3", clock=lambda: instant(ts)) as est_p:
                    st_p, evs_p = parse_official_source_body(
                        "fed_press", _rss(ttl, f"pos_{idx}"), received_at=ts, run_id=f"r23-p-{idx}", taxonomy=est_p.taxonomy
                    )
                    self.assertEqual(st_p, "parsed")
                    est_p.ingest_normalized_events(evs_p, record_kind="formal")
                    res_p = resolve_tier_a_events(est_p, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_p["auto_confirmed_count"], 1, ttl)
                    row_p = est_p.load_events_as_of(ts)[0]
                    self.assertEqual(row_p["actual_event_date"], exp_date, ttl)
                    self.assertEqual(row_p["action"], exp_action, ttl)

    def test_round24_regressions(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            ts = "2026-12-18T19:00:00Z"

            def _rss(title_s: str, suffix: str) -> bytes:
                return (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<rss version="2.0"><channel><title>Fed</title><link>https://www.federalreserve.gov/</link><description>Press</description>'
                    f"<item><title>{title_s}</title>"
                    f"<link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218_{suffix}.htm</link>"
                    "<description>Official release.</description>"
                    f"<pubDate>Fri, 18 Dec 2026 19:00:00 GMT</pubDate></item></channel></rss>"
                ).encode("utf-8")

            r24_neg = (
                "The FOMC statement was released by the Federal Reserve, and by the ECB.",
                "The FOMC statement was released by the Federal Reserve, the Bank of Japan, and the ECB.",
                "The FOMC statement was released by the Federal Reserve, the Bank of Japan, and the ECB, and officials published remarks.",
                "The Federal Reserve released the FOMC statement jointly with the ECB.",
                "The Federal Reserve released the FOMC statement in cooperation with the ECB.",
                "The Federal Reserve released the FOMC statement together with the Bank of Japan.",
            )
            for idx, ttl in enumerate(r24_neg):
                with V3EventStore(tmp_p / f"r24_neg_{idx}.sqlite3", clock=lambda: instant(ts)) as est_n:
                    st_n, evs_n = parse_official_source_body(
                        "fed_press", _rss(ttl, f"neg_{idx}"), received_at=ts, run_id=f"r24-n-{idx}", taxonomy=est_n.taxonomy
                    )
                    self.assertEqual(st_n, "parsed")
                    est_n.ingest_normalized_events(evs_n, record_kind="formal")
                    res_n = resolve_tier_a_events(est_n, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_n["auto_confirmed_count"], 0, ttl)

            r24_pos = (
                ("Federal Reserve released the FOMC statement following its meeting, which had already taken place on December 17, 2026.", "2026-12-18", "issue_statement"),
                ("Federal Reserve released the FOMC statement following its meeting, which occurred earlier on December 17, 2026.", "2026-12-18", "issue_statement"),
                ("The Federal Reserve released the FOMC statement by mid-afternoon.", "2026-12-18", "issue_statement"),
                ("The Federal Reserve released the FOMC statement alongside its Summary of Economic Projections.", "2026-12-18", "issue_statement"),
                ("The FOMC statement was released by the Federal Reserve, and by the Board of Governors.", "2026-12-18", "issue_statement"),
            )
            for idx, (ttl, exp_date, exp_action) in enumerate(r24_pos):
                with V3EventStore(tmp_p / f"r24_pos_{idx}.sqlite3", clock=lambda: instant(ts)) as est_p:
                    st_p, evs_p = parse_official_source_body(
                        "fed_press", _rss(ttl, f"pos_{idx}"), received_at=ts, run_id=f"r24-p-{idx}", taxonomy=est_p.taxonomy
                    )
                    self.assertEqual(st_p, "parsed")
                    est_p.ingest_normalized_events(evs_p, record_kind="formal")
                    res_p = resolve_tier_a_events(est_p, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_p["auto_confirmed_count"], 1, ttl)
                    row_p = est_p.load_events_as_of(ts)[0]
                    self.assertEqual(row_p["actual_event_date"], exp_date, ttl)
                    self.assertEqual(row_p["action"], exp_action, ttl)

    def test_round25_regressions(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            ts = "2026-12-18T19:00:00Z"

            def _rss(title_s: str, suffix: str) -> bytes:
                return (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<rss version="2.0"><channel><title>Fed</title><link>https://www.federalreserve.gov/</link><description>Press</description>'
                    f"<item><title>{title_s}</title>"
                    f"<link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218_{suffix}.htm</link>"
                    "<description>Official release.</description>"
                    f"<pubDate>Fri, 18 Dec 2026 19:00:00 GMT</pubDate></item></channel></rss>"
                ).encode("utf-8")

            r25_neg = (
                "The Federal Reserve released the FOMC statement with the ECB as co-issuer.",
                "The Federal Reserve released the FOMC statement in concert with the ECB.",
                "The Federal Reserve and/or the ECB released the FOMC statement.",
                "The FOMC statement was released by the Federal Reserve and/or the ECB.",
                "The Federal Reserve (and the ECB) released the FOMC statement.",
                "The Federal Reserve released the FOMC statement (and the ECB).",
                "The FOMC statement was released by the Federal Reserve (and the ECB).",
                "The Federal Reserve released the FOMC statement together with policymakers from the Bank of Canada.",
                "Policymakers from the Bank of Canada released the FOMC statement.",
                "The Federal Reserve released the FOMC statement alongside the Bank for International Settlements.",
                "The Federal Reserve released the FOMC statement alongside the ECB in a joint briefing.",
                "The Federal Reserve released the FOMC statement jointly with the Monetary Authority of Singapore.",
                "The Monetary Authority of Singapore released the FOMC statement.",
                "The FOMC statement was released by the Monetary Authority of Singapore.",
            )
            for idx, ttl in enumerate(r25_neg):
                with V3EventStore(tmp_p / f"r25_neg_{idx}.sqlite3", clock=lambda: instant(ts)) as est_n:
                    st_n, evs_n = parse_official_source_body(
                        "fed_press", _rss(ttl, f"neg_{idx}"), received_at=ts, run_id=f"r25-n-{idx}", taxonomy=est_n.taxonomy
                    )
                    self.assertEqual(st_n, "parsed")
                    est_n.ingest_normalized_events(evs_n, record_kind="formal")
                    res_n = resolve_tier_a_events(est_n, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_n["auto_confirmed_count"], 0, ttl)

            r25_pos = (
                ("Federal Reserve released the FOMC statement following its meeting, which took place on Thursday, December 17, 2026.", "2026-12-18", "issue_statement"),
                ("Federal Reserve released the FOMC statement following its meeting, which concluded late on December 17, 2026.", "2026-12-18", "issue_statement"),
                ("The Federal Reserve released the FOMC statement by the opening bell.", "2026-12-18", "issue_statement"),
                ("The Federal Reserve released the FOMC statement alongside ECB policy remarks.", "2026-12-18", "issue_statement"),
                ("The Federal Reserve (FOMC) released the FOMC statement.", "2026-12-18", "issue_statement"),
                ("The Federal Reserve Bank of New York released the FOMC statement.", "2026-12-18", "issue_statement"),
            )
            for idx, (ttl, exp_date, exp_action) in enumerate(r25_pos):
                with V3EventStore(tmp_p / f"r25_pos_{idx}.sqlite3", clock=lambda: instant(ts)) as est_p:
                    st_p, evs_p = parse_official_source_body(
                        "fed_press", _rss(ttl, f"pos_{idx}"), received_at=ts, run_id=f"r25-p-{idx}", taxonomy=est_p.taxonomy
                    )
                    self.assertEqual(st_p, "parsed")
                    est_p.ingest_normalized_events(evs_p, record_kind="formal")
                    res_p = resolve_tier_a_events(est_p, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_p["auto_confirmed_count"], 1, ttl)
                    row_p = est_p.load_events_as_of(ts)[0]
                    self.assertEqual(row_p["actual_event_date"], exp_date, ttl)
                    self.assertEqual(row_p["action"], exp_action, ttl)

    def test_round26_regressions(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            ts = "2026-12-18T19:00:00Z"

            def _rss(title_s: str, suffix: str) -> bytes:
                return (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<rss version="2.0"><channel><title>Fed</title><link>https://www.federalreserve.gov/</link><description>Press</description>'
                    f"<item><title>{title_s}</title>"
                    f"<link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218_{suffix}.htm</link>"
                    "<description>Official release.</description>"
                    f"<pubDate>Fri, 18 Dec 2026 19:00:00 GMT</pubDate></item></channel></rss>"
                ).encode("utf-8")

            r26_neg = (
                "Chair Christine Lagarde released the FOMC statement.",
                "The FOMC statement was released by Chair Christine Lagarde.",
                "The Federal Reserve released the FOMC statement in a joint Federal Reserve and European Central Bank press release.",
                "The Federal Reserve released the FOMC statement in a Federal Reserve and European Central Bank press release.",
                "The Federal Reserve released the FOMC statement accompanied by the ECB.",
            )
            for idx, ttl in enumerate(r26_neg):
                with V3EventStore(tmp_p / f"r26_neg_{idx}.sqlite3", clock=lambda: instant(ts)) as est_n:
                    st_n, evs_n = parse_official_source_body(
                        "fed_press", _rss(ttl, f"neg_{idx}"), received_at=ts, run_id=f"r26-n-{idx}", taxonomy=est_n.taxonomy
                    )
                    self.assertEqual(st_n, "parsed")
                    est_n.ingest_normalized_events(evs_n, record_kind="formal")
                    res_n = resolve_tier_a_events(est_n, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_n["auto_confirmed_count"], 0, ttl)

            r26_pos = (
                ("Federal Reserve released the FOMC statement following its meeting, which concluded on the evening of December 17, 2026.", "2026-12-18", "issue_statement"),
                ("Federal Reserve released the FOMC statement following its meeting, which took place December 16 through December 17, 2026.", "2026-12-18", "issue_statement"),
                ("The Federal Reserve released the FOMC statement accompanied by a summary of economic projections.", "2026-12-18", "issue_statement"),
                ("The FOMC statement was released by Chair Powell.", "2026-12-18", "issue_statement"),
                ("The FOMC statement was released by policymakers on Friday.", "2026-12-18", "issue_statement"),
            )
            for idx, (ttl, exp_date, exp_action) in enumerate(r26_pos):
                with V3EventStore(tmp_p / f"r26_pos_{idx}.sqlite3", clock=lambda: instant(ts)) as est_p:
                    st_p, evs_p = parse_official_source_body(
                        "fed_press", _rss(ttl, f"pos_{idx}"), received_at=ts, run_id=f"r26-p-{idx}", taxonomy=est_p.taxonomy
                    )
                    self.assertEqual(st_p, "parsed")
                    est_p.ingest_normalized_events(evs_p, record_kind="formal")
                    res_p = resolve_tier_a_events(est_p, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_p["auto_confirmed_count"], 1, ttl)
                    row_p = est_p.load_events_as_of(ts)[0]
                    self.assertEqual(row_p["actual_event_date"], exp_date, ttl)
                    self.assertEqual(row_p["action"], exp_action, ttl)

    def test_round27_regressions(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            ts = "2026-12-18T19:00:00Z"

            def _rss(title_s: str, suffix: str) -> bytes:
                return (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<rss version="2.0"><channel><title>Fed</title><link>https://www.federalreserve.gov/</link><description>Press</description>'
                    f"<item><title>{title_s}</title>"
                    f"<link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218_{suffix}.htm</link>"
                    "<description>Official release.</description>"
                    f"<pubDate>Fri, 18 Dec 2026 19:00:00 GMT</pubDate></item></channel></rss>"
                ).encode("utf-8")

            r27_neg = (
                "The Federal Reserve released the FOMC statement in a joint press release with the Securities Industry and Financial Markets Association.",
                "The Federal Reserve released the FOMC statement in a joint Federal Reserve and Securities Industry and Financial Markets Association press release.",
                "The FOMC statement was released by the Federal Reserve Bank of New York Alumni Association.",
                "The Federal Reserve Bank of New York Alumni Association released the FOMC statement.",
                "The Federal Reserve released the FOMC statement in a joint press release with Acme Trade Syndicate.",
            )
            for idx, ttl in enumerate(r27_neg):
                with V3EventStore(tmp_p / f"r27_neg_{idx}.sqlite3", clock=lambda: instant(ts)) as est_n:
                    st_n, evs_n = parse_official_source_body(
                        "fed_press", _rss(ttl, f"neg_{idx}"), received_at=ts, run_id=f"r27-n-{idx}", taxonomy=est_n.taxonomy
                    )
                    self.assertEqual(st_n, "parsed")
                    est_n.ingest_normalized_events(evs_n, record_kind="formal")
                    res_n = resolve_tier_a_events(est_n, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_n["auto_confirmed_count"], 0, ttl)

            r27_pos = (
                ("The FOMC statement was released by the Chair of the Federal Open Market Committee.", "2026-12-18", "issue_statement"),
                ("Federal Reserve released the FOMC statement following its meeting, which ran from December 16 to December 17, 2026.", "2026-12-18", "issue_statement"),
                ("The Federal Reserve released the FOMC statement accompanied by a summary of economic projections from the Federal Reserve.", "2026-12-18", "issue_statement"),
                ("The Federal Reserve Bank of New York released the FOMC statement on Friday.", "2026-12-18", "issue_statement"),
            )
            for idx, (ttl, exp_date, exp_action) in enumerate(r27_pos):
                with V3EventStore(tmp_p / f"r27_pos_{idx}.sqlite3", clock=lambda: instant(ts)) as est_p:
                    st_p, evs_p = parse_official_source_body(
                        "fed_press", _rss(ttl, f"pos_{idx}"), received_at=ts, run_id=f"r27-p-{idx}", taxonomy=est_p.taxonomy
                    )
                    self.assertEqual(st_p, "parsed")
                    est_p.ingest_normalized_events(evs_p, record_kind="formal")
                    res_p = resolve_tier_a_events(est_p, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_p["auto_confirmed_count"], 1, ttl)
                    row_p = est_p.load_events_as_of(ts)[0]
                    self.assertEqual(row_p["actual_event_date"], exp_date, ttl)
                    self.assertEqual(row_p["action"], exp_action, ttl)

    def test_round28_regressions(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            ts = "2026-12-18T19:00:00Z"

            def _rss(title_s: str, suffix: str) -> bytes:
                return (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<rss version="2.0"><channel><title>Fed</title><link>https://www.federalreserve.gov/</link><description>Press</description>'
                    f"<item><title>{title_s}</title>"
                    f"<link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218_{suffix}.htm</link>"
                    "<description>Official release.</description>"
                    f"<pubDate>Fri, 18 Dec 2026 19:00:00 GMT</pubDate></item></channel></rss>"
                ).encode("utf-8")

            r28_neg = (
                "The Federal Reserve released the FOMC statement jointly with J.P. Morgan.",
                "The Federal Reserve released the FOMC statement in a joint Federal Reserve &amp; Morgan Stanley press release.",
                "The Federal Reserve released the FOMC statement jointly with Morning Consult.",
                "The Federal Reserve released the FOMC statement with Compass Guidance as a co-issuer.",
            )
            for idx, ttl in enumerate(r28_neg):
                with V3EventStore(tmp_p / f"r28_neg_{idx}.sqlite3", clock=lambda: instant(ts)) as est_n:
                    st_n, evs_n = parse_official_source_body(
                        "fed_press", _rss(ttl, f"neg_{idx}"), received_at=ts, run_id=f"r28-n-{idx}", taxonomy=est_n.taxonomy
                    )
                    self.assertEqual(st_n, "parsed")
                    est_n.ingest_normalized_events(evs_n, record_kind="formal")
                    res_n = resolve_tier_a_events(est_n, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_n["auto_confirmed_count"], 0, ttl)

            r28_pos = (
                ("Federal Reserve released the FOMC statement following its meeting, which ran December 16, 2026 to December 17, 2026.", "2026-12-18", "issue_statement"),
                ("The US central bank released the FOMC statement.", "2026-12-18", "issue_statement"),
                ("The FOMC statement was released by officials from the Federal Reserve Bank of New York.", "2026-12-18", "issue_statement"),
                ("At noon the Federal Reserve released the FOMC statement.", "2026-12-18", "issue_statement"),
            )
            for idx, (ttl, exp_date, exp_action) in enumerate(r28_pos):
                with V3EventStore(tmp_p / f"r28_pos_{idx}.sqlite3", clock=lambda: instant(ts)) as est_p:
                    st_p, evs_p = parse_official_source_body(
                        "fed_press", _rss(ttl, f"pos_{idx}"), received_at=ts, run_id=f"r28-p-{idx}", taxonomy=est_p.taxonomy
                    )
                    self.assertEqual(st_p, "parsed")
                    est_p.ingest_normalized_events(evs_p, record_kind="formal")
                    res_p = resolve_tier_a_events(est_p, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_p["auto_confirmed_count"], 1, ttl)
                    row_p = est_p.load_events_as_of(ts)[0]
                    self.assertEqual(row_p["actual_event_date"], exp_date, ttl)
                    self.assertEqual(row_p["action"], exp_action, ttl)

    def test_round29_regressions(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            ts = "2026-12-18T19:00:00Z"

            def _rss(title_s: str, suffix: str) -> bytes:
                return (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<rss version="2.0"><channel><title>Fed</title><link>https://www.federalreserve.gov/</link><description>Press</description>'
                    f"<item><title>{title_s}</title>"
                    f"<link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218_{suffix}.htm</link>"
                    "<description>Official release.</description>"
                    f"<pubDate>Fri, 18 Dec 2026 19:00:00 GMT</pubDate></item></channel></rss>"
                ).encode("utf-8")

            r29_neg = (
                "The Federal Reserve released the FOMC statement together with BlackRock.",
                "The Federal Reserve released the FOMC statement alongside BlackRock as a co-issuer.",
                "The Federal Reserve released the FOMC statement with the G7 as co-issuer.",
                "The Federal Reserve released the FOMC statement jointly with 2U.",
            )
            for idx, ttl in enumerate(r29_neg):
                with V3EventStore(tmp_p / f"r29_neg_{idx}.sqlite3", clock=lambda: instant(ts)) as est_n:
                    st_n, evs_n = parse_official_source_body(
                        "fed_press", _rss(ttl, f"neg_{idx}"), received_at=ts, run_id=f"r29-n-{idx}", taxonomy=est_n.taxonomy
                    )
                    self.assertEqual(st_n, "parsed")
                    est_n.ingest_normalized_events(evs_n, record_kind="formal")
                    res_n = resolve_tier_a_events(est_n, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_n["auto_confirmed_count"], 0, ttl)

            r29_pos = (
                ("Federal Reserve released the FOMC statement following its meeting, which ran between 2026-12-16 and 2026-12-17.", "2026-12-18", "issue_statement"),
                ("Federal Reserve released the FOMC statement following its meeting, which ran December 16 2026 to December 17 2026.", "2026-12-18", "issue_statement"),
                ("The Federal Reserve released the FOMC statement and denied Treasury involvement.", "2026-12-18", "issue_statement"),
                ("The Federal Reserve released the FOMC statement with no Treasury involvement.", "2026-12-18", "issue_statement"),
                ("The Federal Reserve, not the Treasury, released the FOMC statement.", "2026-12-18", "issue_statement"),
                ("The Federal Reserve released the FOMC statement following a separate Treasury review.", "2026-12-18", "issue_statement"),
                ("The Federal Reserve released the FOMC statement, referring to a separate ECB statement.", "2026-12-18", "issue_statement"),
            )
            for idx, (ttl, exp_date, exp_action) in enumerate(r29_pos):
                with V3EventStore(tmp_p / f"r29_pos_{idx}.sqlite3", clock=lambda: instant(ts)) as est_p:
                    st_p, evs_p = parse_official_source_body(
                        "fed_press", _rss(ttl, f"pos_{idx}"), received_at=ts, run_id=f"r29-p-{idx}", taxonomy=est_p.taxonomy
                    )
                    self.assertEqual(st_p, "parsed")
                    est_p.ingest_normalized_events(evs_p, record_kind="formal")
                    res_p = resolve_tier_a_events(est_p, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_p["auto_confirmed_count"], 1, ttl)
                    row_p = est_p.load_events_as_of(ts)[0]
                    self.assertEqual(row_p["actual_event_date"], exp_date, ttl)
                    self.assertEqual(row_p["action"], exp_action, ttl)
    def test_round30_regressions(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            ts = "2026-12-18T19:00:00Z"

            def _rss(title_s: str, suffix: str) -> bytes:
                return (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<rss version="2.0"><channel><title>Fed</title><link>https://www.federalreserve.gov/</link><description>Press</description>'
                    f"<item><title>{title_s}</title>"
                    f"<link>https://www.federalreserve.gov/newsevents/pressreleases/monetary20261218_{suffix}.htm</link>"
                    "<description>Official release.</description>"
                    f"<pubDate>Fri, 18 Dec 2026 19:00:00 GMT</pubDate></item></channel></rss>"
                ).encode("utf-8")

            r30_neg = (
                "The FOMC statement, not genuine, was released by the Federal Reserve.",
                "The FOMC statement, not ratified, was released by the Federal Reserve.",
                "The FOMC statement, not a genuine release at all, was released by the Federal Reserve.",
                "The Federal Reserve released the FOMC statement (not actually genuine or independently authenticated).",
                "The Federal Reserve released the FOMC statement together with the Treasury after a separate Treasury review.",
                "The Federal Reserve released the FOMC statement with BlackRock (co-issuer).",
                "The Federal Reserve released the FOMC statement with BlackRock as the co-issuer.",
            )
            for idx, ttl in enumerate(r30_neg):
                with V3EventStore(tmp_p / f"r30_neg_{idx}.sqlite3", clock=lambda: instant(ts)) as est_n:
                    st_n, evs_n = parse_official_source_body(
                        "fed_press", _rss(ttl, f"neg_{idx}"), received_at=ts, run_id=f"r30-n-{idx}", taxonomy=est_n.taxonomy
                    )
                    self.assertEqual(st_n, "parsed")
                    est_n.ingest_normalized_events(evs_n, record_kind="formal")
                    res_n = resolve_tier_a_events(est_n, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_n["auto_confirmed_count"], 0, ttl)

            r30_pos = (
                ("On Dec 16, 2026, the Federal Reserve, not the Treasury, released the FOMC statement.", "2026-12-16", "issue_statement"),
                ("On Dec 16, 2026, the Federal Reserve (not the Treasury) released the FOMC statement.", "2026-12-16", "issue_statement"),
                ("The Federal Reserve released the FOMC statement following its meeting, which ran from Dec 16, 2026 through 2026-12-17.", "2026-12-18", "issue_statement"),
                ("The Federal Reserve released the FOMC statement and the FOMC meeting was held on 2026-12-17.", "2026-12-18", "issue_statement"),
                ("Following its 2026-12-16 to 2026-12-17 meeting, the Federal Reserve released the FOMC statement.", "2026-12-18", "issue_statement"),
                ("The FOMC statement was released by the Federal Reserve by 2 p.m. ET.", "2026-12-18", "issue_statement"),
                ("The FOMC statement was released by the Federal Reserve by 14:00 ET.", "2026-12-18", "issue_statement"),
                ("The Federal Reserve Board of Governors released the FOMC statement.", "2026-12-18", "issue_statement"),
            )
            for idx, (ttl, exp_date, exp_action) in enumerate(r30_pos):
                with V3EventStore(tmp_p / f"r30_pos_{idx}.sqlite3", clock=lambda: instant(ts)) as est_p:
                    st_p, evs_p = parse_official_source_body(
                        "fed_press", _rss(ttl, f"pos_{idx}"), received_at=ts, run_id=f"r30-p-{idx}", taxonomy=est_p.taxonomy
                    )
                    self.assertEqual(st_p, "parsed")
                    est_p.ingest_normalized_events(evs_p, record_kind="formal")
                    res_p = resolve_tier_a_events(est_p, trade_date="2026-12-18", as_of_utc=ts)
                    self.assertEqual(res_p["auto_confirmed_count"], 1, ttl)
                    row_p = est_p.load_events_as_of(ts)[0]
                    self.assertEqual(row_p["actual_event_date"], exp_date, ttl)
                    self.assertEqual(row_p["action"], exp_action, ttl)

    def test_v31_cninfo_preserves_entity_name_and_filters_routine_governance_from_block6(self):
        # 1. Company/institution name preserved while stripping 6-digit stock codes (including exchange suffixes & NFKC fullwidth)
        self.assertEqual(extract_cninfo_entity_name("[002371 北方华创] 关于2026年度业绩预告的公告"), "北方华创")
        self.assertEqual(extract_cninfo_entity_name("[600519.SH 贵州茅台] 2026年半年度报告"), "贵州茅台")
        self.assertEqual(extract_cninfo_entity_name("［６００５１９　贵州茅台］ 年度报告"), "贵州茅台")
        self.assertIsNone(extract_cninfo_entity_name("[000001 600519] 仅数字占位"))
        self.assertEqual(
            strip_stock_codes_for_sector_aggregation("[002371 北方华创] 关于选举董事长的公告"),
            "北方华创 - 关于选举董事长的公告",
        )
        # Strictly idempotent under NFKC (f(f(x)) == f(x)) and no duplicate entity prefix
        once = strip_stock_codes_for_sector_aggregation("[002371 北方华创] 关于2026年度业绩预告的公告")
        self.assertEqual(once, "北方华创 - 关于2026年度业绩预告的公告")
        self.assertEqual(strip_stock_codes_for_sector_aggregation(once), once)
        self.assertEqual(
            strip_stock_codes_for_sector_aggregation("[002371 北方华创] 北方华创 - 关于2026年度业绩预告的公告"),
            "北方华创 - 关于2026年度业绩预告的公告",
        )
        self.assertEqual(
            strip_stock_codes_for_sector_aggregation("[000001 600519] 300750 公告"),
            "[相关标的] 公告",
        )
        self.assertEqual(
            strip_stock_codes_for_sector_aggregation("[600519.SH 贵州茅台] 产能扩产项目公告"),
            "贵州茅台 - 产能扩产项目公告",
        )
        # Codex R1 P1-1/P1-2: nested shells stay strictly idempotent & 6+ digit malicious slots never leak
        nested = "[002371 600519] [09988 阿里巴巴] 关于半导体业绩预告的公告"
        nested_once = strip_stock_codes_for_sector_aggregation(nested)
        self.assertEqual(nested_once, "阿里巴巴 - 关于半导体业绩预告的公告")
        self.assertEqual(strip_stock_codes_for_sector_aggregation(nested_once), nested_once)
        self.assertEqual(extract_cninfo_entity_name(nested), "阿里巴巴")
        self.assertEqual(extract_cninfo_entity_name("[002371 １２３４５６北方华创] 公告"), "北方华创")
        self.assertEqual(
            strip_stock_codes_for_sector_aggregation("[002371 １２３４５６北方华创] 公告"),
            "北方华创 - 公告",
        )
        self.assertNotIn("600519", strip_stock_codes_for_sector_aggregation("[002371 ６００５１９３Ｍ] 公告"))
        self.assertNotIn("600519", extract_cninfo_entity_name("[002371 ６００５１９３Ｍ] 公告") or "")
        # Codex R2 edge convergence: >8 nested shells & >32-char entity slot stay idempotent and clean
        deep_nested = "[002371 600519] " * 9 + "[09988 阿里巴巴] 关于业绩预告的公告"
        deep_once = strip_stock_codes_for_sector_aggregation(deep_nested)
        self.assertEqual(deep_once, "阿里巴巴 - 关于业绩预告的公告")
        self.assertEqual(strip_stock_codes_for_sector_aggregation(deep_once), deep_once)
        long_slot = f"[002371 １２３４５６{'北' * 27}] 公告"
        self.assertNotIn("123456", strip_stock_codes_for_sector_aggregation(long_slot))
        self.assertEqual(extract_cninfo_entity_name(long_slot), "北" * 27)

        # 2. Classification: material catalysts vs routine governance, earnings briefings & intermediary compliance filings
        self.assertEqual(classify_cninfo_impact_level("[002371 北方华创] 2026年年度业绩预告"), "medium")
        self.assertEqual(classify_cninfo_impact_level("[002371 北方华创] 2025年年度报告"), "medium")
        # Codex R1 P1-3: annual-report earnings briefing notice MUST NOT be misclassified as full annual report
        self.assertEqual(
            classify_cninfo_impact_level(
                "[002371 北方华创] 关于将于2026年12月25日召开半导体业务2025年年度报告业绩说明会的公告"
            ),
            "low",
        )
        self.assertTrue(
            is_routine_corporate_governance_noise(
                "关于将于2026年12月25日召开半导体业务2025年年度报告业绩说明会的公告"
            )
        )
        self.assertEqual(classify_cninfo_impact_level("[000001 平安银行] 关于筹划重大资产重组停牌的公告"), "medium")
        self.assertEqual(classify_cninfo_impact_level("[002371 北方华创] 关于收到证监会立案告知书的公告"), "medium")
        self.assertEqual(classify_cninfo_impact_level("[002528 英飞拓] 深圳英飞拓科技股份有限公司重整计划(草案)"), "medium")
        self.assertEqual(classify_cninfo_impact_level("[002371 北方华创] 投资者关系活动记录表"), "low")
        self.assertEqual(classify_cninfo_impact_level("[002371 北方华创] 投资者活动关系记录表"), "low")
        self.assertEqual(
            classify_cninfo_impact_level("[601688 华泰证券] 关于选举董事长、董事会专门委员会委员及聘任高级管理人员的公告"),
            "low",
        )
        self.assertEqual(
            classify_cninfo_impact_level("[002371 北方华创] 关于第四期股权激励计划第二个归属期归属结果暨股份上市的公告"),
            "low",
        )
        self.assertEqual(
            classify_cninfo_impact_level("[688066 航天宏图] 向不特定对象发行可转换公司债券第十七次临时受托管理事务报告"),
            "low",
        )
        self.assertEqual(
            classify_cninfo_impact_level(
                "[600999 招商证券] 招商证券关于使用募集资金向特定对象发行募投项目置换的核查意见"
            ),
            "low",
        )
        self.assertFalse(is_material_corporate_event_title("关于召开2026年第三次临时股东会的通知"))
        self.assertTrue(is_routine_corporate_governance_noise("关于召开2026年第三次临时股东会的通知"))
        self.assertFalse(is_routine_corporate_governance_noise("关于召开临时股东大会审议重大资产重组的通知"))
        self.assertTrue(is_material_corporate_event_title("关于召开临时股东大会审议重大资产重组的通知"))

        # 3. End-to-end CNINFO parse + ingest preserves entity name & subject, keeps exact_4tuple=False,
        #    persists low-impact routine items in DB (for future V4 virtual tracking), and filters Block 6 cleanly
        cal = build_builtin_v3_calendar()
        ts = "2026-12-23T08:00:00Z"
        cn_payload = json.dumps(
            {
                "announcements": [
                    {
                        "secCode": "002371",
                        "secName": "北方华创",
                        "announcementTitle": "关于将于2026年12月25日发布2026年度业绩预告及半导体扩产进展的公告",
                        "announcementTime": 1797984000000,
                        "adjunctUrl": "finalpage/2026-12-23/mat1.PDF",
                    },
                    {
                        "secCode": "601688",
                        "secName": "华泰证券",
                        "announcementTitle": "关于将于2026年12月25日选举董事长、董事会专门委员会委员及聘任高级管理人员的公告",
                        "announcementTime": 1797984000000,
                        "adjunctUrl": "finalpage/2026-12-23/gov1.PDF",
                    },
                    {
                        "secCode": "002050",
                        "secName": "三花智控",
                        "announcementTitle": "2026年12月25日投资者关系活动记录表（含新能源半导体调研）",
                        "announcementTime": 1797984000000,
                        "adjunctUrl": "finalpage/2026-12-23/ir1.PDF",
                    },
                    {
                        "secCode": "002371",
                        "secName": "600519",
                        "announcementTitle": "[09988 阿里巴巴] 关于2026年12月25日半导体业务2025年年度报告业绩说明会的公告",
                        "announcementTime": 1797984000000,
                        "adjunctUrl": "finalpage/2026-12-23/nested_briefing.PDF",
                    },
                ]
            },
            ensure_ascii=False,
        ).encode("utf-8")

        with tempfile.TemporaryDirectory() as tmp:
            with V3EventStore(Path(tmp) / "v3_events.sqlite3", clock=lambda: instant(ts)) as est:
                st, evs = parse_official_source_body(
                    "cninfo_disclosure", cn_payload, received_at=ts, run_id="r-v31-cn", taxonomy=est.taxonomy
                )
                self.assertEqual(st, "parsed")
                self.assertEqual(len(evs), 4)
                by_subj = {e["subject"]: e for e in evs}
                self.assertEqual(set(by_subj.keys()), {"北方华创", "华泰证券", "三花智控", "阿里巴巴"})
                for subj, ev in by_subj.items():
                    self.assertTrue(ev["title"].startswith(f"{subj} - "), ev["title"])
                    self.assertFalse(ev["exact_4tuple"])
                    for code in ("002371", "601688", "002050", "600519", "09988"):
                        self.assertNotIn(code, ev["title"])
                        self.assertNotIn(code, ev["summary"])
                self.assertEqual(by_subj["北方华创"]["impact_level"], "medium")
                self.assertEqual(by_subj["华泰证券"]["impact_level"], "low")
                self.assertEqual(by_subj["三花智控"]["impact_level"], "low")
                self.assertEqual(by_subj["阿里巴巴"]["impact_level"], "low")

                # Also seed pre-V3.1 legacy DB rows marked `medium`:
                # (a) pure CNINFO routine intermediary filing without company prefix
                legacy_trustee = normalize_to_v3_event(
                    source_id="cninfo_disclosure",
                    source_tier="tier_a_official",
                    source_license="cninfo_public_disclosure",
                    locator="https://www.cninfo.com.cn/new/disclosure/detail?digest=legacytrustee0001",
                    title="航天宏图信息技术股份有限公司向不特定对象发行可转换公司债券第十七次临时受托管理事务报告",
                    summary="可转债临时受托管理事务报告",
                    published_at=ts,
                    received_at=ts,
                    run_id="r-legacy-1",
                    raw_time_span="2026-12-25",
                    event_date="2026-12-25",
                    date_precision="exact_day",
                    impact_sectors=("SW_DEFENSE",),
                    impact_level="medium",
                    taxonomy=est.taxonomy,
                )
                # (b) pure CNINFO routine board election wrongly marked medium before V3.1
                legacy_board = normalize_to_v3_event(
                    source_id="cninfo_disclosure",
                    source_tier="tier_a_official",
                    source_license="cninfo_public_disclosure",
                    locator="https://www.cninfo.com.cn/new/disclosure/detail?digest=legacyboard00001",
                    title="关于选举董事长、董事会专门委员会委员及聘任高级管理人员、证券事务代表、内部审计负责人的公告",
                    summary="常规董事会选举与高管聘任",
                    published_at=ts,
                    received_at=ts,
                    run_id="r-legacy-2",
                    raw_time_span="2026-12-25",
                    event_date="2026-12-25",
                    date_precision="exact_day",
                    impact_sectors=("SW_NON_BANK_FIN",),
                    impact_level="medium",
                    taxonomy=est.taxonomy,
                )
                # (c) Tier B fast news reporting routine governance noise
                fast_noise = normalize_to_v3_event(
                    source_id="sina_7x24_finance",
                    source_tier="tier_b_fast_news",
                    source_license="sina_finance_public_feed",
                    locator="https://zhibo.sina.com.cn/api/zhibo/feed?id=v31-noise",
                    title="某上市公司将于2026-12-25召开临时股东会并选举董事长",
                    summary="快讯转载常规治理事项",
                    published_at=ts,
                    received_at=ts,
                    run_id="r-fast-1",
                    raw_time_span="2026-12-25",
                    event_date="2026-12-25",
                    date_precision="exact_day",
                    impact_sectors=("SW_NON_BANK_FIN",),
                    impact_level="medium",
                    taxonomy=est.taxonomy,
                )
                # (d) High-impact macro event (must ALWAYS stay in Block 6)
                macro_ev = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/monetary20261225a.htm",
                    title="美联储将于2026年12月25日召开货币政策评估会议",
                    summary="官方政策安排",
                    published_at=ts,
                    received_at=ts,
                    run_id="r-fed-1",
                    raw_time_span="2026-12-25",
                    event_date="2026-12-25",
                    date_precision="exact_day",
                    impact_sectors=(),
                    impact_level="high",
                    taxonomy=est.taxonomy,
                )
                est.ingest_normalized_events([*evs, legacy_trustee, legacy_board, fast_noise, macro_ev], record_kind="formal")

                # All 8 events remain stored in v3_events.sqlite3 (routine ones kept for future V4 tracking; nested shell ingested cleanly without evidence_digest_mismatch)
                all_stored = est.load_events_as_of(ts, record_kind="formal", active_only=True)
                self.assertEqual(len(all_stored), 8)

                # Block 6 selects ONLY the high-impact macro event + Northern Huachuang material earnings/capacity event
                b6 = select_block6_upcoming_events(est, "2026-12-23", cal, as_of_utc=ts, record_kind="formal")
                b6_titles = [item["title"] for item in b6]
                self.assertEqual(len(b6), 2, b6_titles)
                self.assertTrue(any("美联储" in t for t in b6_titles))
                self.assertTrue(any(t.startswith("北方华创 - ") and "业绩预告" in t for t in b6_titles))
                self.assertFalse(
                    any(
                        k in t
                        for t in b6_titles
                        for k in ("选举董事长", "投资者关系", "受托管理事务报告", "业绩说明会")
                    )
                )

                # Tier A auto-confirm MUST NOT auto-confirm CNINFO even with subject populated (exact_4tuple=False)
                ta_res = resolve_tier_a_events(est, trade_date="2026-12-25", as_of_utc="2026-12-25T08:00:00Z", record_kind="formal")
                self.assertEqual(ta_res["auto_confirmed_count"], 0)

            # 4. Empty Block 6 is cleanly allowed when ONLY routine corporate governance announcements exist
            with V3EventStore(Path(tmp) / "v3_events_empty_b6.sqlite3", clock=lambda: instant(ts)) as est_empty:
                only_noise = normalize_to_v3_event(
                    source_id="cninfo_disclosure",
                    source_tier="tier_a_official",
                    source_license="cninfo_public_disclosure",
                    locator="https://www.cninfo.com.cn/new/disclosure/detail?digest=onlynoise000001",
                    title="[601688 华泰证券] 关于选举董事长及聘任高级管理人员的公告",
                    summary="常规治理公告",
                    published_at=ts,
                    received_at=ts,
                    run_id="r-only-noise",
                    raw_time_span="2026-12-25",
                    event_date="2026-12-25",
                    date_precision="exact_day",
                    impact_sectors=("SW_NON_BANK_FIN",),
                    impact_level="medium",
                    taxonomy=est_empty.taxonomy,
                )
                est_empty.ingest_normalized_events([only_noise], record_kind="formal")
                b6_empty = select_block6_upcoming_events(
                    est_empty, "2026-12-23", cal, as_of_utc=ts, record_kind="formal"
                )
                self.assertEqual(b6_empty, [])
