"""Offline tests for V2 Stage 2 dual-timeline event store, reminders, lifecycle, and cold archive."""

from contextlib import redirect_stdout
from datetime import date, timedelta
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest

from market_intelligence import research, v2_event_cli, v2_event_ingest
from market_intelligence.models import Invalid, digest
from market_intelligence.multi_source_news import MultiSourceNewsStore, SourcedNewsItem
from market_intelligence.v2_event_store import TradingCalendar, V2EventStore

ROOT = Path(__file__).resolve().parents[2]


def _weekday_calendar(start_iso: str, end_iso: str) -> TradingCalendar:
    cur = date.fromisoformat(start_iso)
    end = date.fromisoformat(end_iso)
    days = []
    while cur <= end:
        if cur.weekday() < 5:
            days.append(cur.isoformat())
        cur += timedelta(days=1)
    return TradingCalendar(start_date=start_iso, end_date=end_iso, trading_days=frozenset(days))


class V2EventsTest(unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.temp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self.temp.name).resolve()
        self.db_path = self.tmp_dir / "v2_events.sqlite3"
        self.cal_dec = _weekday_calendar("2026-12-01", "2026-12-31")

    def tearDown(self):
        self.temp.cleanup()
        super().tearDown()

    def test_cross_timezone_midnight_relative_date_and_year_rollover(self):
        # US Eastern 2026-12-07T23:30:00-05:00 equals Beijing 2026-12-08T12:30:00+08:00.
        # "tomorrow" must resolve relative to US Eastern publish date (2026-12-07 -> 2026-12-08).
        timing_us = v2_event_ingest.extract_event_timing(
            "Policy committee briefing will be released tomorrow.",
            published_at="2026-12-07T23:30:00-05:00",
            source_timezone="America/New_York",
        )
        self.assertEqual(timing_us.date_precision, "exact_day")
        self.assertEqual(timing_us.event_date, "2026-12-08")
        self.assertFalse(timing_us.needs_verification)

        # Year rollover for "1月5日" announced in December
        timing_roll = v2_event_ingest.extract_event_timing(
            "某产业链峰会将于1月5日举办",
            published_at="2026-12-15T09:00:00+08:00",
            source_timezone="Asia/Shanghai",
        )
        self.assertEqual(timing_roll.date_precision, "exact_day")
        self.assertEqual(timing_roll.event_date, "2027-01-05")

        # Multiple distinct explicit dates stay unresolved to avoid guessing
        timing_multi = v2_event_ingest.extract_event_timing(
            "会议原定2026年12月18日或2026年12月22日举行",
            published_at="2026-12-07T09:00:00+08:00",
            source_timezone="Asia/Shanghai",
        )
        self.assertEqual(timing_multi.date_precision, "unresolved")
        self.assertIsNone(timing_multi.event_date)
        self.assertTrue(timing_multi.needs_verification)
        self.assertEqual(timing_multi.ambiguity_reason, "multiple_explicit_dates")

    def test_fuzzy_dates_and_missing_received_at_guards(self):
        payload = {
            "run_id": "run-fuzzy",
            "events": [
                {
                    "source_id": "cninfo_disclosure",
                    "source_license": "public_disclosure",
                    "locator": "https://static.cninfo.com.cn/finalpage/2026-12-07/a.pdf",
                    "title": "商业航天产业大会将于本月中下旬召开",
                    "published_at": "2026-12-07T08:00:00+08:00",
                    "received_at": "2026-12-07T16:10:00+08:00",
                    "subject": "航天峰会",
                    "action": "召开",
                    "object_name": "商业航天",
                    "report_period": "2026Q4",
                },
                {
                    "source_id": "cninfo_disclosure",
                    "source_license": "public_disclosure",
                    "locator": "https://static.cninfo.com.cn/finalpage/2026-12-07/b.pdf",
                    "title": "某重点项目年底前完成验收",
                    "published_at": "2026-12-07T09:00:00+08:00",
                    "received_at": "2026-12-07T16:10:00+08:00",
                    "subject": "重点项目",
                    "action": "验收",
                    "object_name": "电网设备",
                    "report_period": "2026",
                },
                {
                    "source_id": "fed_press",
                    "source_license": "public_feed",
                    "locator": "https://www.federalreserve.gov/newsevents/pressreleases/monetary20261207a.htm",
                    "title": "Statement on liquidity operations without schedule date",
                    "published_at": "2026-12-07T10:00:00-05:00",
                    "received_at": "2026-12-07T15:15:00Z",
                    "subject": "Fed",
                    "action": "statement",
                    "object_name": "liquidity",
                    "report_period": "2026-12",
                },
            ],
        }
        cands = v2_event_ingest.parse_events_json(json.dumps(payload))
        self.assertEqual([c.date_precision for c in cands], ["date_range", "deadline", "unresolved"])
        self.assertTrue(all(c.event_date is None for c in cands))
        self.assertTrue(all(c.needs_verification for c in cands))

        with V2EventStore(self.db_path) as store_db:
            store_db.ingest_candidates(cands)
            due = store_db.query_due_reminders("2026-12-07", self.cal_dec)
            self.assertEqual(due["due_reminders"], [])
            self.assertEqual(len(due["needs_verification"]), 3)

        # Missing received_at or published_at > received_at rejected
        bad_missing_rec = {
            "events": [
                {
                    "source_id": "cninfo_disclosure",
                    "source_license": "public",
                    "locator": "https://static.cninfo.com.cn/finalpage/2026-12-07/x.pdf",
                    "title": "2026年12月20日发射",
                    "published_at": "2026-12-07T08:00:00+08:00",
                }
            ]
        }
        with self.assertRaises(Invalid):
            v2_event_ingest.parse_events_json(json.dumps(bad_missing_rec))

        bad_future_pub = {
            "events": [
                {
                    "source_id": "cninfo_disclosure",
                    "source_license": "public",
                    "locator": "https://static.cninfo.com.cn/finalpage/2026-12-07/y.pdf",
                    "title": "2026年12月20日发射",
                    "published_at": "2026-12-08T08:00:00+08:00",
                    "received_at": "2026-12-07T08:00:00+08:00",
                }
            ]
        }
        with self.assertRaises(Invalid):
            v2_event_ingest.parse_events_json(json.dumps(bad_future_pub))

        # Explicit fuzzy text cannot pretend to be exact_day
        with self.assertRaises(Invalid):
            v2_event_ingest.extract_event_timing(
                "本月中下旬",
                published_at="2026-12-07T08:00:00+08:00",
                source_timezone="Asia/Shanghai",
                explicit_date_precision="exact_day",
                explicit_raw_time_span="本月中下旬",
                explicit_event_date="2026-12-20",
            )

    def test_reprint_dedup_conflict_vs_official_reschedule(self):
        base_fields = {
            "source_license": "public_feed",
            "published_at": "2026-12-07T08:00:00+08:00",
            "received_at": "2026-12-07T08:15:00+08:00",
            "subject": "某航天机构",
            "action": "火箭首飞",
            "object_name": "商业航天",
            "report_period": "2026-12",
        }
        reprints = [
            {
                **base_fields,
                "source_id": "cninfo_disclosure",
                "locator": "https://static.cninfo.com.cn/finalpage/2026-12-07/r1.pdf",
                "title": "某里程碑性火箭将于2026年12月20日升空（利好航空航天）",
            },
            {
                **base_fields,
                "source_id": "hkex_news",
                "locator": "https://www.hkex.com.hk/news/20261207_r2.htm",
                "title": "转载：商业航天火箭拟于2026年12月20日发射",
            },
            {
                **base_fields,
                "source_id": "fed_press",
                "locator": "https://www.federalreserve.gov/newsevents/pressreleases/r3.htm",
                "title": "Follow-up reprint noting December 20, 2026 launch window",
                "impact_sectors": ["商业航天"],
            },
        ]
        cands = v2_event_ingest.parse_events_json(json.dumps(reprints))
        with V2EventStore(self.db_path) as store_db:
            res = store_db.ingest_candidates(cands)
            self.assertEqual(res["created_events"], 1)
            self.assertEqual(res["merged_evidence"], 2)
            active = store_db.list_active_events()
            self.assertEqual(len(active), 1)
            self.assertEqual(active[0]["evidence_count"], 3)
            self.assertIn("SW_DEFENSE", active[0]["impact_sectors"])
            ev_id = active[0]["event_id"]

            # Acknowledge r1 on 12-07
            due_1 = store_db.query_due_reminders("2026-12-07", self.cal_dec)
            self.assertEqual(len(due_1["due_reminders"]), 1)
            store_db.ack_reminder(ev_id, 1, "2026-12-07", "run-1207")

            # Unofficial conflicting date suspends reminder and resonance
            conflict_cand = v2_event_ingest.parse_events_json(
                json.dumps([
                    {
                        **base_fields,
                        "source_id": "nvidia_ir",
                        "locator": "https://nvidianews.nvidia.com/r4.htm",
                        "title": "Rumor suggests launch moved to 2026年12月25日",
                        "received_at": "2026-12-08T08:15:00+08:00",
                    }
                ])
            )
            res_conf = store_db.ingest_candidates(conflict_cand)
            self.assertEqual(res_conf["conflicts_flagged"], 1)
            ev_after_conf = store_db.list_active_events()[0]
            self.assertTrue(ev_after_conf["has_conflict"])
            self.assertFalse(ev_after_conf["resonance_eligible"])
            self.assertEqual(ev_after_conf["evidence_count"], 4)
            due_conf = store_db.query_due_reminders("2026-12-10", self.cal_dec)
            self.assertEqual(due_conf["due_reminders"], [])
            self.assertEqual(len(due_conf["needs_verification"]), 1)

            # Official reschedule resolves conflict, bumps revision, and invalidates prior revision acks
            resched_cand = v2_event_ingest.parse_events_json(
                json.dumps([
                    {
                        **base_fields,
                        "source_id": "cninfo_disclosure",
                        "locator": "https://static.cninfo.com.cn/finalpage/2026-12-09/official.pdf",
                        "title": "官方公告：火箭发射调整至2026年12月22日",
                        "received_at": "2026-12-09T09:00:00+08:00",
                        "is_official_reschedule": True,
                    }
                ])
            )
            res_rs = store_db.ingest_candidates(resched_cand)
            self.assertEqual(res_rs["rescheduled_count"], 1)
            ev_rs = store_db.list_active_events()[0]
            self.assertEqual(ev_rs["status"], "rescheduled")
            self.assertEqual(ev_rs["event_date"], "2026-12-22")
            self.assertFalse(ev_rs["has_conflict"])
            self.assertTrue(ev_rs["resonance_eligible"])
            # New revision has no prior acks so 2026-12-09 can immediately broadcast without stale r1 block
            due_rs = store_db.query_due_reminders("2026-12-09", self.cal_dec)
            self.assertEqual(len(due_rs["due_reminders"]), 1)
            self.assertEqual(due_rs["due_reminders"][0]["revision"], ev_rs["revision"])

    def test_3day_cooldown_weekend_defer_fallback_dedup_and_overdue_catchup(self):
        cand = v2_event_ingest.parse_events_json(
            json.dumps([
                {
                    "source_id": "cninfo_disclosure",
                    "source_license": "public_disclosure",
                    "locator": "https://static.cninfo.com.cn/finalpage/2026-12-07/launch.pdf",
                    "title": "商业航天里程碑火箭拟于2026年12月20日发射",
                    "published_at": "2026-12-07T08:00:00+08:00",
                    "received_at": "2026-12-07T08:10:00+08:00",
                    "subject": "航天局",
                    "action": "发射",
                    "object_name": "商业航天",
                    "report_period": "2026-12",
                }
            ])
        )
        with V2EventStore(self.db_path) as store_db:
            ev_id = store_db.ingest_candidates(cand)["touched_event_ids"][0]

            # Read-only due does NOT consume reminder
            d1 = store_db.query_due_reminders("2026-12-07", self.cal_dec)
            d2 = store_db.query_due_reminders("2026-12-07", self.cal_dec)
            self.assertEqual(len(d1["due_reminders"]), 1)
            self.assertEqual(len(d2["due_reminders"]), 1)

            ack1 = store_db.ack_reminder(ev_id, 1, "2026-12-07", "run-1207")
            self.assertEqual(ack1["status"], "ACKED")
            ack1_dup = store_db.ack_reminder(ev_id, 1, "2026-12-07", "run-1207-retry")
            self.assertEqual(ack1_dup["status"], "IDEMPOTENT_SKIP")

            # Cooldown: +1 (12-08) and +2 (12-09) silent; +3 (12-10) fires
            self.assertEqual(store_db.query_due_reminders("2026-12-08", self.cal_dec)["due_reminders"], [])
            self.assertEqual(store_db.query_due_reminders("2026-12-09", self.cal_dec)["due_reminders"], [])
            d_10 = store_db.query_due_reminders("2026-12-10", self.cal_dec)
            self.assertEqual(len(d_10["due_reminders"]), 1)
            self.assertIn("cooldown_3d", d_10["due_reminders"][0]["trigger_reasons"])

            # Weekend defer: ack on 2026-12-10 -> +3 days is 2026-12-13 (Sunday); deferred to Monday 2026-12-14 once
            store_db.ack_reminder(ev_id, 1, "2026-12-10", "run-1210")
            self.assertEqual(store_db.query_due_reminders("2026-12-13", self.cal_dec)["due_reminders"], [])
            d_14 = store_db.query_due_reminders("2026-12-14", self.cal_dec)
            self.assertEqual(len(d_14["due_reminders"]), 1)

            # Fallback overlap dedup: ack on 2026-12-15 -> +3 days is 2026-12-18 (Friday),
            # which is ALSO last trading day before Sunday 2026-12-20! Must emit single item with both reasons.
            store_db.ack_reminder(ev_id, 1, "2026-12-15", "run-1215")
            d_18 = store_db.query_due_reminders("2026-12-18", self.cal_dec)
            self.assertEqual(len(d_18["due_reminders"]), 1)
            self.assertEqual(
                set(d_18["due_reminders"][0]["trigger_reasons"]),
                {"cooldown_3d", "last_trading_day_fallback"},
            )

            # Overdue catchup: querying after 2026-12-20 (on 12-22) must never back-emit countdown reminder
            d_22 = store_db.query_due_reminders("2026-12-22", self.cal_dec)
            self.assertEqual(d_22["due_reminders"], [])
            self.assertEqual(len(d_22["overdue_pending_lifecycle"]), 1)

    def test_day5_vs_day6_expiration_and_calendar_gap_suspension(self):
        # Event date is Tuesday 2026-12-08.
        # Trading days strictly after 12-08: 12-09 (1), 12-10 (2), 12-11 (3), 12-14 (4), 12-15 (5), 12-16 (6).
        cand = v2_event_ingest.parse_events_json(
            json.dumps([
                {
                    "source_id": "cninfo_disclosure",
                    "source_license": "public_disclosure",
                    "locator": "https://static.cninfo.com.cn/finalpage/2026-12-07/ev08.pdf",
                    "title": "行业审查会将于2026年12月8日举行",
                    "published_at": "2026-12-07T08:00:00+08:00",
                    "received_at": "2026-12-07T08:05:00+08:00",
                    "subject": "监管机构",
                    "action": "审查会",
                    "object_name": "银行",
                    "report_period": "2026-12",
                }
            ])
        )
        with V2EventStore(self.db_path) as store_db:
            ev_id = store_db.ingest_candidates(cand)["touched_event_ids"][0]
            # On day 5 (2026-12-15): moves to awaiting_verification, NOT expired
            l5 = store_db.advance_lifecycle("2026-12-15", self.cal_dec)
            self.assertEqual(l5["expired_unverified"], [])
            ev5 = store_db.list_active_events()[0]
            self.assertEqual(ev5["status"], "awaiting_verification")
            self.assertTrue(ev5["is_active"])

            # With an incomplete calendar (ends at 12-14), advancing at 12-16 suspends in calendar_gaps
            short_cal = _weekday_calendar("2026-12-01", "2026-12-14")
            l_gap = store_db.advance_lifecycle("2026-12-16", short_cal)
            self.assertEqual(l_gap["expired_unverified"], [])
            self.assertEqual(len(l_gap["calendar_gaps"]), 1)

            # With full calendar on trading day 6 (2026-12-16): expires and exits active list
            l6 = store_db.advance_lifecycle("2026-12-16", self.cal_dec)
            self.assertEqual(l6["expired_unverified"], [ev_id])
            self.assertEqual(store_db.list_active_events(), [])

    def test_low_impact_pruning_cold_archive_and_point_in_time_replay(self):
        c1 = v2_event_ingest.parse_events_json(
            json.dumps([
                {
                    "source_id": "cninfo_disclosure",
                    "source_license": "public_disclosure",
                    "locator": "https://static.cninfo.com.cn/finalpage/2026-12-07/p1.pdf",
                    "title": "某技术论坛拟于2026年12月12日召开（计算机）",
                    "published_at": "2026-12-07T08:00:00+08:00",
                    "received_at": "2026-12-07T08:15:00Z",
                    "subject": "技术协会",
                    "action": "举办论坛",
                    "object_name": "软件",
                    "report_period": "2026-12",
                }
            ])
        )
        with V2EventStore(self.db_path) as store_db:
            ev_id = store_db.ingest_candidates(c1)["touched_event_ids"][0]
            store_db.mark_event_referenced(ev_id, "run-hist-2026-12-08")

            # Later official reschedule at 2026-12-10T08:00:00Z
            c2 = v2_event_ingest.parse_events_json(
                json.dumps([
                    {
                        "source_id": "cninfo_disclosure",
                        "source_license": "public_disclosure",
                        "locator": "https://static.cninfo.com.cn/finalpage/2026-12-10/p2.pdf",
                        "title": "技术论坛官方改期至2026年12月18日召开",
                        "published_at": "2026-12-10T07:30:00Z",
                        "received_at": "2026-12-10T08:00:00Z",
                        "subject": "技术协会",
                        "action": "举办论坛",
                        "object_name": "软件",
                        "report_period": "2026-12",
                        "is_official_reschedule": True,
                    }
                ])
            )
            store_db.ingest_candidates(c2)

            # Point-in-time replay as of 2026-12-08T12:00:00Z must NOT leak 2026-12-10 revision
            snap_t1 = store_db.load_events_as_of("2026-12-08T12:00:00Z")
            self.assertEqual(len(snap_t1), 1)
            self.assertEqual(snap_t1[0]["effective_event_date"], "2026-12-12")
            self.assertEqual(snap_t1[0]["evidence_count_as_of"], 1)

            # Resolve as low-impact confirmed -> exits active pool & preserved in cold archive
            res_low = store_db.resolve_event(
                ev_id,
                final_status="confirmed",
                impact_level="low",
                note="no sector abnormal impact",
                effective_at="2026-12-19T10:00:00Z",
            )
            self.assertFalse(res_low["is_active"])
            self.assertTrue(res_low["cold_archived"])
            self.assertEqual(store_db.list_active_events(), [])

            archived = store_db.lookup_archive(run_id="run-hist-2026-12-08")
            self.assertEqual(len(archived), 1)
            self.assertEqual(archived[0]["event_id"], ev_id)
            self.assertEqual(archived[0]["final_status"], "confirmed")
            self.assertEqual(len(archived[0]["evidence_fingerprints"]), 2)
            self.assertIn("public_disclosure", archived[0]["source_licenses"])

    def test_v1_four_source_bridge_readonly_cli_checkout_guard_and_v1_isolation(self):
        # Checkout guard
        with self.assertRaises(Invalid):
            V2EventStore(ROOT / "bad_v2_events.sqlite3")

        # Populate external V1 MultiSourceNewsStore with 4 stable sources
        v1_db_path = self.tmp_dir / "v1_news.sqlite3"
        items = [
            SourcedNewsItem(
                "cninfo_disclosure",
                "a_share_disclosure",
                "A",
                "https://static.cninfo.com.cn/finalpage/2026-12-07/cn1.pdf",
                "[300750 宁德时代] 新电池项目拟于2026年12月20日投产",
                "2026-12-07T08:00:00Z",
                "2026-12-07T08:30:00Z",
                "live_observation",
                digest(b"p1"),
            ),
            SourcedNewsItem(
                "fed_press",
                "macro",
                "A",
                "https://www.federalreserve.gov/newsevents/pressreleases/f1.htm",
                "Federal Reserve scheduled briefing tomorrow",
                "2026-12-07T23:45:00-05:00",
                "2026-12-08T05:00:00Z",
                "live_observation",
                digest(b"p2"),
            ),
            SourcedNewsItem(
                "hkex_news",
                "hk_connect",
                "A",
                "https://www.hkex.com.hk/news/20261207_h1.htm",
                "港交所系统优化预计本月中下旬实施",
                "2026-12-07T09:00:00+08:00",
                "2026-12-07T09:05:00Z",
                "live_observation",
                digest(b"p3"),
            ),
            SourcedNewsItem(
                "nvidia_ir",
                "us_tech",
                "A",
                "https://nvidianews.nvidia.com/news/n1.htm",
                "Keynote address set for December 22, 2026",
                "2026-12-07T10:00:00-08:00",
                "2026-12-07T18:10:00Z",
                "live_observation",
                digest(b"p4"),
            ),
        ]
        with MultiSourceNewsStore(v1_db_path) as v1_store:
            v1_store.put_items(items)
        v1_sha_before = hashlib.sha256(v1_db_path.read_bytes()).hexdigest()

        cal_file = self.tmp_dir / "cal.json"
        cal_file.write_text(
            json.dumps({
                "start_date": self.cal_dec.start_date,
                "end_date": self.cal_dec.end_date,
                "trading_days": sorted(self.cal_dec.trading_days),
            }),
            encoding="utf-8",
            newline="\n",
        )

        # CLI ingest from V1 DB read-only
        out_ing = io.StringIO()
        with redirect_stdout(out_ing):
            rc = v2_event_cli.main([
                "ingest",
                "--db", str(self.db_path),
                "--v1-news-db", str(v1_db_path),
                "--run-mode", "live_observation",
                "--run-id", "cli-bridge-1",
            ])
        self.assertEqual(rc, 0)
        v1_sha_after = hashlib.sha256(v1_db_path.read_bytes()).hexdigest()
        self.assertEqual(v1_sha_before, v1_sha_after)
        ing_res = json.loads(out_ing.getvalue())
        self.assertEqual(ing_res["created_events"], 4)

        # Verify original retrieved_at preserved as received_at and CLI due/ack/lifecycle/archive work
        with V2EventStore(self.db_path) as store_db:
            rows = store_db.list_active_events()
            received_set = {r["first_received_at"] for r in rows}
            self.assertIn("2026-12-07T08:30:00Z", received_set)
            cn_ev = next(r for r in rows if r["event_date"] == "2026-12-20")
            self.assertIn("SW_POWER_EQUIP", cn_ev["impact_sectors"])
            ev_id = cn_ev["event_id"]

        out_due = io.StringIO()
        with redirect_stdout(out_due):
            rc_due = v2_event_cli.main([
                "due",
                "--db", str(self.db_path),
                "--as-of", "2026-12-10",
                "--calendar", str(cal_file),
                "--json",
            ])
        self.assertEqual(rc_due, 0)
        due_json = json.loads(out_due.getvalue())
        self.assertGreaterEqual(len(due_json["due_reminders"]), 2)

        out_ack = io.StringIO()
        with redirect_stdout(out_ack):
            rc_ack = v2_event_cli.main([
                "ack",
                "--db", str(self.db_path),
                "--event-id", ev_id,
                "--revision", "1",
                "--broadcast-date", "2026-12-10",
                "--run-id", "cli-ack-1",
            ])
        self.assertEqual(rc_ack, 0)
        self.assertEqual(json.loads(out_ack.getvalue())["status"], "ACKED")

        out_life = io.StringIO()
        with redirect_stdout(out_life):
            rc_life = v2_event_cli.main([
                "lifecycle",
                "--db", str(self.db_path),
                "--as-of", "2026-12-29",
                "--calendar", str(cal_file),
            ])
        self.assertEqual(rc_life, 0)
        self.assertIn(ev_id, json.loads(out_life.getvalue())["expired_unverified"])

        out_arch = io.StringIO()
        with redirect_stdout(out_arch):
            rc_arch = v2_event_cli.main(["archive-lookup", "--db", str(self.db_path)])
        self.assertEqual(rc_arch, 0)

        # V1 research.safe_text remains untouched
        with self.assertRaises(Invalid):
            research.safe_text("\u4e70\u5165 100", "claim")


if __name__ == "__main__":
    unittest.main()
