"""Trading-day capture contract exercised with authored, network-isolated fixtures."""

from collections import UserDict
from contextlib import closing, contextmanager, nullcontext, redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from email.message import Message
from email.utils import format_datetime
from functools import partial
import hashlib
import io
import json
import os
from pathlib import Path
import socket
import sqlite3
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

from market_intelligence import daily_live, gemini_brief, multi_source_fetch, store, trading_day_brief as daily
from market_intelligence.data369_daily import SYMBOLS
from market_intelligence.models import Invalid, stamp


SESSIONS = ("2026-12-04", "2026-12-07")  # Friday to Monday
LATEST = SESSIONS[-1]
NOW = datetime(2026, 12, 7, 12, tzinfo=timezone.utc)
AS_OF = stamp(NOW)
PUBLISHED = NOW - timedelta(hours=2)
OPERATION = "daily-brief-2026-12-07-v1"
TEST_KEY = "AuthoredFixtureKey_287246"
INDEX = "api.369.top"
HOSTS = {"cninfo_disclosure": "www.cninfo.com.cn", "fed_press": "www.federalreserve.gov",
         "hkex_news": "www.hkex.com.hk", "nvidia_ir": "nvidianews.nvidia.com"}
STORIES = {
    "fed_press": ("Authored Federal Reserve story", "https://www.federalreserve.gov/newsevents/pressreleases/test.htm"),
    "hkex_news": ("Authored exchange story", "https://www.hkex.com.hk/News/test?sc_lang=en"),
    "nvidia_ir": ("Authored chipmaker story", "https://blogs.nvidia.com/blog/test"),
}
CLOSES = {"sh000001": (8432.53, 8448.47), "sz399001": (9741.11, 9712.34),
          "sz399006": (7653.21, 7664.32)}
AMOUNTS = {"sh000001": 8107, "sz399001": 9321.5}
OFFICIAL = {"session": LATEST, "market_scope": "沪深两市", "value": "5837.25",
            "unit": "亿元", "evidence_id": "operator:turnover:20261207", "source_label": "交易所统计"}
FLOW = {"status": "unavailable", "value": None, "unit": None, "reason": "not_integrated"}
RECEIPT_FIELDS = {
    "schema_version", "operation_id", "sessions", "as_of", "status", "transport_mode",
    "total_requests_used", "indices", "news_sources", "obtained_cells", "market_status",
    "news_status", "live_verified_news_sources", "bls_macro_reused", "bls_macro_count",
    "turnover_status", "local_brief_sha256", "zero_secrets_in_receipt", "zero_raw_payloads_in_git",
}


class FixtureEnvironment(UserDict):
    def __getitem__(self, key):
        if key == "DATA369_API_KEY" and key not in self.data:
            raise AssertionError("unexpected API key read")
        return super().__getitem__(key)


def fixture_response(request):
    host = request["host"]
    if host == INDEX:
        query = parse_qs(urlsplit(request["path"]).query)
        code, = query["code"]
        dates = (query["start_date"][0], query["end_date"][0])
        rows = [dict(date=d, close=v) for d, v in zip(dates, CLOSES[code])]
        if query["fields"] == ["date,close,amount"] and code in AMOUNTS:
            rows[0]["amount"], rows[1]["amount"] = 107, AMOUNTS[code]
        body = json.dumps({"code": 200, "data": {"code": code, "adjust": "none", "rows": rows}})
    elif host == HOSTS["cninfo_disclosure"]:
        row = {"secCode": "000001", "secName": "样本公司", "announcementTitle": "样本公司公告",
               "announcementTime": int(PUBLISHED.timestamp() * 1000), "adjunctUrl": f"finalpage/{LATEST}/test.PDF"}
        body = json.dumps({"announcements": [row]}, ensure_ascii=False)
    else:
        source = next(s for s in STORIES if HOSTS[s] == host)
        title, url = STORIES[source]
        body = (f'<rss version="2.0"><channel><title>Authored fixture</title><item><title>{title}</title><link>{url}</link>'
                f"<pubDate>{format_datetime(PUBLISHED, usegmt=True)}</pubDate></item></channel></rss>")
    return 200, {}, body.encode("utf-8")


def seed_monthly(database, period, month):
    rows = [dict(series_id=s, year="2026", period=period, periodName=month, value=v)
            for s, v in (("CUUR0000SA0", "327.818"), ("CES0000000001", "160223"))]
    database.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(database)) as db, db:
        db.execute("CREATE TABLE daily_evidence (source TEXT PRIMARY KEY, document TEXT NOT NULL)")
        db.execute("INSERT INTO daily_evidence VALUES ('bls_macro', ?)", (json.dumps(rows),))
    return rows


class TradingDayBriefTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.enterContext(patch.object(Path, "home", return_value=self.root))
        self.env = FixtureEnvironment()
        self.enterContext(patch.object(os, "environ", self.env))
        for name in ("getaddrinfo", "socket"):
            guard = self.enterContext(patch.object(socket, name, side_effect=AssertionError("unexpected network")))
            self.addCleanup(guard.assert_not_called)
        self.directory = self.root / "offline"
        self.journal = self.directory / f"{OPERATION}.journal.json"
        self.briefs = self.directory / "daily_briefs"
        self.md = self.briefs / f"{OPERATION}.md"
        self.doc = self.briefs / f"{OPERATION}.json"
        self.receipt = self.briefs / f"{OPERATION}.receipt.json"
        self.indices = self.directory / f"daily_{LATEST}_indices.sqlite3"
        self.news = self.directory / f"daily_{LATEST}_news.sqlite3"
        self.send = Mock(side_effect=fixture_response)

    def capture(self, **kwargs):
        options = dict(as_of=AS_OF, clock=lambda: NOW, data_dir=self.directory,
                       api_key=TEST_KEY, transport=self.send)
        return daily.run_trading_day(SESSIONS, **(options | kwargs))

    def test_plan_validates_window_and_plans_only_seven_offline_requests(self):
        with patch.object(sqlite3, "connect", side_effect=AssertionError("unexpected database")):
            plan = daily.plan_trading_day(SESSIONS, as_of=AS_OF, include_turnover=True)
        self.assertEqual(daily.operation_id(LATEST), OPERATION)
        self.assertEqual((daily.MAX_TOTAL_REQUESTS, plan["max_total_requests"], plan["total_requests_used"]), (7, 7, 0))
        targets = [(row["target"], row["host"], row["method"]) for row in plan["targets"]]
        expected = [(f"index:{s}", INDEX, "GET") for s in SYMBOLS]
        expected += [(f"core_news:{s}", h, "POST" if s == "cninfo_disclosure" else "GET") for s, h in HOSTS.items()]
        self.assertCountEqual(targets, expected)
        self.assertEqual(daily.ALLOWED_HOSTS, frozenset({INDEX, *HOSTS.values()}))
        for sessions in ((LATEST, LATEST), SESSIONS[::-1], ("2026-12-05", LATEST),
                         ("2026-12-04", "2026-12-06"), ("2026-11-09", LATEST), ("2026-02-31", LATEST)):
            with self.subTest(sessions=sessions), self.assertRaises(Invalid):
                daily.plan_trading_day(sessions, as_of=AS_OF)
        self.assertEqual(list(self.root.iterdir()), [])

    def test_complete_capture_writes_private_brief_databases_and_sanitized_receipt(self):
        receipt, paths = self.capture()
        self.assertIsNotNone(paths)
        self.assertEqual(self.send.call_count, 7)
        self.assertEqual(json.loads(self.receipt.read_bytes()), receipt)
        self.assertTrue(RECEIPT_FIELDS <= receipt.keys())
        self.assertEqual((receipt["operation_id"], receipt["schema_version"], receipt["status"],
                          receipt["transport_mode"]), (OPERATION, 1, "COMPLETED", "offline_test"))
        self.assertEqual((receipt["sessions"], receipt["as_of"]), (list(SESSIONS), AS_OF))
        self.assertEqual((receipt["market_status"], receipt["news_status"], receipt["obtained_cells"],
                          receipt["total_requests_used"]), ("PASS", "PASS", 6, 7))
        self.assertIs(receipt["zero_secrets_in_receipt"], True)
        self.assertIs(receipt["zero_raw_payloads_in_git"], True)
        self.assertEqual(set(receipt["indices"]), set(SYMBOLS))
        self.assertEqual(set(receipt["news_sources"]), set(HOSTS))
        self.assertIs(receipt["bls_macro_reused"], False)
        self.assertEqual(receipt["bls_macro_count"], 0)
        self.assertEqual(receipt["local_brief_sha256"], hashlib.sha256(self.md.read_bytes()).hexdigest())
        self.assertTrue(self.journal.is_file())
        for path in (self.indices, self.news):
            with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
                self.assertEqual(db.execute("SELECT mode FROM daily_store_mode WHERE id=1").fetchone(), ("offline_test",))
        brief = json.loads(self.doc.read_bytes())
        self.assertEqual(brief["as_of"], AS_OF)
        self.assertEqual(brief["part2"]["sessions"], list(SESSIONS))
        self.assertEqual(set(brief["part1"]["permanently_abandoned"]), {"sec_edgar"})
        self.assertEqual(brief["part2"]["bls_macro"], [])
        self.assertEqual(brief["part2"]["flow"], FLOW)
        self.assertEqual(brief["part2"]["turnover"]["provider_amounts"], dict.fromkeys(SYMBOLS))
        self.assertIsNone(brief["part2"]["turnover"]["official"])
        self.assertIs(brief["part3"]["product_model_enabled"], False)
        self.assertTrue(brief["part3"]["sector_notice"] and brief["part3"]["notice"])
        self.assertEqual({r["official_comparison"] for r in brief["part2"]["benchmarks"]}, {"NOT_COMPARED"})
        markdown = self.md.read_text("utf-8")
        self.assertIn("收盘点位来自 369 归档，尚未与交易所公布值人工复核", markdown)
        for phrase in ("成交额", "行业", "成分股", "资金流", "null"):
            self.assertIn(phrase, markdown)
        for phrase in ("api.369.top", "NOT_COMPARED"):
            self.assertNotIn(phrase, markdown)
        context = gemini_brief.load_verified_brief_context({"data_dir": self.directory}, brief_date=LATEST)
        self.assertEqual({r["source_id"] for r in context["news"]}, set(HOSTS))
        public = json.dumps(receipt, ensure_ascii=False)
        restricted = [str(v) for pair in CLOSES.values() for v in pair]
        restricted.extend(row["change_pct"] for row in brief["part2"]["benchmarks"])
        for value in (*restricted, *(x for pair in STORIES.values() for x in pair),
                      "样本公司公告", "https://", str(self.root), self.root.as_posix(), TEST_KEY):
            self.assertNotIn(value, public)
        for path in self.directory.rglob("*"):
            if path.is_file():
                self.assertNotIn(TEST_KEY.encode(), path.read_bytes())
        for call in self.send.call_args_list:
            request, = call.args
            if request["host"] == INDEX:
                self.assertEqual(request["headers"]["X-API-Key"], TEST_KEY)
                self.assertEqual(parse_qs(urlsplit(request["path"]).query)["fields"], ["date,close"])
                self.assertNotIn(TEST_KEY, request["path"])
            else:
                self.assertNotIn(TEST_KEY, repr(request))

    def test_turnover_per_symbol_and_attached_official_record(self):
        receipt, _ = self.capture(include_turnover=True, official_turnover=dict(OFFICIAL))
        turnover = json.loads(self.doc.read_bytes())["part2"]["turnover"]
        self.assertEqual(set(turnover), {"provider_amounts", "provider_unit", "official"})
        self.assertEqual(turnover["provider_unit"], "provider_raw_amount_unverified_unit")
        amounts = turnover["provider_amounts"]
        self.assertEqual(set(amounts), set(SYMBOLS))
        for symbol, code in SYMBOLS.items():
            if code in AMOUNTS:
                self.assertEqual(Decimal(str(amounts[symbol])), Decimal(str(AMOUNTS[code])))
            else:
                self.assertIsNone(amounts[symbol])
        self.assertEqual(turnover["official"], OFFICIAL)
        markdown = self.md.read_text("utf-8")
        for value in ("8107", "9321.5", OFFICIAL["value"], OFFICIAL["unit"], OFFICIAL["evidence_id"]):
            self.assertIn(value, markdown)
            self.assertNotIn(value, json.dumps(receipt, ensure_ascii=False))
        self.assertNotIn("17428.5", markdown)
        verified = gemini_brief.load_verified_brief_context({"data_dir": self.directory}, brief_date=LATEST)
        self.assertEqual(verified["turnover"], turnover)

    def test_another_session_has_its_own_budget_and_cannot_overwrite_first_capture(self):
        self.capture()
        first = {p: p.read_bytes() for p in (self.journal, self.doc, self.md, self.receipt)}
        later = NOW + timedelta(days=1)
        sessions = (LATEST, "2026-12-08")
        receipt, _ = daily.run_trading_day(sessions, as_of=stamp(later), clock=lambda: later,
                                           data_dir=self.directory, api_key=TEST_KEY, transport=self.send)
        self.assertEqual(self.send.call_count, 14)
        self.assertEqual(receipt["operation_id"], "daily-brief-2026-12-08-v1")
        self.assertEqual((receipt["total_requests_used"], receipt["obtained_cells"]), (7, 6))
        self.assertIsNotNone(receipt["local_brief_sha256"])
        self.assertEqual({p: p.read_bytes() for p in first}, first)

    def test_late_official_turnover_attachment_persists_without_new_requests(self):
        first, _ = self.capture()
        self.assertIsNone(json.loads(self.doc.read_bytes())["part2"]["turnover"]["official"])
        self.send.reset_mock()
        updated, _ = self.capture(official_turnover=dict(OFFICIAL))
        self.assertNotEqual(first["local_brief_sha256"], updated["local_brief_sha256"])
        self.assertEqual(json.loads(self.doc.read_bytes())["part2"]["turnover"]["official"], OFFICIAL)
        self.assertIn(OFFICIAL["evidence_id"], self.md.read_text("utf-8"))
        replayed, _ = self.capture()
        self.assertEqual(updated, replayed)
        self.assertEqual(json.loads(self.doc.read_bytes())["part2"]["turnover"]["official"], OFFICIAL)
        self.send.assert_not_called()

    def test_invalid_official_turnover_refused_before_first_request(self):
        missing = dict(OFFICIAL)
        del missing["unit"]
        bad = [missing, OFFICIAL | {"session": SESSIONS[0]}, OFFICIAL | {"extra": "x"},
               OFFICIAL | {"evidence_id": ""}, OFFICIAL | {"source_label": "forged\nsource"}]
        bad.extend(OFFICIAL | {"value": value} for value in ("NaN", "Infinity", "-4", "0", 291))
        for record in bad:
            with self.subTest(record=record), self.assertRaisesRegex(Invalid, "^invalid_official_turnover$"):
                self.capture(official_turnover=record)
        self.send.assert_not_called()
        self.assertFalse(self.journal.exists())

    def test_fresh_historical_bls_is_copied_read_only_without_extra_requests(self):
        historical = self.directory / "p4firstdata_news.sqlite3"
        expected = seed_monthly(historical, "M10", "October")
        original = historical.read_bytes()
        receipt, _ = self.capture()
        self.assertEqual(self.send.call_count, 7)
        self.assertEqual(historical.read_bytes(), original)
        self.assertIs(receipt["bls_macro_reused"], True)
        self.assertEqual(receipt["bls_macro_count"], 2)
        rows = json.loads(self.doc.read_bytes())["part2"]["bls_macro"]
        self.assertCountEqual([(r["series_id"], r["period"], r["value"]) for r in rows],
                              [(r["series_id"], r["period"], r["value"]) for r in expected])
        with closing(sqlite3.connect(self.news.as_uri() + "?mode=ro", uri=True)) as db:
            value, = db.execute("SELECT document FROM daily_evidence WHERE source='bls_macro'").fetchone()
        self.assertCountEqual(json.loads(value), rows)
        markdown = self.md.read_text("utf-8")
        for label in ("美国城市全体消费者物价指数", "美国非农就业总人数"):
            self.assertIn(label, markdown)
        self.assertRegex(markdown, r"2026(?:年|[- /])M?10")
        verified = gemini_brief.load_verified_brief_context({"data_dir": self.directory}, brief_date=LATEST)
        self.assertEqual(len(verified["macro"]), 2)

    def test_expired_bls_is_omitted_without_blocking_or_refetching(self):
        source = self.root / "monthly.sqlite3"
        seed_monthly(source, "M09", "September")
        receipt, _ = self.capture(bls_source_db=source)
        self.assertEqual(self.send.call_count, 7)
        self.assertIs(receipt["bls_macro_reused"], False)
        self.assertEqual(receipt["bls_macro_count"], 0)
        self.assertEqual(json.loads(self.doc.read_bytes())["part2"]["bls_macro"], [])

    def test_missing_index_suppresses_brief_and_refuses_redirect(self):
        def redirect(request):
            if request["host"] == INDEX and "sh000001" in request["path"]:
                return 302, {"Location": "https://elsewhere.example/" + TEST_KEY}, b""
            return fixture_response(request)

        self.send.side_effect = redirect
        receipt, paths = self.capture()
        self.assertEqual(receipt["market_status"], "BLOCK")
        self.assertEqual(receipt["obtained_cells"], 4)
        self.assertIsNone(paths)
        self.assertIsNone(receipt["local_brief_sha256"])
        self.assertFalse(self.md.exists() or self.doc.exists())
        self.assertEqual(json.loads(self.receipt.read_bytes()), receipt)
        self.assertEqual(self.send.call_count, 7)
        self.assertNotIn("elsewhere.example", json.dumps(receipt))

    def test_official_mismatch_in_saved_index_blocks_render(self):
        def mismatch(request):
            if request["host"] == HOSTS["nvidia_ir"]:
                with closing(sqlite3.connect(self.indices)) as db, db:
                    changed = db.execute("UPDATE index_daily_bars SET official_comparison='MISMATCH' "
                                         "WHERE symbol='399001.SZ' AND session_id=?", (LATEST,))
                    self.assertEqual(changed.rowcount, 1)
            return fixture_response(request)

        self.send.side_effect = mismatch
        receipt, paths = self.capture()
        self.assertEqual(receipt["market_status"], "BLOCK")
        self.assertIsNone(paths)
        self.assertIsNone(receipt["local_brief_sha256"])
        self.assertFalse(self.md.exists() or self.doc.exists())

    def test_completed_capture_with_later_mismatch_withdraws_stale_outputs(self):
        first, _ = self.capture()
        self.assertIsNotNone(first["local_brief_sha256"])
        with closing(sqlite3.connect(self.indices)) as db, db:
            db.execute("UPDATE index_daily_bars SET official_comparison='MISMATCH' "
                       "WHERE symbol='399006.SZ' AND session_id=?", (LATEST,))
        changed, paths = self.capture()
        self.assertEqual(self.send.call_count, 7)
        self.assertEqual(changed["market_status"], "BLOCK")
        self.assertIsNone(paths)
        self.assertIsNone(changed["local_brief_sha256"])
        self.assertEqual(json.loads(self.receipt.read_bytes()), changed)
        self.assertFalse(self.md.exists() or self.doc.exists())

    def test_interrupted_request_stays_reserved_and_replay_is_idempotent(self):
        dispatched = []

        def interrupted(request):
            self.assertIn("index:000001.SH", self.journal.read_text("utf-8"))
            with self.assertRaisesRegex(Invalid, "^journal_busy$"):
                self.capture()
            self.send.assert_not_called()
            dispatched.append(request["path"])
            raise KeyboardInterrupt

        with self.assertRaises(KeyboardInterrupt):
            self.capture(transport=interrupted)
        receipt, _ = self.capture()
        dispatched.extend(call.args[0]["path"] for call in self.send.call_args_list)
        self.assertEqual((len(dispatched), len(set(dispatched))), (7, 7))
        self.assertEqual((receipt["total_requests_used"], receipt["market_status"]), (7, "BLOCK"))
        replay, _ = self.capture()
        self.assertEqual(replay, receipt)
        self.assertEqual(self.send.call_count, 6)

    def test_loss_of_journal_and_lock_after_interruption_never_reopens_capture(self):
        interrupted = Mock(side_effect=KeyboardInterrupt)
        with self.assertRaises(KeyboardInterrupt):
            self.capture(transport=interrupted)
        interrupted.assert_called_once()
        self.assertTrue(self.indices.is_file() and self.news.is_file())
        self.assertFalse(self.receipt.exists())
        self.journal.unlink()
        Path(str(self.journal) + ".lock").unlink()
        with self.assertRaises(Invalid):
            self.capture()
        self.send.assert_not_called()

    def test_reflected_key_is_rejected_before_storage(self):
        def reflect(request):
            status, headers, body = fixture_response(request)
            if request["host"] == INDEX:
                doc = json.loads(body)
                doc["message"] = TEST_KEY
                body = json.dumps(doc).encode()
            return status, headers, body

        receipt, paths = self.capture(transport=reflect)
        self.assertEqual((receipt["obtained_cells"], receipt["market_status"]), (0, "BLOCK"))
        self.assertIsNone(paths)
        for path in self.directory.rglob("*"):
            if path.is_file():
                self.assertNotIn(TEST_KEY.encode(), path.read_bytes())

    def test_xml_character_references_cannot_persist_a_reflected_key(self):
        def reflect_title(request):
            status, headers, body = fixture_response(request)
            if request["host"] == HOSTS["fed_press"]:
                encoded = "".join(f"&#{ord(char)};" for char in TEST_KEY)
                body = body.replace(STORIES["fed_press"][0].encode(), encoded.encode())
            return status, headers, body

        receipt, _ = self.capture(transport=reflect_title)
        self.assertEqual(receipt["news_sources"]["fed_press"]["fresh_items"], 0)
        for path in self.directory.rglob("*"):
            if path.is_file():
                self.assertNotIn(TEST_KEY.encode(), path.read_bytes())

    def test_live_gates_and_offline_directory_isolation(self):
        with self.assertRaises(Invalid):
            daily.run_trading_day(SESSIONS, as_of=AS_OF)
        for name in ("CI", "GITHUB_ACTIONS", "SSLKEYLOGFILE"):
            self.env[name] = ""
            with self.subTest(name=name), self.assertRaises(Invalid):
                daily.run_trading_day(SESSIONS, as_of=AS_OF, allow_network=True)
            del self.env[name]
        for kwargs in ({"data_dir": self.directory}, {"clock": lambda: NOW}, {"api_key": TEST_KEY}):
            with self.subTest(kwargs=kwargs), self.assertRaises(Invalid):
                daily.run_trading_day(SESSIONS, as_of=AS_OF, allow_network=True, **kwargs)
        for directory in (None, daily_live._data_dir(), daily_live._data_dir() / "test", store.CHECKOUT):
            with self.subTest(directory=directory), self.assertRaises(Invalid):
                self.capture(data_dir=directory)
        self.send.assert_not_called()

    def test_offline_mode_rejects_direct_and_partial_official_transports_before_reservation(self):
        for module in (daily, daily_live, multi_source_fetch):
            for send in (module._https_transport, partial(module._https_transport)):
                with self.subTest(module=module.__name__, send=send), self.assertRaises(Invalid):
                    self.capture(transport=send)
                self.assertFalse(self.journal.exists())

    def test_elapsed_live_cutoff_refuses_before_key_lookup_or_dispatch(self):
        expired = stamp(NOW - timedelta(hours=1))
        with self.fake_https() as requests, self.assertRaises(Invalid):
            daily.run_trading_day(SESSIONS, allow_network=True, as_of=expired)
        self.assertEqual(requests, [])
        self.assertFalse((daily_live._data_dir() / self.journal.name).exists())

    def test_historical_hard_link_aliases_rejected_before_send(self):
        aliases = ((self.indices, "p4firstdata_indices.sqlite3"), (self.news, "p4firstdata_news.sqlite3"),
                   (self.doc, "p4firstdata-daily-20261205-v1.json"),
                   (self.journal, "p4firstdata-daily-20261205-v1.journal.json"),
                   (Path(str(self.journal) + ".lock"), "p4firstdata-daily-20261205-v1.journal.json.lock"))
        for destination, historical_name in aliases:
            with self.subTest(name=historical_name):
                historical = self.root / historical_name
                historical.write_bytes(b"immutable synthetic file")
                destination.parent.mkdir(parents=True, exist_ok=True)
                destination.hardlink_to(historical)
                with self.assertRaises(Invalid):
                    self.capture()
                self.assertEqual(historical.read_bytes(), b"immutable synthetic file")
                destination.unlink()
        self.send.assert_not_called()

    @contextmanager
    def fake_https(self, *, interrupt_at=None, response_headers=None):
        # Exercise the production transport under a temporary home without opening a real connection.
        requests = []
        address = (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("192.0.2.1", 443))

        def pinned(host, _address, _deadline):
            connection = Mock()

            def request(method, path, *, body, headers):
                frame = dict(method=method, path=path, host=host, body=body, headers=dict(headers))
                requests.append(frame)
                if len(requests) == interrupt_at:
                    raise KeyboardInterrupt
                status, _, content = fixture_response(frame)
                message = Message()
                if response_headers is not None:
                    for name, value in response_headers(frame):
                        message[name] = value
                response = SimpleNamespace(status=status, headers=message, read1=io.BytesIO(content).read1,
                                           getheader=message.get, getheaders=message.items)
                connection.getresponse.return_value = nullcontext(response)

            connection.request.side_effect = request
            return connection

        with patch.object(daily, "utc_now", return_value=NOW), \
             patch.object(daily, "_resolve_public", return_value=[address]), \
             patch.object(daily, "_PinnedHTTPS", side_effect=pinned):
            yield requests

    def test_live_news_only_resume_never_reads_key_or_sends_it_to_news(self):
        self.env["DATA369_API_KEY"] = TEST_KEY
        with self.fake_https(interrupt_at=3) as requests:
            with self.assertRaises(KeyboardInterrupt):
                daily.run_trading_day(SESSIONS, allow_network=True, as_of=AS_OF)
            del self.env["DATA369_API_KEY"]
            receipt, _ = daily.run_trading_day(SESSIONS, allow_network=True, as_of=AS_OF)
        self.assertEqual(receipt["total_requests_used"], 7)
        self.assertEqual(receipt["news_status"], "PASS")
        self.assertEqual(set(receipt["live_verified_news_sources"]), set(HOSTS))
        self.assertEqual(len(requests), 7)
        self.assertEqual({r["host"] for r in requests[3:]}, set(HOSTS.values()))
        for request in requests[:3]:
            self.assertEqual(request["host"], INDEX)
            self.assertEqual(request["headers"]["X-API-Key"], TEST_KEY)
            self.assertNotIn(TEST_KEY, request["path"])
        for request in requests[3:]:
            self.assertNotIn(TEST_KEY, repr(request))

    def test_duplicate_wire_header_cannot_hide_reflected_key(self):
        def headers(request):
            if request["host"] == INDEX and "sh000001" in request["path"]:
                return [("X-Trace", TEST_KEY), ("X-Trace", "fixture")]
            return []

        self.env["DATA369_API_KEY"] = TEST_KEY
        with self.fake_https(response_headers=headers) as requests:
            receipt, paths = daily.run_trading_day(SESSIONS, allow_network=True, as_of=AS_OF)
        self.assertEqual(len(requests), 7)
        self.assertEqual(receipt["indices"]["000001.SH"]["failure_code"], "secret_reflected")
        self.assertEqual((receipt["market_status"], receipt["obtained_cells"]), ("BLOCK", 4))
        self.assertIsNone(paths)
        for path in daily_live._data_dir().rglob("*"):
            if path.is_file():
                self.assertNotIn(TEST_KEY.encode(), path.read_bytes())

    def test_simulated_bls_store_cannot_supply_official_monthly_evidence(self):
        source = daily_live._data_dir() / "p4firstdata_news.sqlite3"
        seed_monthly(source, "M11", "November")
        with closing(sqlite3.connect(source)) as db, db:
            db.execute("CREATE TABLE daily_store_mode(id INTEGER PRIMARY KEY, mode TEXT NOT NULL)")
            db.execute("INSERT INTO daily_store_mode VALUES (1, 'offline_test')")
        self.env["DATA369_API_KEY"] = TEST_KEY
        with self.fake_https(), self.assertRaisesRegex(Invalid, "bls_store_transport_mode_mismatch"):
            daily.run_trading_day(SESSIONS, allow_network=True, as_of=AS_OF)
        self.assertFalse((source.parent / "daily_briefs" / self.doc.name).exists())

    def test_live_capture_refuses_preexisting_offline_index_store(self):
        self.capture()
        destination = daily_live._data_dir() / self.indices.name
        destination.parent.mkdir(parents=True)
        destination.write_bytes(self.indices.read_bytes())
        self.env["DATA369_API_KEY"] = TEST_KEY
        with self.fake_https() as requests, self.assertRaisesRegex(Invalid, "store_transport_mode_mismatch"):
            daily.run_trading_day(SESSIONS, allow_network=True, as_of=AS_OF)
        self.assertEqual(requests, [])

    def test_cli_plan_json_and_run_refusal(self):
        out, err = io.StringIO(), io.StringIO()
        args = ["--sessions", *SESSIONS]
        with redirect_stdout(out), redirect_stderr(err):
            code = daily.main(["plan", *args, "--include-turnover", "--json"])
        self.assertEqual(code, 0)
        self.assertEqual(len(json.loads(out.getvalue())["targets"]), 7)
        with redirect_stdout(out), redirect_stderr(err):
            code = daily.main(["run", *args, "--json"])
        self.assertNotEqual(code, 0)
        self.assertNotIn(TEST_KEY, out.getvalue() + err.getvalue())
        self.assertEqual(list(self.root.iterdir()), [])


if __name__ == "__main__":
    unittest.main()
