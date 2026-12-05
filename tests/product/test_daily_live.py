"""Offline tests for the operation-bound daily capture, private brief, and public receipt."""

from collections import UserDict
from contextlib import nullcontext, redirect_stderr, redirect_stdout
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import socket
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit
from xml.sax.saxutils import escape
import zlib

from market_intelligence import daily_live as daily
from market_intelligence import multi_source_fetch as fetch
from market_intelligence.data369_daily import SYMBOLS
from market_intelligence.index_brief_369 import IndexBarStore
from market_intelligence.models import Invalid, digest, stamp
from market_intelligence.multi_source_news import MultiSourceNewsStore, SourcedNewsItem


NOW = datetime(2026, 12, 5, 4, tzinfo=timezone.utc)
PUBLISHED = NOW - timedelta(hours=12)
SNAPSHOT = "a" * 64
TEST_KEY = "OnlyForDailyFixture_67240931"
MODE = "live_observation"
CLOSES = {"sh000001": (8123.42, 8234.56), "sz399001": (9123.75, 9012.65),
          "sz399006": (7123.43, 7123.43)}
FED, HKEX, CNINFO = "www.federalreserve.gov", "www.hkex.com.hk", "www.cninfo.com.cn"
NV, SEC, BLS, INDEX = "nvidianews.nvidia.com", "data.sec.gov", "api.bls.gov", "api.369.top"
LINKS = {FED: "https://www.federalreserve.gov/newsevents/pressreleases/daily-fixture.htm",
         HKEX: "https://www.hkex.com.hk/News/daily-fixture?sc_lang=en",
         NV: "https://blogs.nvidia.com/blog/daily-fixture"}
TITLES = {FED: "Authored rate statement", HKEX: "Authored Hong Kong release",
          NV: "Authored semiconductor release", CNINFO: "本地测试公告", SEC: "Authored Chip Company"}
BLS_SERIES = ["CUUR0000SA0", "CES0000000001"]
MODEL_NOTICE = "Product Gemini model adapter deferred to next package; no unverified model claims generated here"


def rss(*rows):
    items = "".join(
        f"<item><title>{escape(title)}</title><link>{escape(link)}</link>"
        f"<pubDate>{format_datetime(published, usegmt=True)}</pubDate></item>"
        for title, link, published in rows
    )
    return f'<rss version="2.0"><channel><title>Test feed</title>{items}</channel></rss>'.encode()


def bls_data(series=BLS_SERIES):
    return {"status": "REQUEST_SUCCEEDED", "Results": {"series": [
        {"seriesID": sid, "data": [
            {"year": "2026", "period": "M11", "periodName": "November", "value": value},
            {"year": "2026", "period": "M10", "periodName": "October", "value": "123.456"},
        ]} for sid, value in zip(series, ("324.789", "168923"))
    ]}}


def json_bytes(value):
    return json.dumps(value, ensure_ascii=False).encode()


def success(request):
    host = request["host"]
    if host == INDEX:
        code, = parse_qs(urlsplit(request["path"]).query)["code"]
        rows = [{"date": d, "close": close} for d, close in zip(daily.SESSIONS, CLOSES[code])]
        return 200, {}, json_bytes({"code": 200, "data": {"code": code, "adjust": "none", "rows": rows}})
    if host in LINKS:
        body = rss((TITLES[host], LINKS[host], PUBLISHED))
        return 200, {"Content-Encoding": "gzip"}, gzip.compress(body)
    if host == SEC:
        recent = {"accessionNumber": ["0001045810-26-000042"], "form": ["8-K"],
                  "acceptanceDateTime": [stamp(PUBLISHED)], "primaryDocument": ["daily-fixture.htm"]}
        body = json_bytes({"cik": "0001045810", "name": TITLES[SEC], "filings": {"recent": recent}})
        return 200, {"Content-Encoding": "deflate"}, zlib.compress(body)
    if host == CNINFO:
        row = {"secCode": "000001", "secName": "测试公司", "announcementTitle": TITLES[CNINFO],
               "announcementTime": int(PUBLISHED.timestamp() * 1000),
               "adjunctUrl": "finalpage/2026-12-04/daily-fixture.PDF"}
        return 200, {}, json_bytes({"announcements": [row]})
    if host == BLS:
        return 200, {}, json_bytes(bls_data())
    raise AssertionError(f"unexpected test request host {host}")


class KeyReadForbidden(UserDict):
    def __getitem__(self, name):
        if name == daily.KEY_ENV_VAR:
            raise AssertionError("unexpected key read")
        return super().__getitem__(name)


class DailyLiveTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.enterContext(patch.object(Path, "home", return_value=self.root))
        # Swap the mapping itself so setup and teardown never inspect the actual environment.
        self.environment = {}
        self.enterContext(patch.object(os, "environ", self.environment))
        self.dns = self.enterContext(patch.object(socket, "getaddrinfo", side_effect=AssertionError("unexpected DNS")))
        self.sock = self.enterContext(patch.object(socket, "socket", side_effect=AssertionError("unexpected socket")))
        self.folder = self.root / "test-operation"
        self.folder.mkdir()
        self.journal_path = self.folder / "reservations.json"
        self.store_dir = self.folder / "stores"
        self.output_dir = self.folder / "briefs"

    def run_capture(self, transport=success, **kwargs):
        options = dict(authorize_fn=lambda: SNAPSHOT, snapshot_id=SNAPSHOT, journal_path=self.journal_path,
                       store_dir=self.store_dir, output_dir=self.output_dir, clock=lambda: NOW,
                       transport=transport, api_key=TEST_KEY)
        return daily.run_first_daily(**(options | kwargs))

    def response_for(self, changes, **kwargs):
        def send(request):
            if request["host"] in changes:
                return changes[request["host"]]
            return success(request)
        if "journal_path" in kwargs:
            directory = kwargs["journal_path"].with_suffix("")
            kwargs.update(store_dir=directory / "stores", output_dir=directory / "briefs")
        return self.run_capture(send, **kwargs)

    def verify_terminal(self, receipt):
        self.assertEqual(daily.validate_observation(receipt, SNAPSHOT, terminal=True, allow_offline_test=True), receipt)

    def test_happy_path_persists_normalized_evidence_and_hashes_only_private_brief(self):
        receipt, paths = self.run_capture()
        self.verify_terminal(receipt)
        self.assertEqual((receipt["total_requests_used"], receipt["obtained_cells"]), (9, 6))
        self.assertEqual((receipt["market_status"], receipt["news_status"], receipt["status"]), ("PASS", "PASS", "COMPLETED"))
        self.assertEqual(set(receipt["indices"]), set(daily.INDEX_SYMBOLS))
        self.assertEqual(set(receipt["core_news"]), set(daily.CORE_NEWS_SOURCES))
        self.assertEqual(set(receipt["final_retries"]), set(daily.FINAL_RETRY_SOURCES))
        for sid in ("nvidia_ir", "sec_edgar"):
            retry = receipt["final_retries"][sid]
            self.assertEqual((retry["status"], retry["capability_type"]), ("live_verified", "primary_news"))
        macro = receipt["final_retries"]["bls_macro"]
        self.assertEqual((macro["status"], macro["capability_type"], macro["series_obtained"]),
                         ("macro_data_verified", "macro_data", 2))
        self.assertEqual(receipt["dated_mvp_runs"], 0)
        self.assertEqual(set(receipt["live_verified_news_sources"]), set(daily.CORE_NEWS_SOURCES + ("nvidia_ir", "sec_edgar")))
        with IndexBarStore(self.store_dir / "p4firstdata_indices.sqlite3") as reader:
            bars = reader.load_window(daily.SESSIONS, run_mode=MODE, as_of=stamp(NOW))
        self.assertEqual({(bar.symbol, bar.session_id, str(bar.close)) for bar in bars}, {
            (symbol, day, str(close)) for symbol, code in SYMBOLS.items()
            for day, close in zip(daily.SESSIONS, CLOSES[code])
        })
        with MultiSourceNewsStore(self.store_dir / "p4firstdata_news.sqlite3") as reader:
            items = reader.load_items(run_mode=MODE, as_of=stamp(NOW))
            self.assertEqual(reader.load_taints(run_mode=MODE, as_of=stamp(NOW)), ())
        self.assertTrue(all(isinstance(item, SourcedNewsItem) for item in items))
        self.assertTrue(set(daily.CORE_NEWS_SOURCES + ("sec_edgar",)) <= {item.source_id for item in items})
        self.assertEqual({i.item_url for i in items if i.source_id in ("fed_press", "hkex_news")}, {LINKS[FED], LINKS[HKEX]})
        markdown, structured = Path(paths["markdown"]), Path(paths["json"])
        self.assertEqual((markdown.parent, structured.parent), (self.output_dir, self.output_dir))
        text = markdown.read_text(encoding="utf-8")
        structured_text = json.dumps(json.loads(structured.read_bytes()), ensure_ascii=False)
        for value in (*TITLES.values(), *LINKS.values(), *daily.INDEX_SYMBOLS, *daily.SESSIONS,
                      "a_share_disclosure", "hk_connect", "macro", "us_tech", "8234.56", "NOT_COMPARED",
                      "324.789", "168923", MODEL_NOTICE):
            self.assertIn(value, text)
            self.assertIn(value, structured_text)
        self.assertEqual(receipt["local_brief_sha256"], hashlib.sha256(markdown.read_bytes()).hexdigest())
        public = json.dumps(receipt, ensure_ascii=False) + self.journal_path.read_text("utf-8")
        for value in (*TITLES.values(), *LINKS.values(), "https://", "daily-fixture", "8234.56",
                      "324.789", "168923", str(self.root), self.root.as_posix(), TEST_KEY, "X-API-Key"):
            self.assertNotIn(value, public)
        for path in self.root.rglob("*"):
            if path.is_file():
                self.assertNotIn(TEST_KEY.encode(), path.read_bytes())
        self.dns.assert_not_called()
        self.sock.assert_not_called()

    def test_same_inputs_reproduce_byte_identical_private_briefs(self):
        first, paths = self.run_capture()
        other = self.folder / "independent"
        second, other_paths = self.run_capture(journal_path=other / "reservations.json",
                                               store_dir=other / "stores", output_dir=other / "briefs")
        self.assertEqual(first["local_brief_sha256"], second["local_brief_sha256"])
        for name in ("markdown", "json"):
            self.assertEqual(Path(paths[name]).read_bytes(), Path(other_paths[name]).read_bytes())

    def test_only_approved_hosts_strategies_methods_headers_and_payloads_are_dispatched(self):
        requests = []

        def capture(request):
            requests.append(deepcopy(request))
            return success(request)

        self.run_capture(capture)
        self.assertEqual(len(requests), 9)
        self.assertEqual({r["host"] for r in requests}, {INDEX, CNINFO, FED, HKEX, NV, SEC, BLS})
        for request in requests:
            host = request["host"]
            headers = {k.lower(): v for k, v in request["headers"].items()}
            self.assertEqual(request["port"], 443)
            self.assertIs(request["redirect"], False)
            if host == INDEX:
                self.assertEqual(headers["x-api-key"], TEST_KEY)
                self.assertEqual(request["method"], "GET")
                query = parse_qs(urlsplit(request["path"]).query)
                self.assertEqual((query["start_date"], query["end_date"]), ([daily.SESSIONS[0]], [daily.SESSIONS[1]]))
                self.assertNotIn(TEST_KEY, request["path"])
            else:
                self.assertNotIn("x-api-key", headers)
                self.assertNotIn(TEST_KEY, repr(request))
        by_host = {r["host"]: r for r in requests}
        for sid, host in zip(daily.CORE_NEWS_SOURCES, (CNINFO, FED, HKEX)):
            expected = fetch._request_for(sid, 1, NOW)
            for field in ("method", "path", "body"):
                self.assertEqual(by_host[host][field], expected[field])
        self.assertEqual((by_host[NV]["method"], by_host[NV]["path"]), ("GET", "/releases.xml"))
        sec = by_host[SEC]
        self.assertEqual((sec["method"], sec["path"]), ("GET", "/submissions/CIK0001045810.json"))
        for header, value in {"User-Agent": daily.SEC_USER_AGENT, "Accept": "application/json",
                              "Accept-Encoding": "gzip, deflate", "Connection": "close"}.items():
            self.assertEqual(sec["headers"][header], value)
        bls = by_host[BLS]
        self.assertEqual((bls["method"], bls["path"]), ("POST", "/publicAPI/v1/timeseries/data/"))
        self.assertEqual(json.loads(bls["body"]), {"seriesid": BLS_SERIES, "startyear": "2025", "endyear": "2026"})
        self.assertEqual(bls["headers"]["Content-Type"], "application/json")
        self.assertEqual(bls["headers"]["Accept"], "application/json")
        self.assertEqual(bls["headers"]["User-Agent"], daily.SEC_USER_AGENT)

    def test_all_three_final_failures_are_disclosed_without_blocking_core(self):
        unapproved = "https://elsewhere.example/secret-fixture-path"
        receipt, paths = self.response_for({NV: (200, {}, rss((TITLES[NV], unapproved, PUBLISHED))),
                                            SEC: (403, {}, b"denied"), BLS: (403, {}, b"denied")})
        self.verify_terminal(receipt)
        self.assertEqual((receipt["news_status"], receipt["market_status"]), ("PASS", "PASS"))
        markdown = Path(paths["markdown"]).read_text("utf-8")
        for sid, row in receipt["final_retries"].items():
            self.assertEqual(row["status"], "permanently_abandoned")
            self.assertTrue(row["failure_code"] and row["failure_reason"])
            self.assertGreaterEqual(len(row["abandoned_root_cause"].strip()), 24)
            self.assertIn(sid, markdown)
        self.assertEqual(receipt["final_retries"]["nvidia_ir"]["out_of_scope_host_class"], "third_party_host")
        self.assertNotIn("elsewhere.example", json.dumps(receipt))
        self.assertNotIn(TITLES[NV], markdown)

    def test_second_run_cannot_dispatch_or_replenish_any_target(self):
        send = Mock(side_effect=success)
        completed, paths = self.run_capture(send)
        brief_bytes = {kind: Path(path).read_bytes() for kind, path in paths.items()}
        original = self.journal_path.read_bytes()
        resumed, paths = self.run_capture(send, clock=lambda: NOW + timedelta(days=90))
        self.assertEqual(resumed, completed)
        self.assertEqual(brief_bytes, {kind: Path(path).read_bytes() for kind, path in paths.items()})
        self.assertEqual(send.call_count, 9)
        self.assertEqual(self.journal_path.read_bytes(), original)
        journal = daily.DailyLiveJournal(self.journal_path)
        for kind, values in (("index", daily.INDEX_SYMBOLS), ("core_news", daily.CORE_NEWS_SOURCES),
                             ("final_retry", daily.FINAL_RETRY_SOURCES)):
            for target in values:
                with self.subTest(target=target), self.assertRaisesRegex(Invalid, "^target_budget_exhausted$"):
                    journal.reserve(f"{kind}:{target}", snapshot_id=SNAPSHOT)

    def test_interrupted_dispatch_is_already_reserved_and_never_repeated(self):
        observed = []

        def interrupt(request):
            observed.append(request["path"])
            self.assertTrue(self.journal_path.is_file())
            raise KeyboardInterrupt

        with self.assertRaises(KeyboardInterrupt):
            self.run_capture(interrupt)
        self.assertIn(daily.OPERATION_ID, self.journal_path.read_text("utf-8"))
        send = Mock(side_effect=success)
        receipt, paths = self.run_capture(send)
        self.assertNotIn(observed[0], [c.args[0]["path"] for c in send.call_args_list])
        self.assertEqual(send.call_count, 8)
        self.assertEqual(receipt["total_requests_used"], 9)
        self.assertEqual(receipt["market_status"], "BLOCK")
        self.assertIsNone(paths)

    def test_interrupted_last_retry_can_finalize_without_a_tenth_request(self):
        def interrupt(request):
            if request["host"] == BLS:
                raise KeyboardInterrupt
            return success(request)

        with self.assertRaises(KeyboardInterrupt):
            self.run_capture(interrupt)
        send = Mock(side_effect=AssertionError("no requests remain"))
        receipt, paths = self.run_capture(send)
        send.assert_not_called()
        self.verify_terminal(receipt)
        self.assertEqual(receipt["final_retries"]["bls_macro"]["status"], "permanently_abandoned")
        self.assertIsNotNone(paths)

    def test_changed_authorization_refuses_the_following_reservation(self):
        send = Mock(side_effect=success)

        def authorize():
            return SNAPSHOT if not send.called else "b" * 64

        with self.assertRaises(Invalid):
            self.run_capture(send, authorize_fn=authorize)
        self.assertEqual(send.call_count, 1)
        remaining = Mock(side_effect=success)
        self.run_capture(remaining)
        self.assertEqual(remaining.call_count, 8)

    def test_wrong_operation_journal_rejected_without_dispatch_or_rewrite(self):
        journal = daily.DailyLiveJournal(self.journal_path)
        journal.reserve("final_retry:nvidia_ir", snapshot_id=SNAPSHOT)
        contents = json.loads(self.journal_path.read_bytes())
        contents["operation_id"] = fetch.OPERATION_ID
        original = json_bytes(contents)
        self.journal_path.write_bytes(original)
        send = Mock(side_effect=success)
        with self.assertRaises(Invalid):
            self.run_capture(send)
        send.assert_not_called()
        self.assertEqual(self.journal_path.read_bytes(), original)

    def test_protected_external_paths_rejected_before_write(self):
        checkout = self.root / "unrelated-checkout"
        (checkout / ".git").mkdir(parents=True)
        for path in (checkout / "test.json", fetch.default_journal_path()):
            with self.subTest(path=path), self.assertRaises(Invalid):
                daily.DailyLiveJournal(path).reserve("final_retry:nvidia_ir", snapshot_id=SNAPSHOT)
            self.assertFalse(path.exists())

    def test_ineligible_market_or_news_prevents_brief(self):
        for host in (INDEX, FED):
            with self.subTest(host=host):
                receipt, paths = self.response_for({host: (503, {}, b"fixture")},
                                                   journal_path=self.folder / f"{host}.json")
                self.assertIsNone(paths)
                self.assertIsNone(receipt["local_brief_sha256"])
                self.assertEqual(receipt["market_status" if host == INDEX else "news_status"], "BLOCK")
                self.assertFalse(list(self.folder.rglob("*.md")))

    def test_news_store_keeps_diagnostics_alongside_normalized_items(self):
        tainted_url = LINKS[FED].replace("daily-fixture", "rejected-fixture")
        body = rss((TITLES[FED], LINKS[FED], PUBLISHED), ("Future item", tainted_url, NOW + timedelta(days=1)))
        receipt, paths = self.response_for({FED: (200, {}, body)})
        self.assertEqual(receipt["news_status"], "PASS")
        with MultiSourceNewsStore(self.store_dir / "p4firstdata_news.sqlite3") as reader:
            self.assertEqual(reader.load_taints(run_mode=MODE, source_id="fed_press"),
                             (("fed_press", digest(tainted_url)),))
        self.assertNotIn(tainted_url, Path(paths["markdown"]).read_text("utf-8"))

    def test_synthetic_key_echo_and_transport_exception_cannot_reach_any_artifact_or_log(self):
        def echo(request):
            if request["host"] == INDEX:
                raise RuntimeError("synthetic failure " + TEST_KEY)
            if request["host"] == FED:
                body = rss((TEST_KEY, LINKS[FED], PUBLISHED)).replace(b"OnlyFor", b"&#79;nlyFor")
                return 200, {"Content-Encoding": "gzip"}, gzip.compress(body)
            return success(request)

        output = io.StringIO()
        with redirect_stdout(output), redirect_stderr(output):
            receipt, paths = self.run_capture(echo)
        self.assertIsNone(paths)
        self.assertNotIn(TEST_KEY, json.dumps(receipt) + output.getvalue())
        for path in self.root.rglob("*"):
            if path.is_file():
                self.assertNotIn(TEST_KEY.encode(), path.read_bytes(), msg=path.name)

    def test_direct_and_injected_live_transport_are_rejected_before_dns(self):
        with self.assertRaisesRegex(Invalid, "^direct_live_transport_forbidden$"):
            daily._https_transport({})
        with self.assertRaises(Invalid):
            self.run_capture(daily._https_transport)
        self.assertFalse(self.journal_path.exists())
        codes = []

        def wrapped(request):
            try:
                return daily._https_transport(request)
            except Invalid as error:
                codes.append(str(error))
                raise

        try:
            self.run_capture(wrapped)
        except Invalid as error:
            self.assertEqual(str(error), "direct_live_transport_forbidden")
        self.assertTrue(codes)
        self.assertEqual(set(codes), {"direct_live_transport_forbidden"})
        self.dns.assert_not_called()
        self.sock.assert_not_called()

    def test_live_mode_rejects_each_custom_input_before_journal(self):
        self.environment[daily.KEY_ENV_VAR] = TEST_KEY
        for parameter, value in {"authorize_fn": lambda: SNAPSHOT, "clock": lambda: NOW,
                                 "journal_path": self.journal_path, "api_key": TEST_KEY}.items():
            with self.subTest(parameter=parameter), patch.object(daily, "DailyLiveJournal") as journal, \
                 patch.object(daily, "_verify_live_preprobe", return_value=SNAPSHOT):
                with self.assertRaises(Invalid):
                    daily.run_first_daily(snapshot_id=SNAPSHOT, allow_network=True, **{parameter: value})
                journal.assert_not_called()
        self.dns.assert_not_called()

    def test_live_mode_requires_explicit_network_opt_in(self):
        self.environment[daily.KEY_ENV_VAR] = TEST_KEY
        with patch.object(daily, "_verify_live_preprobe", return_value=SNAPSHOT), \
             patch.object(daily, "DailyLiveJournal") as journal, self.assertRaises(Invalid):
            daily.run_first_daily(snapshot_id=SNAPSHOT, allow_network=False)
        journal.assert_not_called()
        self.dns.assert_not_called()

    def test_live_mode_refuses_each_forbidden_environment_even_when_empty(self):
        self.environment[daily.KEY_ENV_VAR] = TEST_KEY
        for name in ("CI", "GITHUB_ACTIONS", "SSLKEYLOGFILE"):
            with self.subTest(name=name), patch.dict(self.environment, {name: ""}), \
                 patch.object(daily, "_verify_live_preprobe", return_value=SNAPSHOT):
                with patch.object(daily, "DailyLiveJournal") as journal, self.assertRaises(Invalid):
                    daily.run_first_daily(snapshot_id=SNAPSHOT, allow_network=True)
                journal.assert_not_called()
        self.dns.assert_not_called()

    def test_live_mode_requires_nonblank_key_before_index_reservation(self):
        for mapping in ({}, {daily.KEY_ENV_VAR: ""}, {daily.KEY_ENV_VAR: "   "}):
            with self.subTest(mapping=mapping), patch.dict(self.environment, mapping, clear=True), \
                 patch.object(daily, "_verify_live_preprobe", return_value=SNAPSHOT), \
                 patch.object(daily.DailyLiveJournal, "_reserve") as reserve:
                with self.assertRaisesRegex(Invalid, "^missing_data369_api_key$"):
                    daily.run_first_daily(snapshot_id=SNAPSHOT, allow_network=True)
                reserve.assert_not_called()
                self.assertFalse(daily.DailyLiveJournal.default_path().exists())
        self.dns.assert_not_called()

    def test_failed_live_preprobe_blocks_key_access_and_journal_creation(self):
        protected = KeyReadForbidden({daily.KEY_ENV_VAR: TEST_KEY})
        with patch.object(os, "environ", protected), patch.object(daily, "DailyLiveJournal") as journal, \
             patch.object(daily, "_verify_live_preprobe", side_effect=Invalid("missing_snapshot_authorization")):
            with self.assertRaisesRegex(Invalid, "missing_snapshot_authorization"):
                daily.run_first_daily(snapshot_id=SNAPSHOT, allow_network=True)
            journal.assert_not_called()
        self.dns.assert_not_called()

    def test_capture_authority_keyless_news_resume_and_nvidia_scope(self):
        request = daily._request_for("core_news:fed_press", NOW)
        with patch.object(daily, "_https_transport", wraps=daily._https_transport) as https:
            for transport in (None, https):
                with self.subTest(transport=transport), self.assertRaisesRegex(Invalid, "^direct_live_transport_forbidden$"):
                    daily._capture_body(request, transport=transport)
            https.assert_not_called()
        self.dns.assert_not_called()
        self.sock.assert_not_called()

        def interrupt_last_index(request, **kwargs):
            if request["symbol"] == daily.INDEX_SYMBOLS[-1]:
                raise KeyboardInterrupt
            return success(request)

        options = dict(snapshot_id=SNAPSHOT, allow_network=True, store_dir=self.store_dir, output_dir=self.output_dir)
        with self.subTest(resume="news and final retries"), \
             patch.object(daily, "_verify_live_preprobe", return_value=SNAPSHOT), patch.object(daily, "utc_now", return_value=NOW):
            self.environment[daily.KEY_ENV_VAR] = " " + TEST_KEY + " "
            with patch.object(daily, "_https_transport", side_effect=interrupt_last_index) as indices:
                with self.assertRaises(KeyboardInterrupt):
                    daily.run_first_daily(**options)
            targets = [f"index:{symbol}" for symbol in daily.INDEX_SYMBOLS]
            self.assertEqual([call.args[0]["target"] for call in indices.call_args_list], targets)
            for call in indices.call_args_list:
                self.assertEqual(call.kwargs, {"_token": daily._LIVE_DISPATCH_TOKEN, "api_key": TEST_KEY})
            records = json.loads(daily.DailyLiveJournal.default_path().read_bytes())["records"]
            self.assertEqual(set(records), set(targets))
            self.assertEqual(records[targets[-1]]["outcome"]["status"], "interrupted_or_in_progress")

            with patch.object(os, "environ", KeyReadForbidden()), \
                 patch.object(daily, "_https_transport", side_effect=lambda req, **kwargs: success(req)) as news:
                receipt, _ = daily.run_first_daily(**options)
            self.assertEqual([call.args[0]["host"] for call in news.call_args_list], [CNINFO, FED, HKEX, NV, SEC, BLS])
            for call in news.call_args_list:
                self.assertEqual(call.kwargs, {"_token": daily._LIVE_DISPATCH_TOKEN})
                self.assertNotIn("X-API-Key", call.args[0]["headers"])
            self.assertEqual(receipt["news_status"], "PASS")
            self.verify_terminal(receipt)

        external = rss((TITLES[NV], "https://outside.example/story", PUBLISHED))
        receipt, _ = self.response_for({NV: (200, {}, external)}, journal_path=self.folder / "nvidia-scope.json")
        self.assertEqual(receipt["final_retries"]["nvidia_ir"]["failure_code"], "out_of_scope_items")
        for count, host_class in ((1, "mixed"), (0, "none")):
            changed = deepcopy(receipt)
            changed["final_retries"]["nvidia_ir"].update(out_of_scope_items=count, out_of_scope_host_class=host_class)
            with self.subTest(count=count, host_class=host_class), self.assertRaises(Invalid):
                self.verify_terminal(changed)
        self.dns.assert_not_called()
        self.sock.assert_not_called()

    def test_live_preprobe_rechecks_before_each_reservation(self):
        self.environment[daily.KEY_ENV_VAR] = TEST_KEY
        events = []

        def authorize(snapshot_id, contract_path):
            self.assertEqual(snapshot_id, SNAPSHOT)
            self.assertEqual(str(contract_path).replace("\\", "/"), daily.DEFAULT_CONTRACT)
            events.append("preprobe")
            if "send" in events:
                raise Invalid("snapshot_changed")
            return SNAPSHOT

        def send(request, **_):
            events.append("send")
            return success(request)

        with patch.object(daily, "_verify_live_preprobe", side_effect=authorize), \
             patch.object(daily, "_https_transport", side_effect=send), patch.object(daily, "utc_now", return_value=NOW):
            with self.assertRaisesRegex(Invalid, "snapshot_changed"):
                daily.run_first_daily(snapshot_id=SNAPSHOT, allow_network=True, store_dir=self.store_dir,
                                      output_dir=self.output_dir)
        self.assertEqual(events, ["preprobe", "preprobe", "send", "preprobe"])
        self.dns.assert_not_called()
        self.sock.assert_not_called()

    def test_private_dns_for_approved_host_never_reaches_socket(self):
        self.dns.side_effect = None
        self.dns.return_value = [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("10.0.0.1", 443))]
        with self.assertRaisesRegex(Invalid, "private_dns"):
            daily._https_transport(fetch._request_for("fed_press", 1, NOW), _token=daily._LIVE_DISPATCH_TOKEN)
        self.dns.assert_called_once()
        self.sock.assert_not_called()

    def test_pinned_transport_keeps_the_key_on_the_index_connection_only(self):
        connection = Mock()
        response = SimpleNamespace(status=200, getheader=lambda _: None)
        connection.getresponse.side_effect = lambda: nullcontext(response)
        address = (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("8.8.8.8", 443))
        with patch.object(daily, "_resolve_public", return_value=[address]), \
             patch.object(daily, "_PinnedHTTPS", return_value=connection) as pinned, \
             patch.object(daily, "_read_bounded_response", return_value=b"sample"):
            for target in ("index:000001.SH", "core_news:fed_press", "final_retry:sec_edgar"):
                request = daily._request_for(target, NOW)
                daily._https_transport(request, _token=daily._LIVE_DISPATCH_TOKEN, api_key=TEST_KEY)
                host, pinned_address, _ = pinned.call_args.args
                self.assertEqual((host, pinned_address), (request["host"], address))
                headers = connection.request.call_args.kwargs["headers"]
                if host == INDEX:
                    self.assertEqual(headers["X-API-Key"], TEST_KEY)
                else:
                    self.assertNotIn(TEST_KEY, repr(headers))
                self.assertNotIn(TEST_KEY, repr(request))
        self.dns.assert_not_called()
        self.sock.assert_not_called()

    def test_redirect_refused_without_consuming_another_request(self):
        seen = []

        def redirect(request):
            seen.append(request["host"])
            if request["host"] == SEC:
                return 302, {"Location": "https://elsewhere.example/private"}, b""
            return success(request)

        receipt, _ = self.run_capture(redirect)
        self.assertEqual((len(seen), seen.count(SEC)), (9, 1))
        self.assertNotIn("elsewhere.example", seen)
        self.assertEqual(receipt["final_retries"]["sec_edgar"]["status"], "permanently_abandoned")
        self.assertNotIn("elsewhere.example", json.dumps(receipt))

    def test_wire_and_decoded_bounds_and_incomplete_streams(self):
        limit = daily.MAX_FETCH_BYTES
        for encoding, payload in (("identity", b"A" * (limit + 1)), ("gzip", gzip.compress(b"A" * (limit + 1))),
                                  ("deflate", zlib.compress(b"A" * (limit + 1))),
                                  ("gzip", gzip.compress(b"sample")[:-1]), ("deflate", zlib.compress(b"sample")[:-1])):
            with self.subTest(encoding=encoding, length=len(payload)), self.assertRaises(Invalid):
                daily._response_body((200, {"Content-Encoding": encoding}, payload))
        for encoding, compress in (("gzip", gzip.compress), ("deflate", zlib.compress)):
            self.assertEqual(daily._response_body((200, {"Content-Encoding": encoding}, compress(b"A" * limit))), b"A" * limit)

    def test_nvidia_rejects_conflicting_links_and_unsafe_or_stale_items(self):
        row = (TITLES[NV], LINKS[NV], PUBLISHED)
        inputs = (rss(row, ("Conflicting title", LINKS[NV], PUBLISHED)),
                  rss((TITLES[NV], LINKS[NV] + "#fragment", PUBLISHED)),
                  rss((TITLES[NV], LINKS[NV] + "?track=1", PUBLISHED)),
                  rss((TITLES[NV], LINKS[NV], NOW + timedelta(days=1))),
                  rss((TITLES[NV], LINKS[NV], NOW - timedelta(days=32))),
                  b'<!DOCTYPE rss [<!ENTITY bad "x">]>' + rss(row),
                  b"\xff" + rss(row), b" " * 512_001)
        for index, body in enumerate(inputs):
            with self.subTest(index=index):
                receipt, paths = self.response_for({NV: (200, {}, body)},
                                                   journal_path=self.folder / f"nvidia-{index}.json")
                self.assertEqual(receipt["final_retries"]["nvidia_ir"]["status"], "permanently_abandoned")
                self.assertNotIn(LINKS[NV], Path(paths["markdown"]).read_text("utf-8"))

    def test_nvidia_out_of_scope_hosts_are_only_disclosed_as_classes(self):
        for index, (hosts, category) in enumerate([(["www.nvidia.com"], "nvidia_other_host"),
                                                   (["nvidia.com.example"], "third_party_host"),
                                                   (["foo.nvidia.com", "other.example"], "mixed")]):
            body = rss(*[(TITLES[NV], f"https://{host}/private?ref=fixture", PUBLISHED) for host in hosts])
            receipt, _ = self.response_for({NV: (200, {}, body)}, journal_path=self.folder / f"hosts-{index}.json")
            retry = receipt["final_retries"]["nvidia_ir"]
            self.assertEqual((retry["status"], retry["out_of_scope_host_class"]), ("permanently_abandoned", category))
            for host in hosts:
                self.assertNotIn(host, json.dumps(receipt))

    def test_bls_counts_only_valid_requested_series(self):
        for index, (body, count) in enumerate([
            (bls_data([BLS_SERIES[0], "WRONG"]), 1), (bls_data(["WRONG"]), 0),
            (dict(bls_data(), status="REQUEST_FAILED"), 0),
            ({"status": "REQUEST_SUCCEEDED", "Results": {"series": [
                {"seriesID": BLS_SERIES[0], "data": [{"year": "2026", "period": "M11", "value": "7"}]}
            ]}}, 0),
        ]):
            with self.subTest(index=index):
                receipt, paths = self.response_for({BLS: (200, {}, json_bytes(body))},
                                                   journal_path=self.folder / f"bls-{index}.json")
                record = receipt["final_retries"]["bls_macro"]
                self.assertEqual(record["status"], "macro_data_verified" if count else "permanently_abandoned")
                self.assertEqual(record["capability_type"], "macro_data")
                if count:
                    self.assertEqual(record["series_obtained"], count)
                self.assertIsNotNone(paths)

    def test_monthly_freshness_mixed_feed_and_private_part_three(self):
        for year, period, name, expected in (
            ("2025", "M01", "January", "permanently_abandoned"),
            ("2026", "M09", "September", "permanently_abandoned"),
            ("2026", "M10", "October", "macro_data_verified"),
            ("2026", "M11", "November", "macro_data_verified"),
            ("2026", "M12", "December", "macro_data_verified"),
        ):
            with self.subTest(bls_month=(year, period)):
                body = bls_data()
                for series in body["Results"]["series"]:
                    series["data"] = [dict(year=year, period=period, periodName=name, value="123.45")]
                receipt, _ = self.response_for({BLS: (200, {}, json_bytes(body))},
                                               journal_path=self.folder / f"monthly-{year}-{period}.json")
                self.verify_terminal(receipt)
                macro = receipt["final_retries"]["bls_macro"]
                self.assertEqual(macro["status"], expected)
                if expected == "permanently_abandoned":
                    self.assertEqual((macro["failure_code"], macro["series_obtained"]), ("stale_macro_series", 0))
                    self.assertIn("month", macro["failure_reason"])
                    self.assertIn(macro["failure_reason"], macro["abandoned_root_cause"])
                else:
                    self.assertEqual(macro["series_obtained"], 2)

        with self.subTest(bls_cutoff="January 31 UTC"):
            body = bls_data()
            cpi, payrolls = body["Results"]["series"]
            cpi["data"] = [dict(year="2026", period="M02", periodName="February", value="2"),
                           dict(year="2025", period="M11", periodName="November", value="1")]
            payrolls["data"] = [dict(year="2025", period="M10", periodName="October", value="3")]
            rows = daily._bls_snapshot(json_bytes(body), "2026-02-01T00:30:00+01:00")
            self.assertEqual([(r["series_id"], r["period"]) for r in rows], [(BLS_SERIES[0], "M11")])

        external = ("External item", "https://outside.example/story", PUBLISHED)
        approved = (TITLES[NV], LINKS[NV], PUBLISHED)
        for items, status, fresh in (((external,), "permanently_abandoned", 0),
                                     ((approved, external), "live_verified", 1)):
            journal = self.folder / f"nvidia-{status}.json"
            receipt, paths = self.response_for({NV: (200, {}, rss(*items))}, journal_path=journal)
            with self.subTest(nvidia_status=status):
                self.verify_terminal(receipt)
                outcome = json.loads(journal.read_bytes())["records"]["final_retry:nvidia_ir"]["outcome"]
                for row in (outcome, receipt["final_retries"]["nvidia_ir"]):
                    self.assertEqual((row["status"], row["fresh_items"]), (status, fresh))
                    self.assertEqual((row["out_of_scope_items"], row["out_of_scope_host_class"]), (1, "third_party_host"))
                self.assertNotIn("outside.example", json.dumps(receipt))
            for count, host_class in ((1, "none"), (0, "third_party_host"), (1, "unknown")):
                changed = deepcopy(receipt)
                changed["final_retries"]["nvidia_ir"].update(out_of_scope_items=count, out_of_scope_host_class=host_class)
                with self.subTest(status=status, count=count, host_class=host_class), self.assertRaises(Invalid):
                    self.verify_terminal(changed)

        markdown = Path(paths["markdown"]).read_text("utf-8").split("\n## 3. ", 1)[1]
        part3 = json.loads(Path(paths["json"]).read_bytes())["part3"]
        for kind, section in (("markdown", markdown), ("json", part3.values())):
            with self.subTest(part3=kind):
                self.assertIn("Sector and constituent analysis is unconfigured.", section)
                self.assertIn(MODEL_NOTICE, section)

    def test_terminal_validator_refuses_offline_evidence_and_false_eligibility(self):
        receipt, _ = self.run_capture()
        with self.assertRaises(Invalid):
            daily.validate_observation(receipt, SNAPSHOT, terminal=True)
        for key, value in {"snapshot_id": "b" * 64, "operation_id": "another", "total_requests_used": 10,
                           "status": "IN_PROGRESS", "dated_mvp_runs": 1, "zero_secrets_in_receipt": False,
                           "zero_raw_payloads_in_git": False, "product_model_enabled": True,
                           "telegram_delivery_enabled": True, "indices": {}, "core_news": {}, "final_retries": {}}.items():
            with self.subTest(key=key), self.assertRaises(Invalid):
                self.verify_terminal(dict(receipt, **{key: value}))
        mislabeled = deepcopy(receipt)
        mislabeled["final_retries"]["bls_macro"]["status"] = "live_verified"
        with self.assertRaises(Invalid):
            self.verify_terminal(mislabeled)
        with self.assertRaises(Invalid):
            daily.validate_observation(daily.pending(SNAPSHOT), SNAPSHOT, terminal=True)

    def test_validation_requires_failure_details_and_sanitizes_nested_strings(self):
        receipt, _ = self.response_for({SEC: (403, {}, b"")})
        for fresh in (498, 500):
            with self.subTest(source="nvidia_ir", fresh_items=fresh, out_of_scope_items=2):
                changed = deepcopy(receipt)
                changed["final_retries"]["nvidia_ir"].update(
                    fresh_items=fresh, out_of_scope_items=2, out_of_scope_host_class="mixed")
                if fresh == 498:
                    self.verify_terminal(changed)
                else:
                    with self.assertRaisesRegex(Invalid, "^invalid_target_result$"):
                        self.verify_terminal(changed)

        news_rejections = ("out_of_scope_items", "stale_macro_series", "wrong_symbol")
        cninfo_only = ("cninfo_null_announcements",)
        rejections = {
            **{f"index:{symbol}": ("out_of_scope_items", "stale_macro_series", "stale_items_only") + cninfo_only
               for symbol in daily.INDEX_SYMBOLS},
            "core_news:cninfo_disclosure": news_rejections,
            "core_news:fed_press": news_rejections + cninfo_only,
            "core_news:hkex_news": news_rejections + cninfo_only,
            "final_retry:sec_edgar": news_rejections + cninfo_only,
            "final_retry:nvidia_ir": cninfo_only,
            "final_retry:bls_macro": ("out_of_scope_items", "stale_items_only", "invalid_xml", "wrong_symbol")
                                     + cninfo_only,
        }
        for target, codes in rejections.items():
            row = daily._failed(target, "timeout")
            for code in codes:
                reason = daily._explanation(code)
                forged = dict(row, failure_code=code, failure_reason=reason)
                if "abandoned_root_cause" in forged:
                    forged["abandoned_root_cause"] = row["abandoned_root_cause"].replace(row["failure_reason"], reason)
                with self.subTest(target=target, code=code), self.assertRaisesRegex(Invalid, "^unknown_failure_code$"):
                    daily._validate_target_result(target, forged)

        target = "final_retry:bls_macro"
        request = daily._request_for(target, NOW)
        for phase, fallback in (("transport", "connection_error"), ("ingest", "invalid_feed")):
            with self.subTest(phase=phase), patch.object(daily, "_ingest", side_effect=Invalid("wrong_symbol")) as ingest:
                transport = Mock(side_effect=Invalid("wrong_symbol")) if phase == "transport" else success
                row = daily._collect(target, request, transport, lambda: NOW, lambda body: None, None, None)
                self.assertEqual(row["failure_code"], fallback)
                self.assertEqual(ingest.called, phase == "ingest")

        for key in ("failure_code", "failure_reason", "abandoned_root_cause"):
            for invalid in (None, ""):
                changed = deepcopy(receipt)
                changed["final_retries"]["sec_edgar"][key] = invalid
                with self.subTest(key=key, value=invalid), self.assertRaises(Invalid):
                    self.verify_terminal(changed)
        for leak in ("short", "http://example", "https://example", r"C:\private", "/Users/me",
                     "/home/me", "X-API-Key", "DATA369_API_KEY", "sk-test", "Cookie", "Authorization",
                     "Bearer abc", "<html>", "<?xml", "control\x00", "control\x1f", "control\x7f"):
            changed = deepcopy(receipt)
            row = changed["final_retries"]["sec_edgar"]
            row["abandoned_root_cause"] = leak if leak == "short" else "Unexpected fixture response contains " + leak
            with self.subTest(leak=leak), self.assertRaises(Invalid):
                self.verify_terminal(changed)
