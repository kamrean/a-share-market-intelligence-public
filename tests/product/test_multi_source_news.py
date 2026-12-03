"""Offline multi-source primary news tests using authored RSS/JSON payloads."""

from dataclasses import FrozenInstanceError, replace
from decimal import Decimal
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from xml.sax.saxutils import escape

from market_intelligence import gate
from market_intelligence.data369_daily import SYMBOLS
from market_intelligence.index_brief_369 import REQUIRED_SYMBOLS, IndexDailyBar, evaluate_369_market
from market_intelligence.models import MARKETS, Invalid, digest
from market_intelligence.multi_source_news import (
    CATEGORY_ORDER, MAX_BODY_BYTES, MAX_ITEMS, PER_SOURCE_MAX_ATTEMPTS, SOURCE_REGISTRY,
    MultiSourceNewsStore, SourceParseDiagnostic, evaluate_multi_source_news,
    parse_cninfo_announcements, parse_sec_edgar_submissions, parse_source_rss,
    render_multi_source_daily_brief, sanitize_multi_news_receipt,
)

SESSIONS = ("2026-06-11", "2026-06-12")
AS_OF = "2026-06-12T08:10:00Z"
RETRIEVED = "2026-06-12T08:05:00Z"
PUB_RFC = "Fri, 12 Jun 2026 06:30:00 GMT"
PUB_ISO = "2026-06-12T06:30:00Z"
PUB_MS = 1_781_245_800_000  # 2026-06-12T06:30:00Z
MODE = "synthetic_test"

FED_URL = "https://www.federalreserve.gov/newsevents/pressreleases/authored-policy.htm"
BLS_URL = "https://www.bls.gov/news.release/cpi.nr0.htm"
HKEX_URL = "https://www.hkex.com.hk/News/News-Release/2026/260612news?sc_lang=en"
NVDA_URL = "https://nvidianews.nvidia.com/news/authored-architecture-update"
SEC_URL = "https://www.sec.gov/Archives/edgar/data/1045810/000104581026000012/nvda-20260612.htm"
CNINFO_URL = "https://static.cninfo.com.cn/finalpage/2026-06-12/1220000001.PDF"


def rss(*entries):
    return ('<?xml version="1.0" encoding="UTF-8"?>'
            '<rss version="2.0" xmlns:atom="http://www.w3.org/2005/Atom"><channel>'
            '<title>Authored feed</title><atom:link href="https://example.test/feed" rel="self"/>'
            + "".join(entries) + '</channel></rss>').encode()


def rss_item(title, url, date=PUB_RFC):
    return f"<item><title>{escape(title)}</title><link>{escape(url)}</link><pubDate>{escape(date)}</pubDate></item>"


def sec_json(*rows, cik="0001045810", name="Authored Semiconductor Corp"):
    acc, form, dt, doc = zip(*rows) if rows else ((), (), (), ())
    return json.dumps({"cik": cik, "name": name, "filings": {"recent": {
        "accessionNumber": list(acc), "form": list(form),
        "acceptanceDateTime": list(dt), "primaryDocument": list(doc),
    }}}).encode()


def cninfo_json(*rows):
    return json.dumps({"announcements": list(rows)}).encode()


def cninfo_row(code="000001", name="平安银行", title="2026年半年度<em>业绩</em>预告",
               ts=PUB_MS, rel="finalpage/2026-06-12/1220000001.PDF"):
    return {"secCode": code, "secName": name, "announcementTitle": title,
            "announcementTime": ts, "adjunctUrl": rel}


def complete_market():
    calendar = gate.Calendar("authored-multi-calendar", tuple(
        gate.Session(exchange, "Asia/Shanghai", day, f"{day}T15:00:00+08:00")
        for exchange in ("SSE", "SZSE") for day in SESSIONS
    ))
    bars = tuple(IndexDailyBar(symbol, SYMBOLS[symbol], MARKETS[symbol][0], day, Decimal(close),
                               RETRIEVED, AS_OF, MODE, digest(b"authored index"))
                 for symbol in REQUIRED_SYMBOLS for day, close in zip(SESSIONS, (101, 102)))
    return evaluate_369_market(SESSIONS, AS_OF, calendar, bars=bars)


class MultiSourceNewsTests(unittest.TestCase):
    def assert_blocked(self, assessment, reason, conflicts=0):
        self.assertEqual((assessment["news_status"], assessment["empty_day"],
                          assessment["publishable"], assessment["live_verified"]),
                         ("BLOCK", False, False, False))
        self.assertEqual(assessment["reasons"], [reason])
        self.assertEqual((assessment["fresh_count"], assessment["conflicting_count"]), (0, conflicts))
        with self.assertRaises(Invalid) as caught:
            render_multi_source_daily_brief(complete_market(), assessment)
        self.assertEqual(str(caught.exception), "publication_blocked:" + reason)

    def test_all_six_sources_round_trip_sqlite_grouped_brief_and_sanitized_receipt(self):
        self.assertEqual(PER_SOURCE_MAX_ATTEMPTS, 3)
        self.assertEqual(set(SOURCE_REGISTRY), {
            "fed_press", "bls_macro", "hkex_news", "nvidia_ir", "sec_edgar", "cninfo_disclosure",
        })
        batches = [
            parse_source_rss("fed_press", rss(rss_item("Authored Fed statement", FED_URL)), retrieved_at=RETRIEVED),
            parse_source_rss("bls_macro", rss(rss_item("Authored CPI release", BLS_URL)), retrieved_at=RETRIEVED),
            parse_source_rss("hkex_news", rss(rss_item("Authored Stock Connect update", HKEX_URL)), retrieved_at=RETRIEVED),
            parse_source_rss("nvidia_ir", rss(rss_item("Authored GPU release", NVDA_URL)), retrieved_at=RETRIEVED),
            parse_sec_edgar_submissions(sec_json(
                ("0001045810-26-000012", "8-K", "2026-06-12T06:30:00.000Z", "nvda-20260612.htm"),
                ("0001045810-26-000011", "4", "2026-06-12T06:00:00.000Z", "form4.xml"),
            ), retrieved_at=RETRIEVED),
            parse_cninfo_announcements(cninfo_json(cninfo_row()), retrieved_at=RETRIEVED),
        ]
        self.assertEqual(batches[4][0].out_of_scope_items, 1)
        self.assertEqual(batches[5][1][0].title, "[000001 平安银行] 2026年半年度业绩预告")
        with TemporaryDirectory() as temp:
            path = Path(temp) / "all-six.sqlite3"
            with MultiSourceNewsStore(path) as db:
                for diag, rows in batches:
                    self.assertEqual(diag.status, "parsed")
                    db.put_items(rows, diagnostic=diag)
            with MultiSourceNewsStore(path) as db:
                loaded = db.load_items(run_mode=MODE, as_of=AS_OF)
                taints = db.load_taints(run_mode=MODE, as_of=AS_OF)
                confs = db.load_conflicts(run_mode=MODE, as_of=AS_OF)
        self.assertEqual((len(loaded), taints, confs), (6, (), ()))
        news = evaluate_multi_source_news(
            AS_OF, items=loaded, diagnostics=[d for d, _ in batches],
            tainted_digests=iter(taints), conflict_digests=iter(confs),
            required_sources=tuple(SOURCE_REGISTRY),
        )
        self.assertEqual((news["news_status"], news["empty_day"], news["publishable"],
                          news["live_verified"], news["fresh_count"], news["degraded_sources"]),
                         ("PASS", False, True, False, 6, []))
        categories = [row["category"] for row in news["fresh_items"]]
        self.assertEqual(categories, [c for c in CATEGORY_ORDER for _ in range(categories.count(c))])
        brief = render_multi_source_daily_brief(complete_market(), news, sector_notes=("Authored sector note",))
        part1, part2, part3 = brief["parts"]
        self.assertTrue(part1.startswith("1. Sourced news"))
        for expected in (FED_URL, BLS_URL, HKEX_URL, NVDA_URL, SEC_URL, CNINFO_URL, "2026年半年度业绩预告"):
            self.assertIn(expected, part1)
        self.assertTrue(part2.startswith("2. Indices") and part3.startswith("3. Sectors"))
        receipt = sanitize_multi_news_receipt(news)
        self.assertEqual(len(receipt["item_digests"]), 6)
        self.assertEqual(set(receipt["source_statuses"]), set(SOURCE_REGISTRY))
        for secret in (FED_URL, BLS_URL, HKEX_URL, NVDA_URL, SEC_URL, CNINFO_URL,
                       "Authored Fed statement", "Authored CPI release", "平安银行", "业绩预告"):
            self.assertNotIn(secret, json.dumps(receipt, ensure_ascii=False))
        news["reasons"].append("Authored Fed statement")
        news["source_statuses"]["fed_press"]["reasons"].append(FED_URL)
        self.assertEqual(receipt["reasons"], [])
        self.assertEqual(receipt["source_statuses"]["fed_press"]["reasons"], [])

    def test_partial_source_degradation_and_required_source_enforcement(self):
        d_fed, r_fed = parse_source_rss("fed_press", rss(rss_item("Authored Fed", FED_URL)), retrieved_at=RETRIEVED)
        d_hkex, r_hkex = parse_source_rss("hkex_news", b"<rss><channel>", retrieved_at=RETRIEVED)
        d_cn, r_cn = parse_cninfo_announcements(b"{not-json", retrieved_at=RETRIEVED)
        self.assertEqual((d_hkex.status, d_cn.status), ("invalid_xml", "invalid_json"))
        news = evaluate_multi_source_news(AS_OF, items=r_fed + r_hkex + r_cn, diagnostics=(d_fed, d_hkex, d_cn))
        self.assertEqual((news["news_status"], news["publishable"], news["degraded_sources"], news["reasons"]),
                         ("PASS", True, ["cninfo_disclosure", "hkex_news"], ["partial_source_degradation"]))
        part1 = render_multi_source_daily_brief(complete_market(), news)["parts"][0]
        self.assertIn("Degraded or unavailable news sources disclosed: cninfo_disclosure, hkex_news.", part1)
        receipt = sanitize_multi_news_receipt(news)
        self.assertEqual(receipt["degraded_sources"], ["cninfo_disclosure", "hkex_news"])
        blocked = evaluate_multi_source_news(AS_OF, items=r_fed, diagnostics=(d_fed, d_hkex), required_sources=("hkex_news",))
        self.assert_blocked(blocked, "required_source_unavailable")

    def test_reloaded_rejected_or_stale_source_discloses_degradation_without_diagnostics(self):
        _, fed = parse_source_rss("fed_press", rss(rss_item("Healthy Fed", FED_URL)), retrieved_at=RETRIEVED)
        for entry, reason, stale in (
            (rss_item("", BLS_URL), "rejected_feed", 0),
            (rss_item("Old release", BLS_URL, date="Sun, 10 May 2026 08:10:00 GMT"), "missing_news_evidence", 1),
        ):
            with self.subTest(reason=reason), TemporaryDirectory() as temp:
                diag, bls = parse_source_rss("bls_macro", rss(entry), retrieved_at=RETRIEVED)
                path = Path(temp) / "degradation.sqlite3"
                with MultiSourceNewsStore(path) as writer:
                    writer.put_items(fed)
                    writer.put_items(bls, diagnostic=diag)
                with MultiSourceNewsStore(path) as reader:
                    news = evaluate_multi_source_news(
                        AS_OF, items=reader.load_items(run_mode=MODE, as_of=AS_OF),
                        tainted_digests=reader.load_taints(run_mode=MODE, as_of=AS_OF),
                        conflict_digests=reader.load_conflicts(run_mode=MODE, as_of=AS_OF))
                self.assertEqual((news["news_status"], news["degraded_sources"], news["reasons"]),
                                 ("PASS", ["bls_macro"], ["partial_source_degradation"]))
                status = news["source_statuses"]["bls_macro"]
                self.assertEqual((status["reasons"], status["stale_count"]), ([reason], stale))
                self.assertEqual(news["stale_count"], stale)
                self.assertEqual(sanitize_multi_news_receipt(news)["stale_count"], stale)

    def test_stale_count_survives_degraded_source_diagnostics(self):
        _, fed = parse_source_rss("fed_press", rss(rss_item("Healthy Fed", FED_URL)), retrieved_at=RETRIEVED)
        parsed, bls = parse_source_rss(
            "bls_macro", rss(rss_item("Old release", BLS_URL, date="Sun, 10 May 2026 08:10:00 GMT")),
            retrieved_at=RETRIEVED)
        failed, _ = parse_source_rss("bls_macro", b"<rss>", retrieved_at=RETRIEVED)
        empty, _ = parse_source_rss("bls_macro", rss(), retrieved_at=RETRIEVED)
        for label, diagnostics, reason in (
            ("no diagnostic", (), "missing_news_evidence"),
            ("invalid XML", (failed,), "invalid_xml"),
            ("digest mismatch", (replace(parsed, accepted_digests=(digest(b"other item"),)),), "missing_news_evidence"),
            ("inconsistent empty feed", (replace(empty, rejected_items=1),), "missing_news_evidence"),
        ):
            with self.subTest(case=label):
                assessment = evaluate_multi_source_news(AS_OF, items=fed + bls, diagnostics=diagnostics)
                status = assessment["source_statuses"]["bls_macro"]
                self.assertEqual((assessment["news_status"], assessment["fresh_count"]), ("PASS", 1))
                self.assertEqual((status["status"], status["reasons"]), ("degraded", [reason]))
                self.assertEqual(status["stale_count"], 1)
                self.assertEqual(assessment["stale_count"], 1)
                self.assertEqual(sanitize_multi_news_receipt(assessment)["stale_count"], 1)

    def test_qualifying_empty_day_and_partial_feed_sqlite_reload_block(self):
        d_empty, r_empty = parse_source_rss("bls_macro", rss(), retrieved_at=RETRIEVED)
        news = evaluate_multi_source_news(AS_OF, items=r_empty, diagnostics=(d_empty,))
        self.assertEqual((news["news_status"], news["empty_day"], news["reasons"]), ("PASS", True, ["empty_news_day"]))
        part1 = render_multi_source_daily_brief(complete_market(), news)["parts"][0]
        self.assertIn("No fresh sourced primary news within window; empty material-news day disclosed.", part1)
        self.assert_blocked(evaluate_multi_source_news(AS_OF), "missing_news_evidence")
        stale_body = rss(rss_item("Old release", BLS_URL, date="Sun, 10 May 2026 08:10:00 GMT"),
                         rss_item("", "https://www.bls.gov/news.release/empsit.nr0.htm"))
        p_diag, p_rows = parse_source_rss("bls_macro", stale_body, retrieved_at=RETRIEVED)
        with TemporaryDirectory() as temp:
            path = Path(temp) / "partial-multi.sqlite3"
            with MultiSourceNewsStore(path) as db:
                db.put_items(p_rows, diagnostic=p_diag)
            with MultiSourceNewsStore(path) as db:
                reloaded = db.load_items(run_mode=MODE, as_of=AS_OF)
                taints = db.load_taints(run_mode=MODE, as_of=AS_OF)
                confs = db.load_conflicts(run_mode=MODE, as_of=AS_OF)
            self.assert_blocked(
                evaluate_multi_source_news(AS_OF, items=reloaded, tainted_digests=iter(taints), conflict_digests=iter(confs)),
                "missing_news_evidence")
            self.assert_blocked(
                evaluate_multi_source_news(AS_OF, items=reloaded, diagnostics=(p_diag,),
                                           tainted_digests=iter(taints), conflict_digests=iter(confs)),
                "missing_news_evidence")

    def test_any_source_conflict_hard_blocks_whole_brief_across_sqlite_followups(self):
        d_fed, r_fed = parse_source_rss("fed_press", rss(rss_item("Healthy Fed", FED_URL)), retrieved_at=RETRIEVED)
        c_diag, c_rows = parse_cninfo_announcements(cninfo_json(
            cninfo_row(title="公告标题A"), cninfo_row(title="公告标题B"),
        ), retrieved_at=RETRIEVED)
        self.assertEqual((c_diag.status, c_diag.conflicting_items, c_rows), ("conflicting_feed", 2, ()))
        for label, followup in (("empty", parse_cninfo_announcements(cninfo_json(), retrieved_at=AS_OF)),
                                ("other_source_only", (d_fed, r_fed))):
            f_diag, f_rows = followup
            with self.subTest(followup=label), TemporaryDirectory() as temp:
                path = Path(temp) / "conflict-multi.sqlite3"
                with MultiSourceNewsStore(path) as db:
                    db.put_items(c_rows, diagnostic=c_diag)
                    db.put_items(r_fed, diagnostic=d_fed)
                    db.put_items(f_rows, diagnostic=f_diag)
                with MultiSourceNewsStore(path) as db:
                    loaded = db.load_items(run_mode=MODE, as_of=AS_OF)
                    taints = db.load_taints(run_mode=MODE, as_of=AS_OF)
                    confs = db.load_conflicts(run_mode=MODE, as_of=AS_OF)
                self.assertIn(("cninfo_disclosure", digest(CNINFO_URL)), confs)
                diags = (d_fed,) if label == "other_source_only" else (d_fed, f_diag)
                self.assert_blocked(
                    evaluate_multi_source_news(AS_OF, items=loaded, diagnostics=diags,
                                               tainted_digests=iter(taints), conflict_digests=iter(confs)),
                    "conflicting_news_evidence", conflicts=1)

    def test_cross_capture_fragment_and_malformed_taints_block_in_both_orders_without_false_positives(self):
        for frag in ("#section", "#section?detail"):
            d1, r1 = parse_source_rss("hkex_news", rss(
                rss_item("First HKEX", HKEX_URL + frag),
                rss_item("Valid HKEX", "https://www.hkex.com.hk/News/News-Release/2026/260612other?sc_lang=zh-HK"),
            ), retrieved_at=RETRIEVED)
            d2, r2 = parse_source_rss("hkex_news", rss(rss_item("Second HKEX", HKEX_URL)), retrieved_at=AS_OF)
            for order in (((d1, r1), (d2, r2)), ((d2, r2), (d1, r1))):
                with self.subTest(frag=frag, first=order[0][0].retrieved_at), TemporaryDirectory() as temp:
                    path = Path(temp) / "hkex-taint.sqlite3"
                    with MultiSourceNewsStore(path) as db:
                        for d, rows in order:
                            db.put_items(rows, diagnostic=d)
                    with MultiSourceNewsStore(path) as db:
                        loaded = db.load_items(run_mode=MODE, as_of=AS_OF)
                        taints = db.load_taints(run_mode=MODE, as_of=AS_OF)
                        confs = db.load_conflicts(run_mode=MODE, as_of=AS_OF)
                    self.assertIn(("hkex_news", digest(HKEX_URL)), taints)
                    self.assert_blocked(
                        evaluate_multi_source_news(AS_OF, items=loaded, diagnostics=(d2,),
                                                   tainted_digests=iter(taints), conflict_digests=iter(confs)),
                        "conflicting_news_evidence", conflicts=1)
        m_diag, m_rows = parse_source_rss("nvidia_ir", rss(
            rss_item("Valid NVDA", NVDA_URL),
            rss_item("Bad date", "https://investor.nvidia.com/news/other", date="invalid"),
        ), retrieved_at=RETRIEVED)
        with TemporaryDirectory() as temp:
            path = Path(temp) / "mixed-nvda.sqlite3"
            with MultiSourceNewsStore(path) as db:
                db.put_items(m_rows, diagnostic=m_diag)
            with MultiSourceNewsStore(path) as db:
                loaded = db.load_items(run_mode=MODE, as_of=AS_OF)
                taints = db.load_taints(run_mode=MODE, as_of=AS_OF)
                confs = db.load_conflicts(run_mode=MODE, as_of=AS_OF)
            self.assertEqual((len(taints), confs), (1, ()))
            passed = evaluate_multi_source_news(AS_OF, items=loaded, diagnostics=(m_diag,),
                                                tainted_digests=iter(taints), conflict_digests=iter(confs))
            self.assertEqual((passed["news_status"], passed["fresh_count"], passed["conflicting_count"]), ("PASS", 1, 0))

    def test_sqlite_upsert_keeps_earliest_retrieval_across_reopened_connections(self):
        _, timely = parse_source_rss("bls_macro", rss(rss_item("Authored CPI", BLS_URL)),
                                     retrieved_at="2026-06-12T16:06:00+08:00")
        _, late = parse_source_rss("bls_macro", rss(rss_item("Authored CPI", BLS_URL, date="Fri, 12 Jun 2026 02:30:00 -0400")),
                                   retrieved_at="2026-06-12T04:15:00-04:00")
        for first, second in ((timely, late), (late, timely)):
            with self.subTest(first=first[0].retrieved_at), TemporaryDirectory() as temp:
                path = Path(temp) / "upsert-multi.sqlite3"
                with MultiSourceNewsStore(path) as db:
                    db.put_items(first)
                with MultiSourceNewsStore(path) as db:
                    self.assertEqual(db.load_items(run_mode=MODE, as_of=AS_OF), timely if first == timely else ())
                    db.put_items(second)
                with MultiSourceNewsStore(path) as db:
                    self.assertEqual(db.load_items(run_mode=MODE), timely)
                    self.assertEqual(db.load_items(run_mode=MODE, as_of=AS_OF), timely)

    def test_sec_edgar_and_cninfo_parsers_reject_unsafe_inputs_and_enforce_invariants(self):
        for bad in (b"", b" " * (MAX_BODY_BYTES + 1), b"\xff", b"[]", b'{"cik":"NaN"}',
                    b'{"cik":"0001045810","name":"Corp","filings":{"recent":{"accessionNumber":["1"],"form":[]}}}'):
            with self.subTest(sec_bad=bad[:40]):
                diag, rows = parse_sec_edgar_submissions(bad, retrieved_at=RETRIEVED)
                self.assertEqual(rows, ())
                self.assertIn(diag.status, ("invalid_body", "invalid_encoding", "invalid_json", "invalid_feed"))
        d_sec, r_sec = parse_sec_edgar_submissions(sec_json(
            ("0001045810-26-000012", "8-K", "2026-06-12T08:05:01Z", "future.htm"),
            ("0001045810-26-000012", "8-K", "2026-06-12T06:30:00Z", "../escape.htm"),
        ), retrieved_at=RETRIEVED)
        self.assertEqual((d_sec.status, d_sec.rejected_items, r_sec), ("rejected_feed", 2, ()))
        for row in (
            cninfo_row(title="<script>bad</script>"),
            cninfo_row(title="<em></em>"),
            cninfo_row(name="   "),
            cninfo_row(rel="/leading-slash.PDF"),
            cninfo_row(rel="finalpage/../escape.PDF"),
            cninfo_row(rel="finalpage/notice.html"),
            cninfo_row(ts=PUB_MS + 10_000_000),
            cninfo_row(ts=True),
            cninfo_row(ts=946_684_800_000),
        ):
            with self.subTest(cninfo_row=row):
                diag, rows = parse_cninfo_announcements(cninfo_json(row), retrieved_at=RETRIEVED)
                self.assertEqual((diag.status, diag.rejected_items, rows), ("rejected_feed", 1, ()))

    def test_sec_allowed_forms_override_can_narrow_scope(self):
        body = sec_json(("0001045810-26-000012", "8-K", PUB_ISO, "nvda-20260612.htm"),
                        ("0001045810-26-000011", "10-Q", PUB_ISO, "quarterly.htm"))
        with self.assertRaisesRegex(Invalid, "^invalid_allowed_forms$"):
            parse_sec_edgar_submissions(body, retrieved_at=RETRIEVED, allowed_forms=("4",))
        diag, rows = parse_sec_edgar_submissions(body, retrieved_at=RETRIEVED, allowed_forms=("8-K",))
        self.assertEqual((diag.status, diag.out_of_scope_items, [r.item_url for r in rows]), ("parsed", 1, [SEC_URL]))

    def test_non_pdf_cninfo_url_rejected_by_item_renderer_and_receipt(self):
        _, rows = parse_cninfo_announcements(cninfo_json(cninfo_row()), retrieved_at=RETRIEVED)
        url = "https://static.cninfo.com.cn/finalpage/notice.html"
        with self.subTest(boundary="item"), self.assertRaises(Invalid):
            replace(rows[0], item_url=url)
        news = evaluate_multi_source_news(AS_OF, items=rows)
        news["fresh_items"][0]["item_url"] = url
        with self.subTest(boundary="renderer"), self.assertRaisesRegex(Invalid, "^publication_blocked:invalid_news_assessment$"):
            render_multi_source_daily_brief(complete_market(), news)
        with self.subTest(boundary="receipt"), self.assertRaises(Invalid):
            sanitize_multi_news_receipt(news)

    def test_rss_security_query_allowlist_and_store_boundaries_fail_closed(self):
        d_xxe, _ = parse_source_rss("fed_press", b"<!DOCTYPE rss><rss version='2.0'><channel><title>x</title></channel></rss>", retrieved_at=RETRIEVED)
        self.assertEqual(d_xxe.status, "unsafe_xml")
        d_nov, _ = parse_source_rss("fed_press", b"<rss><channel><title>x</title></channel></rss>", retrieved_at=RETRIEVED)
        self.assertEqual(d_nov.status, "invalid_feed")
        for sid, bad_url in (
            ("fed_press", FED_URL + "?sc_lang=en"),
            ("hkex_news", "https://www.hkex.com.hk/News/a?sc_lang=evil"),
            ("hkex_news", "https://www.hkex.com.hk/News/a?"),
            ("bls_macro", "https://www.bls.gov/news.release/../cpi.nr0.htm"),
            ("nvidia_ir", "https://nvidianews.nvidia.com/no\u00a0tice"),
        ):
            with self.subTest(sid=sid, bad_url=bad_url):
                d, r = parse_source_rss(sid, rss(rss_item("Authored", bad_url)), retrieved_at=RETRIEVED)
                self.assertEqual((d.status, r), ("rejected_feed", ()))
        with self.assertRaisesRegex(Invalid, "unsupported_source_format"):
            parse_source_rss("sec_edgar", rss(), retrieved_at=RETRIEVED)
        in_repo = Path(__file__).resolve().parents[2] / "p4multi-forbidden.sqlite3"
        with self.assertRaisesRegex(Invalid, "outside checkout"):
            MultiSourceNewsStore(in_repo)
        self.assertFalse(in_repo.exists())

    def test_renderer_sanitizer_and_model_reject_forged_inputs(self):
        d_fed, r_fed = parse_source_rss("fed_press", rss(rss_item("Authored Fed", FED_URL)), retrieved_at=RETRIEVED)
        with self.assertRaises(FrozenInstanceError):
            r_fed[0].tier = "B"
        with self.assertRaises(Invalid):
            replace(r_fed[0], category="us_tech")
        news = evaluate_multi_source_news(AS_OF, items=r_fed, diagnostics=(d_fed,))
        market = complete_market()
        row = news["fresh_items"][0]
        for forged in (
            dict(news, publishable=False),
            dict(news, live_verified=True),
            dict(news, conflicting_count=1),
            dict(news, degraded_sources=["unknown_src"]),
            dict(news, source_statuses={"fed_press": {"status": "BLOCK", "conflicting_count": 1}}),
            dict(news, fresh_items=[row, dict(row, title="Dup URL")]),
            dict(news, fresh_items=[dict(row, published_at="2026-05-10T08:10:00Z")]),
        ):
            with self.subTest(forged=forged), self.assertRaisesRegex(
                    Invalid, "^publication_blocked:invalid_news_assessment$"):
                render_multi_source_daily_brief(market, forged)
        for bad in (
            dict(news, live_verified=True),
            dict(news, reasons=[FED_URL]),
            dict(news, degraded_sources=["fed_press", "fed_press"]),
            dict(news, fresh_items=[dict(row, item_url="https://example.test/notice")]),
        ):
            with self.subTest(bad=bad), self.assertRaises(Invalid):
                sanitize_multi_news_receipt(bad)
        _, live_rows = parse_source_rss("fed_press", rss(rss_item("Authored Fed", FED_URL)),
                                        retrieved_at=RETRIEVED, run_mode="live_observation")
        live_news = evaluate_multi_source_news(AS_OF, items=live_rows, run_mode="live_observation")
        with self.assertRaisesRegex(Invalid, "^publication_blocked:mismatched_run_mode$"):
            render_multi_source_daily_brief(market, live_news)
        with self.assertRaisesRegex(Invalid, "^duplicate_source_diagnostic$"):
            evaluate_multi_source_news(AS_OF, items=r_fed, diagnostics=(d_fed, d_fed))
        self.assertEqual(MAX_ITEMS, 500)

    def test_sec_edgar_fragment_and_intra_feed_conflicts_block_across_reopened_store(self):
        d_conf, r_conf = parse_sec_edgar_submissions(sec_json(
            ("0001045810-26-000012", "8-K", "2026-06-12T06:30:00Z", "nvda-20260612.htm"),
            ("0001045810-26-000012", "8-K", "2026-06-12T06:30:00Z", "nvda-20260612.htm#sec1"),
        ), retrieved_at=RETRIEVED)
        self.assertEqual((d_conf.status, r_conf), ("conflicting_feed", ()))
        d_clean, r_clean = parse_sec_edgar_submissions(sec_json(
            ("0001045810-26-000013", "10-Q", "2026-06-12T06:35:00Z", "nvda-q2.htm"),
        ), retrieved_at=AS_OF)
        with TemporaryDirectory() as temp:
            path = Path(temp) / "sec-conflict.sqlite3"
            with MultiSourceNewsStore(path) as db:
                db.put_items(r_conf, diagnostic=d_conf)
                db.put_items(r_clean, diagnostic=d_clean)
            with MultiSourceNewsStore(path) as db:
                loaded = db.load_items(run_mode=MODE, as_of=AS_OF)
                taints = db.load_taints(run_mode=MODE, as_of=AS_OF)
                confs = db.load_conflicts(run_mode=MODE, as_of=AS_OF)
            self.assertIn(("sec_edgar", digest(SEC_URL)), confs)
            self.assert_blocked(
                evaluate_multi_source_news(AS_OF, items=loaded, diagnostics=(d_clean,),
                                           tainted_digests=iter(taints), conflict_digests=iter(confs)),
                "conflicting_news_evidence", conflicts=1)

    def test_cninfo_fragment_collision_and_cross_capture_title_conflict_block(self):
        d1, r1 = parse_cninfo_announcements(cninfo_json(
            cninfo_row(title="公告初版"),
        ), retrieved_at=RETRIEVED)
        d2, r2 = parse_cninfo_announcements(cninfo_json(
            cninfo_row(title="公告修订版", rel="finalpage/2026-06-12/1220000001.PDF#p1"),
            cninfo_row(code="600519", name="贵州茅台", title="正常公告", rel="finalpage/2026-06-12/1220000002.PDF"),
        ), retrieved_at=AS_OF)
        self.assertEqual((d2.status, len(r2)), ("parsed", 1))
        with TemporaryDirectory() as temp:
            path = Path(temp) / "cninfo-frag.sqlite3"
            with MultiSourceNewsStore(path) as db:
                db.put_items(r1, diagnostic=d1)
                db.put_items(r2, diagnostic=d2)
            with MultiSourceNewsStore(path) as db:
                loaded = db.load_items(run_mode=MODE, as_of=AS_OF)
                taints = db.load_taints(run_mode=MODE, as_of=AS_OF)
                confs = db.load_conflicts(run_mode=MODE, as_of=AS_OF)
            self.assert_blocked(
                evaluate_multi_source_news(AS_OF, items=loaded, diagnostics=(d2,),
                                           tainted_digests=iter(taints), conflict_digests=iter(confs)),
                "conflicting_news_evidence", conflicts=1)

    def test_store_cutoff_and_run_mode_isolation_across_reopened_connections(self):
        _, timely = parse_source_rss("fed_press", rss(rss_item("Timely", FED_URL)),
                                     retrieved_at="2026-06-12T16:10:00+08:00")
        _, late = parse_source_rss("bls_macro", rss(rss_item("Late", BLS_URL)),
                                   retrieved_at="2026-06-12T04:10:00.000001-04:00")
        _, live = parse_source_rss("fed_press", rss(rss_item("Live label", FED_URL)),
                                   retrieved_at=RETRIEVED, run_mode="live_observation")
        with TemporaryDirectory() as temp:
            path = Path(temp) / "isolation.sqlite3"
            with MultiSourceNewsStore(path) as db:
                db.put_items((*timely, *late, *live))
            with MultiSourceNewsStore(path) as db:
                self.assertEqual(db.load_items(run_mode=MODE, as_of=AS_OF), timely)
                self.assertEqual(db.load_items(run_mode="live_observation", as_of=AS_OF), live)
                all_synth = db.load_items(run_mode=MODE)
        with self.assertRaisesRegex(Invalid, "^item_retrieved_after_as_of$"):
            evaluate_multi_source_news(AS_OF, items=all_synth)

    def test_combined_renderer_rejects_mismatched_as_of_and_accepts_same_utc_instant(self):
        d_fed, r_fed = parse_source_rss("fed_press", rss(rss_item("Authored Fed", FED_URL)), retrieved_at=RETRIEVED)
        market = complete_market()
        later = evaluate_multi_source_news("2026-06-12T08:11:00Z", items=r_fed, diagnostics=(d_fed,))
        with self.assertRaisesRegex(Invalid, "^publication_blocked:mismatched_as_of$"):
            render_multi_source_daily_brief(market, later)
        same_utc = evaluate_multi_source_news("2026-06-12T16:10:00+08:00", items=r_fed, diagnostics=(d_fed,))
        self.assertTrue(render_multi_source_daily_brief(market, same_utc)["parts"][0].startswith("1. Sourced news"))

    def test_taint_to_conflict_upgrade_respects_as_of_cutoff(self):
        t1_diag, t1_rows = parse_source_rss("nvidia_ir", rss(
            rss_item("Healthy", NVDA_URL),
            rss_item("Bad date", "https://investor.nvidia.com/news/other", date="invalid"),
        ), retrieved_at=RETRIEVED)
        t2_diag, t2_rows = parse_source_rss("nvidia_ir", rss(
            rss_item("Title A", "https://investor.nvidia.com/news/other"),
            rss_item("Title B", "https://investor.nvidia.com/news/other"),
        ), retrieved_at="2026-06-12T09:00:00Z")
        with TemporaryDirectory() as temp:
            path = Path(temp) / "upgrade.sqlite3"
            with MultiSourceNewsStore(path) as db:
                db.put_items(t1_rows, diagnostic=t1_diag)
                db.put_items(t2_rows, diagnostic=t2_diag)
            with MultiSourceNewsStore(path) as db:
                t1_items = db.load_items(run_mode=MODE, as_of=AS_OF)
                t1_taints = db.load_taints(run_mode=MODE, as_of=AS_OF)
                t1_confs = db.load_conflicts(run_mode=MODE, as_of=AS_OF)
                t2_confs = db.load_conflicts(run_mode=MODE, as_of="2026-06-12T09:05:00Z")
            self.assertEqual((len(t1_taints), t1_confs, len(t2_confs)), (1, (), 1))
            at_t1 = evaluate_multi_source_news(AS_OF, items=t1_items, diagnostics=(t1_diag,),
                                               tainted_digests=iter(t1_taints), conflict_digests=iter(t1_confs))
            self.assertEqual(at_t1["news_status"], "PASS")
            at_t2 = evaluate_multi_source_news("2026-06-12T09:05:00Z", items=t1_items, diagnostics=(t1_diag,),
                                               tainted_digests=iter(t1_taints), conflict_digests=iter(t2_confs))
            self.assertEqual((at_t2["news_status"], at_t2["reasons"]), ("BLOCK", ["conflicting_news_evidence"]))
