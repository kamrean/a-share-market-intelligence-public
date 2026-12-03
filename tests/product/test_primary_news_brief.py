"""Offline primary news evidence tests using authored RSS and market records."""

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
from market_intelligence.primary_news_brief import (
    ALLOWED_ITEM_PREFIX, MAX_BODY_BYTES, MAX_ITEMS, SOURCE_ID,
    NewsParseDiagnostic, PrimaryNewsStore, evaluate_primary_news, parse_primary_rss,
    render_combined_daily_brief, sanitize_news_receipt,
)


SESSIONS = ("2026-06-11", "2026-06-12")
AS_OF = "2026-06-12T08:10:00Z"
RETRIEVED = "2026-06-12T08:05:00Z"
PUB_DATE = "Fri, 12 Jun 2026 06:30:00 GMT"
PUBLISHED = "2026-06-12T06:30:00Z"
TITLE = "Authored policy meeting & summary"
ITEM_URL = ALLOWED_ITEM_PREFIX + "authored-policy.htm"
SECOND_URL = ALLOWED_ITEM_PREFIX + "authored-second.htm"
MODE = "synthetic_test"
ITEM_DIGEST = digest((ITEM_URL, TITLE, "2026-06-12T06:30:00.000000Z"))


def rss(*entries):
    return ('<?xml version="1.0" encoding="UTF-8"?>'
            '<rss version="2.0" xmlns:atom="http://www.w3.org/2005/Atom"><channel>'
            '<title>Authored feed</title><atom:link href="https://example.test/feed" rel="self"/>'
            + "".join(entries) + '</channel></rss>').encode()


def item(title=TITLE, url=ITEM_URL, date=PUB_DATE):
    return (f"<item><title>{escape(title)}</title><link>{escape(url)}</link>"
            f"<pubDate>{escape(date)}</pubDate><description>Authored body</description></item>")


def parse(*entries, retrieved_at=RETRIEVED, run_mode=MODE):
    return parse_primary_rss(rss(*entries), retrieved_at=retrieved_at, run_mode=run_mode)


def complete_market():
    calendar = gate.Calendar("authored-news-calendar", tuple(
        gate.Session(exchange, "Asia/Shanghai", day, f"{day}T15:00:00+08:00")
        for exchange in ("SSE", "SZSE") for day in SESSIONS
    ))
    bars = tuple(IndexDailyBar(symbol, SYMBOLS[symbol], MARKETS[symbol][0], day, Decimal(close),
                               RETRIEVED, AS_OF, MODE, digest(b"authored index"))
                 for symbol in REQUIRED_SYMBOLS for day, close in zip(SESSIONS, (101, 102)))
    return evaluate_369_market(SESSIONS, AS_OF, calendar, bars=bars)


class PrimaryNewsBriefTests(unittest.TestCase):
    def assert_blocked(self, assessment, reason, conflicts=0):
        self.assertEqual((assessment["news_status"], assessment["empty_day"],
                          assessment["publishable"], assessment["live_verified"]),
                         ("BLOCK", False, False, False))
        self.assertEqual(assessment["reasons"], [reason])
        self.assertEqual(assessment["fresh_items"], [])
        self.assertEqual((assessment["fresh_count"], assessment["stale_count"],
                          assessment["conflicting_count"]), (0, 0, conflicts))
        with self.assertRaises(Invalid) as caught:
            render_combined_daily_brief(complete_market(), assessment)
        self.assertEqual(str(caught.exception), "publication_blocked:" + reason)

    def test_authored_rss_sqlite_and_market_render_with_sanitized_receipt(self):
        body = rss(item(f"  {TITLE}  "), item(date="Fri, 12 Jun 2026 02:30:00 -0400"))
        diagnostic, parsed = parse_primary_rss(body, retrieved_at=RETRIEVED)
        self.assertEqual(diagnostic, NewsParseDiagnostic(
            "parsed", 2, 1, duplicate_items=1, retrieved_at=RETRIEVED, run_mode=MODE, accepted_digests=(ITEM_DIGEST,)))
        self.assertEqual((parsed[0].title, parsed[0].published_at, parsed[0].payload_sha256),
                         (TITLE, PUBLISHED, digest(body)))
        with TemporaryDirectory() as temp:
            path = Path(temp) / "news.sqlite3"
            with PrimaryNewsStore(path) as db:
                db.put_items(parsed)
            with PrimaryNewsStore(path) as db:
                loaded = db.load_items(run_mode=MODE, as_of=AS_OF)
        self.assertEqual(loaded, parsed)
        news = evaluate_primary_news(AS_OF, items=loaded, diagnostic=diagnostic)
        self.assertEqual((news["news_status"], news["empty_day"], news["publishable"],
                          news["live_verified"], news["fresh_count"]), ("PASS", False, True, False, 1))
        market = complete_market()
        self.assertEqual(market["market_status"], "PASS")
        self.assertTrue(all(row["status"] == "obtained" and row["previous_close"] == "101"
                            and row["latest_close"] == "102" for row in market["benchmarks"]))
        note = "Authored sector hypothesis and invalidation condition"
        report = render_combined_daily_brief(market, news, sector_notes=(note,))
        part1, part2, part3 = report["parts"]
        self.assertTrue(part1.startswith("1. Sourced news"))
        self.assertIn(f"[{PUBLISHED}] ({SOURCE_ID} Tier A) {TITLE} | {ITEM_URL}", part1)
        self.assertNotIn("Authored body", part1)
        self.assertTrue(part2.startswith("2. Indices"))
        for symbol in REQUIRED_SYMBOLS:
            line = next(line for line in part2.splitlines() if symbol in line)
            self.assertIn("official_comparison=NOT_COMPARED", line)
        self.assertTrue(part3.startswith("3. Sectors"))
        self.assertIn(note, part3)
        receipt = sanitize_news_receipt(news)
        keys = {"schema_version", "source_id", "run_mode", "as_of", "max_age_seconds", "news_status",
                "empty_day", "publishable", "live_verified", "reasons", "fresh_count", "stale_count",
                "conflicting_count"}
        self.assertEqual(set(receipt), keys | {"item_digests"})
        self.assertEqual({key: receipt[key] for key in keys}, {key: news[key] for key in keys})
        self.assertEqual(receipt["item_digests"], [digest({
            "item_url": ITEM_URL, "published_at": PUBLISHED, "payload_sha256": digest(body),
        })])
        for secret in (TITLE, ITEM_URL, "title", "item_url", "Authored body", "<rss"):
            self.assertNotIn(secret, json.dumps(receipt))
            self.assertNotIn(secret, repr(diagnostic))

    def test_empty_feed_and_all_stale_items_disclose_an_empty_day(self):
        cases = ((parse(), "empty_feed", 0),
                 (parse(item(date="Sun, 10 May 2026 08:10:00 GMT")), "parsed", 1))
        for (diagnostic, parsed), status, stale in cases:
            with self.subTest(status=status), TemporaryDirectory() as temp:
                self.assertEqual(diagnostic.status, status)
                path = Path(temp) / "stale.sqlite3"
                with PrimaryNewsStore(path) as db:
                    db.put_items(parsed)
                with PrimaryNewsStore(path) as db:
                    loaded = db.load_items(run_mode=MODE, as_of=AS_OF)
                self.assertEqual(loaded, parsed)
                news = evaluate_primary_news(AS_OF, items=loaded, diagnostic=diagnostic)
                self.assertEqual((news["news_status"], news["empty_day"], news["publishable"]),
                                 ("PASS", True, True))
                self.assertEqual((news["fresh_count"], news["stale_count"], news["fresh_items"],
                                  news["reasons"]), (0, stale, [], ["empty_news_day"]))
                part1 = render_combined_daily_brief(complete_market(), news)["parts"][0]
                self.assertEqual(part1.splitlines()[1:], [
                    "- No fresh sourced primary news within window; empty material-news day disclosed.",
                ])

    def test_intra_feed_conflict_blocks_even_with_invalid_item_at_same_url(self):
        for extra in ((), (item(date="invalid"),)):
            with self.subTest(tainted=bool(extra)):
                diagnostic, parsed = parse(item(), item(title="Authored conflicting title"), *extra,
                                           item(url=SECOND_URL), item(url=SECOND_URL))
                self.assertEqual(diagnostic, NewsParseDiagnostic(
                    "conflicting_feed", 4 + len(extra), duplicate_items=1, conflicting_items=2,
                    rejected_items=len(extra), retrieved_at=RETRIEVED, run_mode=MODE,
                    conflict_digests=(digest(ITEM_URL),),
                ))
                self.assertEqual(parsed, ())
                self.assert_blocked(evaluate_primary_news(AS_OF, items=parsed, diagnostic=diagnostic),
                                    "conflicting_news_evidence", conflicts=2)

    def test_cross_capture_title_or_publication_conflicts_survive_sqlite(self):
        _, first = parse(item())
        for label, body in (("title", item(title="Another authored title")),
                            ("publication", item(date="Fri, 12 Jun 2026 06:31:00 GMT"))):
            with self.subTest(field=label), TemporaryDirectory() as temp:
                diagnostic, second = parse(body, retrieved_at=AS_OF)
                path = Path(temp) / "conflicting.sqlite3"
                with PrimaryNewsStore(path) as db:
                    db.put_items(first)
                    db.put_items(second)
                with PrimaryNewsStore(path) as db:
                    loaded = db.load_items(run_mode=MODE, as_of=AS_OF)
                self.assertCountEqual(loaded, (*first, *second))
                self.assert_blocked(evaluate_primary_news(AS_OF, items=loaded, diagnostic=diagnostic),
                                    "conflicting_news_evidence", conflicts=1)

    def test_sqlite_upsert_keeps_earliest_retrieval_in_both_orders_across_connections(self):
        _, timely = parse(item(), retrieved_at="2026-06-12T16:06:00+08:00")
        _, late = parse(item(date="Fri, 12 Jun 2026 02:30:00 -0400"),
                        retrieved_at="2026-06-12T04:15:00-04:00")
        self.assertNotEqual(timely[0].payload_sha256, late[0].payload_sha256)
        for first, second in ((timely, late), (late, timely)):
            with self.subTest(first=first[0].retrieved_at), TemporaryDirectory() as temp:
                path = Path(temp) / "upsert.sqlite3"
                with PrimaryNewsStore(path) as left, PrimaryNewsStore(path) as right:
                    left.put_items(first)
                    self.assertEqual(right.load_items(run_mode=MODE, as_of=AS_OF),
                                     timely if first == timely else ())
                    right.put_items(second)
                    self.assertEqual(left.load_items(run_mode=MODE), timely)
                    self.assertEqual(right.load_items(run_mode=MODE, as_of=AS_OF), timely)
                with PrimaryNewsStore(path) as reopened:
                    self.assertEqual(reopened.load_items(run_mode=MODE), timely)
                    self.assertEqual(reopened.load_items(run_mode=MODE, as_of=AS_OF), timely)

    def test_doctype_and_entities_fail_closed(self):
        for declaration in (b"<!DOCTYPE rss SYSTEM 'https://example.test/never.dtd'>",
                            b"<!eNtItY sample 'authored'>"):
            with self.subTest(declaration=declaration):
                body = rss(item()).replace(b'<rss ', declaration + b'<rss ', 1)
                self.assertEqual(parse_primary_rss(body, retrieved_at=RETRIEVED),
                                 (NewsParseDiagnostic("unsafe_xml", retrieved_at=RETRIEVED, run_mode=MODE), ()))

    def test_invalid_encoding_fails_closed(self):
        body = rss(item())
        for invalid in (body.replace(b"UTF-8", b"ISO-8859-1"), body.replace(b"UTF-8", b""),
                        body.replace(b"Authored", b"\xffuthored"), body.replace(b"Authored", b"\x00Authored")):
            with self.subTest(prefix=invalid[:60]):
                self.assertEqual(parse_primary_rss(invalid, retrieved_at=RETRIEVED),
                                 (NewsParseDiagnostic("invalid_encoding", retrieved_at=RETRIEVED, run_mode=MODE), ()))

    def test_bounds_and_invalid_rss_structure_fail_closed(self):
        for body in (b"", bytearray(rss()), "<rss/>", b" " * (MAX_BODY_BYTES + 1)):
            with self.subTest(kind=type(body), length=len(body)):
                self.assertEqual(parse_primary_rss(body, retrieved_at=RETRIEVED),
                                 (NewsParseDiagnostic("invalid_body", retrieved_at=RETRIEVED, run_mode=MODE), ()))
        invalid_feeds = (b"<feed><channel/></feed>", b"<rss><channel/></rss>", b'<rss version="2.0"><channel/></rss>',
                         b'<rss version="1.0"><channel/></rss>', b"<rss><channel/><channel/></rss>",
                         rss(*([item()] * (MAX_ITEMS + 1))))
        for body, status in ((b"<rss><channel>", "invalid_xml"),
                             *((body, "invalid_feed") for body in invalid_feeds)):
            with self.subTest(prefix=body[:60]):
                diagnostic, parsed = parse_primary_rss(body, retrieved_at=RETRIEVED)
                self.assertEqual((diagnostic, parsed),
                                 (NewsParseDiagnostic(status, retrieved_at=RETRIEVED, run_mode=MODE), ()))
                self.assert_blocked(evaluate_primary_news(AS_OF, diagnostic=diagnostic), status)
        diagnostic, parsed = parse(*([item()] * MAX_ITEMS))
        self.assertEqual(diagnostic, NewsParseDiagnostic(
            "parsed", MAX_ITEMS, 1, MAX_ITEMS - 1, retrieved_at=RETRIEVED, run_mode=MODE, accepted_digests=(ITEM_DIGEST,)))
        self.assertEqual(len(parsed), 1)

    def test_safe_out_of_scope_urls_are_counted_and_unsafe_urls_are_rejected(self):
        diagnostic, parsed = parse(item(), item(url="https://example.test/notice"),
                                   item(url=ITEM_URL + "?authored=1"), item(url="http://example.test"))
        self.assertEqual(diagnostic, NewsParseDiagnostic("parsed", 4, 1, rejected_items=2,
                                                         out_of_scope_items=1, retrieved_at=RETRIEVED,
                                                         run_mode=MODE, accepted_digests=(ITEM_DIGEST,)))
        self.assertEqual(tuple(row.item_url for row in parsed), (ITEM_URL,))
        diagnostic, parsed = parse(item(url="https://example.test/notice"))
        self.assertEqual((diagnostic, parsed),
                         (NewsParseDiagnostic("empty_feed", 1, out_of_scope_items=1, retrieved_at=RETRIEVED, run_mode=MODE), ()))

    def test_future_naive_and_invalid_publication_dates_are_rejected(self):
        for date in ("Fri, 12 Jun 2026 08:05:01 GMT", "Fri, 12 Jun 2026 06:30:00 -0000", "invalid"):
            with self.subTest(date=date):
                diagnostic, parsed = parse(item(date=date), item(url="https://example.test", date=date))
                self.assertEqual((diagnostic, parsed),
                                 (NewsParseDiagnostic("rejected_feed", 2, rejected_items=2, retrieved_at=RETRIEVED,
                                                      run_mode=MODE, tainted_digests=(digest(ITEM_URL),)), ()))
                self.assert_blocked(evaluate_primary_news(AS_OF, diagnostic=diagnostic), "rejected_feed")

    def test_invalid_fields_taint_valid_copies_at_the_same_url(self):
        for invalid in (item(title="\nAuthored"), item(title="Tabbed\t title"), item(title="x" * 513),
                        item().replace("<title>", "<title><b/>", 1),
                        item().replace("</title>", "</title><title>Duplicate</title>", 1),
                        item().replace("</link>", f"</link><link>{SECOND_URL}</link>", 1),
                        item(date="").replace("<pubDate></pubDate>", "")):
            with self.subTest(invalid=invalid[:60]):
                diagnostic, parsed = parse(item(), invalid)
                expected_taints = tuple(sorted({digest(ITEM_URL), *(
                    (digest(SECOND_URL),) if SECOND_URL in invalid else ())}))
                self.assertEqual((diagnostic, parsed),
                                 (NewsParseDiagnostic("rejected_feed", 2, rejected_items=2, retrieved_at=RETRIEVED,
                                                      run_mode=MODE, tainted_digests=expected_taints), ()))

    def test_store_cutoff_includes_equal_instant_and_direct_gate_rejects_later_capture(self):
        _, timely = parse(item(), retrieved_at="2026-06-12T16:10:00+08:00")
        _, late = parse(item(url=SECOND_URL), retrieved_at="2026-06-12T04:10:00.000001-04:00")
        with TemporaryDirectory() as temp:
            path = Path(temp) / "cutoff.sqlite3"
            with PrimaryNewsStore(path) as db:
                db.put_items((*late, *timely))
            with PrimaryNewsStore(path) as db:
                available = db.load_items(run_mode=MODE)
                self.assertEqual(available, (*timely, *late))
                self.assertEqual(db.load_items(run_mode=MODE, as_of=AS_OF), timely)
        self.assertEqual(evaluate_primary_news(AS_OF, items=timely)["fresh_count"], 1)
        with self.assertRaisesRegex(Invalid, "^item_retrieved_after_as_of$"):
            evaluate_primary_news(AS_OF, items=available)

    def test_gate_enforces_run_mode_and_age_inputs(self):
        _, synthetic = parse(item())
        _, live = parse(item(), run_mode="live_observation")
        with self.assertRaisesRegex(Invalid, "^mixed_run_mode$"):
            evaluate_primary_news(AS_OF, items=(*synthetic, *live))
        for age in (True, 0, 31_557_601):
            with self.subTest(age=age), self.assertRaises(Invalid):
                evaluate_primary_news(AS_OF, max_age_seconds=age)
        with self.assertRaises(Invalid):
            evaluate_primary_news(AS_OF, run_mode="unknown")
        with self.assertRaises(Invalid):
            parse(item(), run_mode="unknown")

    def test_store_rejects_in_checkout_sqlite_path(self):
        path = Path(__file__).resolve().parents[2] / "p4news-forbidden.sqlite3"
        with self.assertRaisesRegex(Invalid, "outside checkout"):
            PrimaryNewsStore(path)
        self.assertFalse(path.exists())

    def test_combined_renderer_blocks_inconsistent_pass_assessments(self):
        _, parsed = parse(item())
        news = evaluate_primary_news(AS_OF, items=parsed)
        row = news["fresh_items"][0]
        market = complete_market()
        bad_rows = [dict(row, tier="B"), dict(row, source_id="unknown"),
                    *(dict(row, **{key: ""}) for key in ("title", "item_url", "published_at"))]
        for invalid in (dict(news, empty_day=0), dict(news, empty_day=True), dict(news, fresh_items=[]),
                        *(dict(news, fresh_items=[bad]) for bad in bad_rows)):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(
                    Invalid, "^publication_blocked:invalid_news_assessment$"):
                render_combined_daily_brief(market, invalid)
        with self.assertRaisesRegex(Invalid, "^publication_blocked:missing_window$"):
            render_combined_daily_brief({"market_status": "BLOCK", "reasons": ["missing_window"]}, news)

    def test_live_observation_label_round_trips_without_live_verification(self):
        _, synthetic = parse(item())
        diagnostic, live = parse(item(), run_mode="live_observation")
        with TemporaryDirectory() as temp:
            path = Path(temp) / "modes.sqlite3"
            with PrimaryNewsStore(path) as db:
                db.put_items((*synthetic, *live))
            with PrimaryNewsStore(path) as db:
                self.assertEqual(db.load_items(run_mode=MODE), synthetic)
                loaded = db.load_items(run_mode="live_observation", as_of=AS_OF)
        self.assertEqual(loaded, live)
        news = evaluate_primary_news(AS_OF, items=loaded, diagnostic=diagnostic, run_mode="live_observation")
        self.assertEqual((news["run_mode"], news["news_status"], news["live_verified"], news["fresh_count"]),
                         ("live_observation", "PASS", False, 1))
        self.assertFalse(sanitize_news_receipt(news)["live_verified"])

    def test_freshness_boundary_earliest_capture_and_order_are_deterministic(self):
        _, parsed = parse(item(url=SECOND_URL), item(), item(url=ALLOWED_ITEM_PREFIX + "authored-newest.htm",
                                                            date="Fri, 12 Jun 2026 06:31:00 GMT"),
                          item(url=ALLOWED_ITEM_PREFIX + "authored-stale.htm",
                               date="Fri, 12 Jun 2026 06:29:59 GMT"))
        earliest = next(row for row in parsed if row.item_url == ITEM_URL)
        later = replace(earliest, retrieved_at=AS_OF, payload_sha256=digest(b"authored later capture"))
        captures = (*parsed, later)
        news = evaluate_primary_news(AS_OF, items=captures, max_age_seconds=6000)
        self.assertEqual(news, evaluate_primary_news(AS_OF, items=reversed(captures), max_age_seconds=6000))
        self.assertEqual((news["fresh_count"], news["stale_count"]), (3, 1))
        self.assertEqual([row["item_url"] for row in news["fresh_items"]],
                         [ALLOWED_ITEM_PREFIX + "authored-newest.htm", ITEM_URL, SECOND_URL])
        self.assertEqual(news["fresh_items"][1]["payload_sha256"], earliest.payload_sha256)

    def test_primary_news_item_is_frozen_and_enforces_metadata_invariants(self):
        _, (row,) = parse(item())
        with self.assertRaises(FrozenInstanceError):
            row.tier = "B"
        for key, value in (("source_id", "unknown"), ("tier", "B"), ("run_mode", "unknown"),
                           ("item_url", "https://example.test/notice"), ("item_url", ITEM_URL + "#x"),
                           ("title", " "), ("title", "x\r"), ("title", "x" * 513),
                           ("retrieved_at", "2026-06-12T06:29:59Z"), ("published_at", "2026-06-12T06:30:00"),
                           ("payload_sha256", "invalid")):
            with self.subTest(key=key, value=value), self.assertRaises(Invalid):
                replace(row, **{key: value})

    def test_missing_or_stale_empty_evidence_blocks_and_future_diagnostic_raises(self):
        for diag in (None, NewsParseDiagnostic("empty_feed", run_mode=MODE),
                     NewsParseDiagnostic("parsed", 1, 1, retrieved_at=RETRIEVED, run_mode=MODE),
                     NewsParseDiagnostic("empty_feed", retrieved_at="2026-05-10T08:10:00Z", run_mode=MODE)):
            with self.subTest(diag=diag):
                self.assert_blocked(evaluate_primary_news(AS_OF, diagnostic=diag), "missing_news_evidence")
        stale_diag, stale_items = parse(item(date="Sun, 10 May 2026 08:10:00 GMT"), retrieved_at="2026-05-10T08:10:00Z")
        self.assert_blocked(evaluate_primary_news(AS_OF, items=stale_items), "missing_news_evidence")
        self.assert_blocked(evaluate_primary_news(AS_OF, items=stale_items, diagnostic=stale_diag), "missing_news_evidence")
        other_fresh_diag, _ = parse(item(url=SECOND_URL), retrieved_at=RETRIEVED)
        self.assert_blocked(evaluate_primary_news(AS_OF, items=stale_items, diagnostic=other_fresh_diag), "missing_news_evidence")
        _, recent_stale = parse(item(date="Sun, 10 May 2026 08:10:00 GMT"), retrieved_at="2026-06-11T08:00:00Z")
        self.assert_blocked(evaluate_primary_news(AS_OF, items=recent_stale, diagnostic=other_fresh_diag), "missing_news_evidence")
        partial_diag, partial_items = parse(item(date="Sun, 10 May 2026 08:10:00 GMT"), item(title="", url=SECOND_URL))
        self.assert_blocked(evaluate_primary_news(AS_OF, items=partial_items, diagnostic=partial_diag), "rejected_feed")
        with TemporaryDirectory() as temp:
            path = Path(temp) / "partial.sqlite3"
            with PrimaryNewsStore(path) as db:
                db.put_items(partial_items, diagnostic=partial_diag)
            with PrimaryNewsStore(path) as db:
                reloaded = db.load_items(run_mode=MODE, as_of=AS_OF)
                taints, confs = db.load_taints(run_mode=MODE, as_of=AS_OF), db.load_conflicts(run_mode=MODE, as_of=AS_OF)
            self.assert_blocked(
                evaluate_primary_news(AS_OF, items=reloaded, tainted_digests=iter(taints), conflict_digests=iter(confs)),
                "missing_news_evidence")
            self.assert_blocked(
                evaluate_primary_news(AS_OF, items=reloaded, diagnostic=partial_diag,
                                      tainted_digests=iter(taints), conflict_digests=iter(confs)),
                "rejected_feed")
        fresh_diag, _ = parse(item(date="Sun, 10 May 2026 08:10:00 GMT"), retrieved_at=RETRIEVED)
        recaptured = evaluate_primary_news(AS_OF, items=stale_items, diagnostic=fresh_diag)
        self.assertEqual((recaptured["news_status"], recaptured["empty_day"], recaptured["stale_count"]), ("PASS", True, 1))
        with self.assertRaisesRegex(Invalid, "^diagnostic_retrieved_after_as_of$"):
            evaluate_primary_news(AS_OF, diagnostic=NewsParseDiagnostic("empty_feed", retrieved_at="2026-06-12T08:10:01Z", run_mode=MODE))
        synth_empty, _ = parse()
        for bad_diag in (synth_empty, NewsParseDiagnostic("empty_feed", retrieved_at=RETRIEVED)):
            with self.subTest(bad_diag=bad_diag), self.assertRaisesRegex(Invalid, "^mixed_run_mode$"):
                evaluate_primary_news(AS_OF, items=partial_items, diagnostic=bad_diag,
                                      run_mode="historical_replay" if bad_diag is synth_empty else MODE)

    def test_combined_renderer_enforces_run_mode_as_of_and_row_invariants(self):
        market = complete_market()
        _, parsed = parse(item())
        news = evaluate_primary_news(AS_OF, items=parsed)
        _, live_parsed = parse(item(), run_mode="live_observation")
        live_news = evaluate_primary_news(AS_OF, items=live_parsed, run_mode="live_observation")
        with self.assertRaisesRegex(Invalid, "^publication_blocked:mismatched_run_mode$"):
            render_combined_daily_brief(market, live_news)
        later_news = evaluate_primary_news("2026-06-12T08:11:00Z", items=parsed)
        with self.assertRaisesRegex(Invalid, "^publication_blocked:mismatched_as_of$"):
            render_combined_daily_brief(market, later_news)
        same_instant = evaluate_primary_news("2026-06-12T16:10:00+08:00", items=parsed)
        self.assertTrue(render_combined_daily_brief(market, same_instant)["parts"][0].startswith("1. Sourced news"))
        row = news["fresh_items"][0]
        for forged in (dict(news, publishable=False), dict(news, live_verified=True), dict(news, max_age_seconds=0),
                       dict(news, conflicting_count=1), dict(news, reasons=["conflicting_news_evidence"]),
                       dict(news, fresh_items=[dict(row, retrieved_at="2026-06-12T08:10:01Z")]),
                       dict(news, fresh_items=[dict(row, retrieved_at="invalid")]),
                       dict(news, fresh_items=[dict(row, published_at="2026-05-10T08:10:00Z")]),
                       dict(news, fresh_items=[row, dict(row, title="Conflicting title")]),
                       dict(news, fresh_items=[dict(row, item_url=ALLOWED_ITEM_PREFIX + "../monetarypolicy.htm")])):
            with self.subTest(forged=forged), self.assertRaisesRegex(
                    Invalid, "^publication_blocked:invalid_news_assessment$"):
                render_combined_daily_brief(market, forged)

    def test_url_path_traversal_control_chars_and_receipt_sanitization_fail_closed(self):
        _, (row,) = parse(item())
        for suffix in ("../monetarypolicy.htm", "./monetarypolicy.htm", "%2e%2e/monetarypolicy.htm",
                       "..%2fmonetarypolicy.htm", "%2525252e%2525252e/monetarypolicy.htm", "sub\\..\\x.htm",
                       "no\ntice.htm", "no%0atice.htm", "notice.htm\n", "notice.htm#", "notice.htm?", "/notice.htm",
                       "no\u00a0tice.htm", "no\u0085tice.htm"):
            url = ALLOWED_ITEM_PREFIX + suffix
            with self.subTest(suffix=suffix):
                diagnostic, parsed = parse(item(url=url))
                base = url.strip().split("#", 1)[0]
                expected_td = () if "?" in base else (digest(base),)
                self.assertEqual((diagnostic, parsed),
                                 (NewsParseDiagnostic("rejected_feed", 1, rejected_items=1, retrieved_at=RETRIEVED,
                                                      run_mode=MODE, tainted_digests=expected_td), ()))
                with self.assertRaisesRegex(Invalid, "^unsafe_path$"):
                    replace(row, item_url=url)
        frag_diag, frag_items = parse(item(), item(title="Conflicting authored title", url=ITEM_URL + "#"),
                                      item(title="Unrelated fresh title", url=SECOND_URL))
        self.assertEqual((frag_diag.status, frag_diag.conflicting_items, frag_items), ("conflicting_feed", 1, ()))
        self.assert_blocked(evaluate_primary_news(AS_OF, items=frag_items, diagnostic=frag_diag),
                            "conflicting_news_evidence", conflicts=1)
        _, prior = parse(item(title="Earlier title"))
        taint_diag, later = parse(item(title="Updated title"), item(date="invalid"), item(url=SECOND_URL), retrieved_at=AS_OF)
        self.assertEqual((taint_diag.status, len(later)), ("parsed", 1))
        self.assert_blocked(evaluate_primary_news(AS_OF, items=prior + later, diagnostic=taint_diag),
                            "conflicting_news_evidence", conflicts=1)
        for frag in ("#fragment", "#section?detail"):
            frag_first_diag, frag_first = parse(item(title="First", url=ITEM_URL + frag), item(url=SECOND_URL))
            canon_diag, canon_second = parse(item(title="Second"), retrieved_at=AS_OF)
            for order in (((frag_first_diag, frag_first), (canon_diag, canon_second)),
                          ((canon_diag, canon_second), (frag_first_diag, frag_first))):
                with self.subTest(frag=frag, first_diag=order[0][0].retrieved_at), TemporaryDirectory() as temp:
                    path = Path(temp) / "taints.sqlite3"
                    with PrimaryNewsStore(path) as db:
                        for d, rows in order:
                            db.put_items(rows, diagnostic=d)
                    with PrimaryNewsStore(path) as db:
                        loaded = db.load_items(run_mode=MODE, as_of=AS_OF)
                        taints = db.load_taints(run_mode=MODE, as_of=AS_OF)
                    self.assertIn(digest(ITEM_URL), taints)
                    for active_diag in (frag_first_diag, canon_diag):
                        self.assert_blocked(
                            evaluate_primary_news(AS_OF, items=loaded, diagnostic=active_diag, tainted_digests=iter(taints)),
                            "conflicting_news_evidence", conflicts=1)
        conf_diag, conf_rows = parse(item(title="First title"), item(title="Second title"))
        for label, followup in (("same_url", parse(item(title="First title"), retrieved_at=AS_OF)),
                                ("empty_feed", parse(retrieved_at=AS_OF)),
                                ("unrelated_url", parse(item(url=SECOND_URL), retrieved_at=AS_OF))):
            clean_diag, clean_rows = followup
            with self.subTest(followup=label), TemporaryDirectory() as temp:
                path = Path(temp) / "conflict-taint.sqlite3"
                with PrimaryNewsStore(path) as db:
                    db.put_items(conf_rows, diagnostic=conf_diag)
                    db.put_items(clean_rows, diagnostic=clean_diag)
                with PrimaryNewsStore(path) as db:
                    loaded = db.load_items(run_mode=MODE, as_of=AS_OF)
                    taints = db.load_taints(run_mode=MODE, as_of=AS_OF)
                    confs = db.load_conflicts(run_mode=MODE, as_of=AS_OF)
                self.assertIn(digest(ITEM_URL), confs)
                self.assert_blocked(
                    evaluate_primary_news(AS_OF, items=loaded, diagnostic=clean_diag,
                                          tainted_digests=iter(taints), conflict_digests=iter(confs)),
                    "conflicting_news_evidence", conflicts=1)
        mixed_diag, mixed_rows = parse(item(), item(url=SECOND_URL, date="invalid"))
        self.assertEqual((mixed_diag.status, mixed_diag.conflicting_items, mixed_diag.rejected_items), ("parsed", 0, 1))
        with TemporaryDirectory() as temp:
            path = Path(temp) / "mixed-pass.sqlite3"
            with PrimaryNewsStore(path) as db:
                db.put_items(mixed_rows, diagnostic=mixed_diag)
            with PrimaryNewsStore(path) as db:
                loaded = db.load_items(run_mode=MODE, as_of=AS_OF)
                taints = db.load_taints(run_mode=MODE, as_of=AS_OF)
                confs = db.load_conflicts(run_mode=MODE, as_of=AS_OF)
            self.assertEqual((taints, confs), ((digest(SECOND_URL),), ()))
            mixed_news = evaluate_primary_news(AS_OF, items=loaded, diagnostic=mixed_diag,
                                               tainted_digests=iter(taints), conflict_digests=iter(confs))
            self.assertEqual((mixed_news["news_status"], mixed_news["fresh_count"], mixed_news["conflicting_count"]),
                             ("PASS", 1, 0))
            self.assertEqual(len(render_combined_daily_brief(complete_market(), mixed_news)["parts"]), 3)
        news = evaluate_primary_news(AS_OF, items=(row,))
        receipt = sanitize_news_receipt(news)
        news["reasons"].append(TITLE)
        self.assertEqual(receipt["reasons"], [])
        news["reasons"].clear()
        for bad in (dict(news, live_verified=True), dict(news, reasons=[TITLE, ITEM_URL]),
                    dict(news, source_id=TITLE), dict(news, schema_version=True),
                    dict(news, fresh_items=[dict(news["fresh_items"][0], published_at=None)]),
                    dict(news, fresh_items=[dict(news["fresh_items"][0], item_url="https://example.test/notice")])):
            with self.subTest(bad=bad), self.assertRaises(Invalid):
                sanitize_news_receipt(bad)
