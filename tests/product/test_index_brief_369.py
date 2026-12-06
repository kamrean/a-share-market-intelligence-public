"""Offline 369 evidence, publication and receipt tests using authored closes."""

from dataclasses import FrozenInstanceError, replace
from decimal import Decimal
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from market_intelligence import gate
from market_intelligence.data369_daily import SYMBOLS, parse_archive_window
from market_intelligence.index_brief_369 import (
    REQUIRED_SYMBOLS, IndexBarStore, evaluate_369_market, ingest_archive_response,
    render_369_daily_brief, sanitize_market_receipt,
)
from market_intelligence.models import Invalid, digest


SESSIONS = ("2026-06-11", "2026-06-12")
AS_OF = "2026-06-12T08:10:00Z"
RETRIEVED = "2026-06-12T08:05:00Z"
CLOSES = ((12345, 12357.5), (23456, 23431), (34567, 34567))
FIRST = REQUIRED_SYMBOLS[0]
NUMERIC_FIELDS = ("previous_close", "latest_close", "change_points", "change_pct")
CALENDAR = gate.Calendar("authored-june", tuple(
    gate.Session(exchange, "Asia/Shanghai", day, f"{day}T15:00:00+08:00")
    for exchange in ("SSE", "SZSE") for day in ("2026-06-10", SESSIONS[0], SESSIONS[1], "2026-06-15")
))


def payload(symbol, rows):
    return json.dumps({"code": 200, "data": {
        "code": SYMBOLS[symbol], "adjust": "none",
        "rows": [{"date": session, "close": close} for session, close in rows],
    }}).encode()


def ingest(symbol, rows, **settings):
    return ingest_archive_response(payload(symbol, rows), symbol, SESSIONS, AS_OF,
                                   retrieved_at=RETRIEVED, **settings)


def complete_input(**settings):
    bars, diagnostics = [], {}
    for symbol, closes in zip(REQUIRED_SYMBOLS, CLOSES):
        diagnostics[symbol], pair = ingest(symbol, zip(SESSIONS, closes), **settings)
        bars.extend(pair)
    return tuple(bars), diagnostics


def stored_window(bars):
    with TemporaryDirectory() as temp, IndexBarStore(Path(temp) / "partial.sqlite3") as store:
        store.put_bars(bars)
        return store.load_window(SESSIONS, run_mode="synthetic_test")


class IndexBriefTests(unittest.TestCase):
    def assert_blocked(self, assessment, symbol, status, reason, comparison="NOT_COMPARED"):
        self.assertEqual((assessment["market_status"], assessment["gate_status"]), ("BLOCK", "BLOCK"))
        self.assertIs(assessment["publishable"], False)
        row = next(row for row in assessment["benchmarks"] if row["symbol"] == symbol)
        self.assertEqual((row["status"], row["reason"], row["official_comparison"]),
                         (status, reason, comparison))
        self.assertEqual([row[field] for field in NUMERIC_FIELDS], [None] * 4)
        self.assertIn(reason, assessment["reasons"])
        with self.assertRaises(Invalid) as caught:
            render_369_daily_brief(assessment)
        self.assertEqual(str(caught.exception), "publication_blocked:" + ",".join(assessment["reasons"]))

    def assert_partial_capture(self, rows, reason):
        bars, diagnostics = complete_input()
        diagnostics[FIRST], partial = ingest(FIRST, rows)
        self.assertEqual((diagnostics[FIRST].status, partial), (reason, ()))
        loaded = stored_window(bar for bar in bars if bar.symbol != FIRST)
        assessment = evaluate_369_market(SESSIONS, AS_OF, CALENDAR, bars=loaded, diagnostics=diagnostics)
        self.assert_blocked(assessment, FIRST, "missing", reason)

    def test_six_cells_round_trip_and_render_three_parts(self):
        bars, diagnostics = complete_input()
        with TemporaryDirectory() as temp:
            path = Path(temp) / "private.sqlite3"
            with IndexBarStore(path) as store:
                store.put_bars(bars)
            with IndexBarStore(path) as store:
                loaded = store.load_window(SESSIONS, run_mode="synthetic_test")
        self.assertCountEqual(loaded, bars)
        assessment = evaluate_369_market(SESSIONS, AS_OF, CALENDAR, bars=loaded, diagnostics=diagnostics)
        self.assertEqual((assessment["market_status"], assessment["gate_status"],
                          assessment["publishable"], assessment["live_verified"]),
                         ("PASS", "DEGRADED", True, False))
        self.assertEqual(assessment["reasons"], [])
        self.assertEqual([row["symbol"] for row in assessment["benchmarks"]], list(REQUIRED_SYMBOLS))
        expected = [("12345", "12357.5", "12.5", "0.1013"),
                    ("23456", "23431", "-25", "-0.1066"),
                    ("34567", "34567", "0", "0.0000")]
        self.assertEqual([tuple(row[key] for key in NUMERIC_FIELDS) for row in assessment["benchmarks"]],
                         expected)
        self.assertEqual([row["official_comparison"] for row in assessment["benchmarks"]],
                         ["NOT_COMPARED"] * 3)
        self.assertEqual(assessment["optional_context"], {
            name: {"status": "DEGRADED", "availability": "unavailable"} for name in ("KOSPI", "SP500")
        })
        self.assertEqual(assessment["flow_context"], {
            "status": "unavailable", "value": None, "unit": None, "reason": "not_integrated",
        })

        notes = {"news_items": ("Authored event",), "sector_notes": ("Authored sector hypothesis",)}
        report = render_369_daily_brief(assessment, **notes)
        self.assertEqual(report, render_369_daily_brief(assessment, **notes))
        self.assertEqual(len(report["report_id"]), 64)
        self.assertEqual(len(report["parts"]), 3)
        news, market, sectors = report["parts"]
        self.assertTrue(news.startswith("1. Sourced news and upcoming events"))
        self.assertIn("Authored event", news)
        self.assertTrue(market.startswith("2. Indices and available flow/turnover context"))
        self.assertTrue(sectors.startswith("3. Sectors, impact hypotheses, counterarguments, and invalidation conditions"))
        self.assertIn("Authored sector hypothesis", sectors)
        for symbol, values in zip(REQUIRED_SYMBOLS, expected):
            line = next(line for line in market.splitlines() if symbol in line)
            for detail in (*values[:3], values[3] + "%", " -> ".join(SESSIONS),
                           "status=obtained", "official_comparison=NOT_COMPARED", "official exchange publisher"):
                self.assertIn(detail, line)
        self.assertIn("Flow: unavailable (not_integrated; never zero-filled)", market)
        self.assertIn("Optional context: KOSPI unavailable (DEGRADED); SP500 unavailable (DEGRADED)", market)
        self.assertTrue(all(part in report["text"] for part in report["parts"]))
        empty = render_369_daily_brief(assessment)
        self.assertGreater(len(empty["parts"][0].splitlines()), 1)
        self.assertGreater(len(empty["parts"][2].splitlines()), 1)
        self.assertNotEqual(empty["report_id"], report["report_id"])

    def test_receipt_omits_levels_and_changes(self):
        bars, diagnostics = complete_input()
        assessment = evaluate_369_market(SESSIONS, AS_OF, CALENDAR, bars=bars, diagnostics=diagnostics)
        receipt = sanitize_market_receipt(assessment)
        self.assertEqual(receipt["obtained_cells"], 6)
        self.assertEqual(receipt["missing_benchmarks"], [])
        self.assertEqual(receipt["conflicting_benchmarks"], [])
        self.assertEqual(receipt["benchmarks"], [
            {"symbol": symbol, "status": "obtained", "official_comparison": "NOT_COMPARED", "reason": None}
            for symbol in REQUIRED_SYMBOLS
        ])
        for key in ("schema_version", "source_id", "run_mode", "as_of", "sessions", "market_status",
                    "gate_status", "publishable", "reasons", "optional_context", "flow_context"):
            self.assertEqual(receipt[key], assessment[key])
        serialized = json.dumps(receipt)
        for field in NUMERIC_FIELDS:
            self.assertNotIn(field, serialized)
            for benchmark in assessment["benchmarks"]:
                self.assertNotIn(json.dumps(benchmark[field]), serialized)

    def test_parser_and_ingestion_preserve_normalized_decimal_evidence(self):
        body = payload(FIRST, zip(SESSIONS, CLOSES[0]))
        diagnostic, closes = parse_archive_window(body, FIRST, SESSIONS, AS_OF)
        self.assertEqual(diagnostic.status, "complete_window")
        self.assertEqual(list(closes), list(SESSIONS))
        self.assertEqual(list(closes.values()), [Decimal("12345"), Decimal("12357.5")])
        self.assertTrue(all(isinstance(close, Decimal) for close in closes.values()))
        self.assertEqual(parse_archive_window(b"", FIRST, SESSIONS, AS_OF)[1], {})
        _, bars = ingest_archive_response(body, FIRST, SESSIONS, AS_OF, retrieved_at=RETRIEVED)
        self.assertEqual([bar.session_id for bar in bars], list(SESSIONS))
        self.assertTrue(all(bar.close == closes[bar.session_id] and bar.payload_sha256 == digest(body)
                            for bar in bars))

    def test_stale_window(self):
        self.assert_partial_capture([(SESSIONS[0], 12345)], "stale_window")

    def test_missing_previous_close(self):
        self.assert_partial_capture([(SESSIONS[1], 12357.5)], "missing_previous_close")

    def test_empty_window(self):
        self.assert_partial_capture([], "empty_window")

    def test_one_missing_index_blocks_otherwise_complete_assessment(self):
        bars, _ = complete_input()
        assessment = evaluate_369_market(SESSIONS, AS_OF, CALENDAR, bars=stored_window(bars[:-2]))
        self.assert_blocked(assessment, REQUIRED_SYMBOLS[-1], "missing", "missing_window")
        receipt = sanitize_market_receipt(assessment)
        self.assertEqual((receipt["obtained_cells"], receipt["missing_benchmarks"]),
                         (4, [REQUIRED_SYMBOLS[-1]]))

    def test_incomplete_stored_pairs_name_the_missing_session(self):
        bars, _ = complete_input()
        for index, session in enumerate(("previous", "latest")):
            with self.subTest(session=session):
                assessment = evaluate_369_market(SESSIONS, AS_OF, CALENDAR, bars=bars[:index] + bars[index + 1:])
                self.assert_blocked(assessment, FIRST, "missing", f"missing_{session}_close")

    def test_noncomplete_diagnostic_blocks_even_with_two_stored_closes(self):
        bars, diagnostics = complete_input()
        diagnostics[FIRST], _ = ingest(FIRST, [])
        assessment = evaluate_369_market(SESSIONS, AS_OF, CALENDAR, bars=bars, diagnostics=diagnostics)
        self.assert_blocked(assessment, FIRST, "missing", "empty_window")

    def test_conflicting_duplicate_rows_block(self):
        bars, diagnostics = complete_input()
        diagnostic, rejected = ingest(FIRST, [*zip(SESSIONS, CLOSES[0]), (SESSIONS[1], 12358)])
        self.assertEqual((diagnostic.status, diagnostic.conflicting_rows, rejected), ("rejected_window", 2, ()))
        diagnostics[FIRST] = diagnostic
        assessment = evaluate_369_market(SESSIONS, AS_OF, CALENDAR, bars=bars, diagnostics=diagnostics)
        self.assert_blocked(assessment, FIRST, "conflicting", "conflicting_market_evidence")
        self.assertEqual(sanitize_market_receipt(assessment)["conflicting_benchmarks"], [FIRST])

    def test_official_comparison_mismatch_blocks_complete_window(self):
        bars, diagnostics = complete_input()
        for session in SESSIONS:
            with self.subTest(session=session):
                mismatched = tuple(replace(bar, official_comparison="MISMATCH")
                                   if (bar.symbol, bar.session_id) == (FIRST, session) else bar for bar in bars)
                assessment = evaluate_369_market(SESSIONS, AS_OF, CALENDAR, bars=mismatched, diagnostics=diagnostics)
                self.assertEqual(assessment["reasons"], ["official_comparison_mismatch"])
                self.assert_blocked(assessment, FIRST, "conflicting", "official_comparison_mismatch", "MISMATCH")
                receipt = sanitize_market_receipt(assessment)
                self.assertEqual(receipt["conflicting_benchmarks"], [FIRST])
                self.assertEqual(receipt["obtained_cells"], 4)

    def test_matched_benchmarks_remain_publishable(self):
        bars, diagnostics = complete_input(official_comparison="MATCHED")
        assessment = evaluate_369_market(SESSIONS, AS_OF, CALENDAR, bars=bars, diagnostics=diagnostics)
        self.assertEqual((assessment["market_status"], assessment["gate_status"]), ("PASS", "DEGRADED"))
        self.assertIs(assessment["publishable"], True)
        self.assertEqual(assessment["reasons"], [])
        self.assertEqual(sanitize_market_receipt(assessment)["obtained_cells"], 6)
        market = render_369_daily_brief(assessment)["parts"][1]
        self.assertEqual(market.count("official_comparison=MATCHED"), len(REQUIRED_SYMBOLS))

    def test_invalid_row_does_not_mask_conflicting_closes(self):
        bars, diagnostics = complete_input()
        previous, latest = SESSIONS
        diagnostic, rejected = ingest(FIRST, [(previous, 100), (latest, 101), (latest, 102), (latest, None)])
        self.assertEqual((diagnostic.status, diagnostic.conflicting_rows, diagnostic.rejected_rows, rejected),
                         ("rejected_window", 2, 1, ()))
        diagnostics[FIRST] = diagnostic
        loaded = stored_window(bar for bar in bars if bar.symbol != FIRST)
        assessment = evaluate_369_market(SESSIONS, AS_OF, CALENDAR, bars=loaded, diagnostics=diagnostics)
        self.assert_blocked(assessment, FIRST, "conflicting", "conflicting_market_evidence")

    def test_cross_capture_conflicting_close_is_preserved_and_blocks(self):
        bars, diagnostics = complete_input()
        _, second_pair = ingest(FIRST, zip(SESSIONS, (CLOSES[0][0], 12358)))
        with TemporaryDirectory() as temp, IndexBarStore(Path(temp) / "conflict.sqlite3") as store:
            store.put_bars(bars)
            store.put_bars(second_pair)
            loaded = store.load_window(SESSIONS, run_mode="synthetic_test")
        self.assertEqual(len(loaded), 7)
        assessment = evaluate_369_market(SESSIONS, AS_OF, CALENDAR, bars=loaded, diagnostics=diagnostics)
        self.assert_blocked(assessment, FIRST, "conflicting", "conflicting_market_evidence")

    def test_equivalent_captures_deduplicate_and_load_only_requested_sessions(self):
        bars, _ = complete_input()
        same_close = replace(bars[0], close=Decimal("12345.00"), payload_sha256=digest(b"higher scale"))
        older = replace(bars[0], session_id="2026-06-10")
        with TemporaryDirectory() as temp, IndexBarStore(Path(temp) / "dedup.sqlite3") as store:
            store.put_bars(bars)
            store.put_bars(iter((*bars, same_close, older)))
            self.assertCountEqual(store.load_window(SESSIONS, run_mode="synthetic_test"), bars)

    def test_store_rejects_path_inside_checkout(self):
        with self.assertRaisesRegex(Invalid, "outside checkout"):
            IndexBarStore(Path(__file__).resolve().parents[2] / "p4idx-forbidden.sqlite3")

    def test_weekend_sessions_are_rejected(self):
        for sessions in (("2026-06-12", "2026-06-13"), ("2026-06-14", "2026-06-15")):
            with self.subTest(sessions=sessions), self.assertRaisesRegex(Invalid, "^non_trading_session$"):
                evaluate_369_market(sessions, "2026-06-15T08:10:00Z", CALENDAR)

    def test_calendar_requires_latest_two_completed_sessions_for_both_exchanges(self):
        bars, _ = complete_input()
        exchanges = ("SSE", "SZSE")
        older = "2026-06-10"
        with self.assertRaisesRegex(Invalid, "^explicit_calendar_required$"):
            evaluate_369_market(SESSIONS, AS_OF, None, bars=bars)
        self.assertEqual(evaluate_369_market(SESSIONS, AS_OF, CALENDAR, bars=bars)["market_status"], "PASS")
        for bad_pair in ((older, SESSIONS[1]), (older, SESSIONS[0])):
            with self.subTest(bad_pair=bad_pair), self.assertRaisesRegex(Invalid, "^nonconsecutive_sessions$"):
                evaluate_369_market(bad_pair, AS_OF, CALENDAR)
        for exchange in exchanges:
            incomplete = replace(CALENDAR, sessions=tuple(s for s in CALENDAR.sessions
                                 if (s.calendar_id, s.session_id) != (exchange, SESSIONS[0])))
            with self.subTest(exchange=exchange), self.assertRaisesRegex(Invalid, "^nonconsecutive_sessions$"):
                evaluate_369_market(SESSIONS, AS_OF, incomplete)

    def test_as_of_filters_sqlite_and_rejects_direct_later_capture(self):
        bars, _ = complete_input()
        bars = (replace(bars[0], retrieved_at="2026-06-12T16:10:00+08:00"), *bars[1:])
        late = replace(bars[1], close=Decimal("12358"), retrieved_at="2026-06-12T04:11:00-04:00",
                       as_of="2026-06-12T08:12:00Z")
        with TemporaryDirectory() as temp, IndexBarStore(Path(temp) / "cutoff.sqlite3") as store:
            store.put_bars((*bars, late))
            loaded = store.load_window(SESSIONS, run_mode="synthetic_test")
            at_cutoff = store.load_window(SESSIONS, run_mode="synthetic_test", as_of=AS_OF)
        self.assertCountEqual(loaded, (*bars, late))
        self.assertCountEqual(at_cutoff, bars)
        self.assertEqual(evaluate_369_market(SESSIONS, AS_OF, CALENDAR, bars=at_cutoff)["market_status"], "PASS")
        with self.assertRaisesRegex(Invalid, "^bar_retrieved_after_as_of$"):
            evaluate_369_market(SESSIONS, AS_OF, CALENDAR, bars=loaded)

    def test_sqlite_preserves_earliest_retrieval_regardless_of_insertion_order(self):
        bars, _ = complete_input()
        timely_conflict = replace(bars[1], close=Decimal("12358"), retrieved_at="2026-06-12T16:06:00+08:00")
        late_same_close = replace(bars[1], close=Decimal("12358"), retrieved_at="2026-06-12T04:15:00-04:00",
                                  as_of="2026-06-12T08:16:00Z")
        for order in ((late_same_close, timely_conflict), (timely_conflict, late_same_close)):
            with self.subTest(first=order[0].retrieved_at), TemporaryDirectory() as temp:
                path = Path(temp) / "order.sqlite3"
                with IndexBarStore(path) as db_a, IndexBarStore(path) as db_b:
                    db_a.put_bars((*bars, order[0]))
                    db_b.put_bars((order[1],))
                    at_cutoff = db_a.load_window(SESSIONS, run_mode="synthetic_test", as_of=AS_OF)
                assessment = evaluate_369_market(SESSIONS, AS_OF, CALENDAR, bars=at_cutoff)
                self.assert_blocked(assessment, FIRST, "conflicting", "conflicting_market_evidence")

    def test_sub_minimum_close_returns_rejected_diagnostic_instead_of_raising(self):
        bars, diagnostics = complete_input()
        diagnostics[FIRST], rejected = ingest(FIRST, [(SESSIONS[0], 1e-31), (SESSIONS[1], 100)])
        self.assertEqual((diagnostics[FIRST].status, diagnostics[FIRST].rejected_rows, rejected),
                         ("rejected_window", 1, ()))
        assessment = evaluate_369_market(
            SESSIONS, AS_OF, CALENDAR, bars=stored_window(bar for bar in bars if bar.symbol != FIRST),
            diagnostics=diagnostics,
        )
        self.assert_blocked(assessment, FIRST, "missing", "rejected_window")

    def test_high_precision_closes_keep_exact_change_and_large_percentage(self):
        diagnostic, bars = ingest(FIRST, zip(SESSIONS, (1e-30, 100)))
        assessment = evaluate_369_market(SESSIONS, AS_OF, CALENDAR, bars=bars, diagnostics={FIRST: diagnostic})
        row = assessment["benchmarks"][0]
        self.assertEqual((row["status"], row["change_points"], row["change_pct"]),
                         ("obtained", "99.999999999999999999999999999999", "9999999999999999999999999999999900.0000"))

    def test_publication_rechecks_benchmarks_in_pass_assessment(self):
        bars, _ = complete_input()
        assessment = evaluate_369_market(SESSIONS, AS_OF, CALENDAR, bars=bars)
        first, *rest = assessment["benchmarks"]
        for benchmarks in ([], assessment["benchmarks"][::-1],
                           [dict(first, status="missing"), *rest],
                           [dict(first, previous_close=None), *rest], [dict(first, latest_close=None), *rest]):
            with self.subTest(benchmarks=benchmarks), self.assertRaisesRegex(
                    Invalid, "^publication_blocked:incomplete_required_benchmarks$"):
                render_369_daily_brief({"market_status": "PASS", "sessions": list(SESSIONS), "benchmarks": benchmarks})

    def test_publication_rejects_official_comparison_mismatch_in_pass_assessment(self):
        bars, _ = complete_input()
        assessment = evaluate_369_market(SESSIONS, AS_OF, CALENDAR, bars=bars)
        first, *rest = assessment["benchmarks"]
        forged = dict(assessment, market_status="PASS", benchmarks=[dict(first, official_comparison="MISMATCH"), *rest])
        with self.assertRaisesRegex(Invalid, "^publication_blocked:official_comparison_mismatch$"):
            render_369_daily_brief(forged)

    def test_mixed_run_modes_are_rejected(self):
        bars, _ = complete_input()
        live, _ = complete_input(run_mode="live_observation")
        with self.assertRaisesRegex(Invalid, "mixed_run_mode"):
            evaluate_369_market(SESSIONS, AS_OF, CALENDAR, bars=(*bars, live[0]))

    def test_live_observation_mode_uses_same_schema_without_live_verification(self):
        live, live_diagnostics = complete_input(run_mode="live_observation")
        synthetic, synthetic_diagnostics = complete_input()
        with TemporaryDirectory() as temp, IndexBarStore(Path(temp) / "modes.sqlite3") as store:
            store.put_bars((*live, *synthetic))
            for mode, bars, diagnostics in (("live_observation", live, live_diagnostics),
                                             ("synthetic_test", synthetic, synthetic_diagnostics)):
                with self.subTest(mode=mode):
                    loaded = store.load_window(SESSIONS, run_mode=mode)
                    self.assertCountEqual(loaded, bars)
                    assessment = evaluate_369_market(SESSIONS, AS_OF, CALENDAR, bars=loaded,
                                                     diagnostics=diagnostics, run_mode=mode)
                    self.assertEqual((assessment["run_mode"], assessment["market_status"],
                                      assessment["live_verified"]), (mode, "PASS", False))

    def test_comparison_status_uses_both_sessions_and_is_order_independent(self):
        bars, _ = complete_input()
        bars = tuple(replace(bar, official_comparison=status) for bar, status in zip(bars, (
            "MATCHED", "MATCHED", "MATCHED", "NOT_COMPARED", "NOT_COMPARED", "MISMATCH",
        )))
        assessment = evaluate_369_market(SESSIONS, AS_OF, CALENDAR, bars=bars)
        self.assertEqual([row["official_comparison"] for row in assessment["benchmarks"]],
                         ["MATCHED", "NOT_COMPARED", "MISMATCH"])
        self.assertEqual(assessment, evaluate_369_market(SESSIONS, AS_OF, CALENDAR, bars=reversed(bars)))
        with self.assertRaises(FrozenInstanceError):
            bars[0].official_comparison = "NOT_COMPARED"
        for field, value in (("provider_code", "wrong"), ("calendar_id", "wrong"), ("close", Decimal("NaN")),
                             ("close", 12345), ("close", Decimal("0")), ("close", Decimal("1e-100")),
                             ("run_mode", "unknown"), ("official_comparison", "unknown"), ("adjustment", "qfq"),
                             ("retrieved_at", "2026-06-12T08:11:00Z"), ("payload_sha256", "invalid")):
            with self.subTest(field=field, value=value), self.assertRaises(Invalid):
                replace(bars[0], **{field: value})
