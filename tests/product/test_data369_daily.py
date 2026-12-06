"""Authored payloads only; no provider communication, credentials or data."""

from dataclasses import asdict
from decimal import Decimal
import json
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from market_intelligence import data369_daily as provider
from market_intelligence.models import Invalid


SESSIONS = ("2026-06-11", "2026-06-12")
AS_OF = "2026-06-12T08:01:00Z"
SYMBOL = "000001.SH"
EARLY = {"date": SESSIONS[0], "close": 11}
LATEST = {"date": SESSIONS[1], "close": 12}


def payload(rows, *, code="sh000001", adjustment="none", status=200):
    return json.dumps({"code": status, "message": "INJECTED_IGNORED",
                       "data": {"code": code, "adjust": adjustment, "rows": rows}}).encode()


class DailyArchiveTests(unittest.TestCase):
    def inspect(self, body):
        return provider.inspect_archive(body, SYMBOL, SESSIONS, AS_OF)

    def test_exact_symbols_and_bounded_get(self):
        for symbol, vendor in [("000001.SH", "sh000001"), ("399001.SZ", "sz399001"),
                               ("399006.SZ", "sz399006")]:
            with self.subTest(symbol=symbol):
                parsed = urlsplit(provider.request_url(symbol, SESSIONS, AS_OF))
                self.assertEqual((parsed.scheme, parsed.netloc, parsed.path),
                                 ("https", "api.369.top", "/api/a/stock/day_kline"))
                self.assertEqual(parse_qs(parsed.query), {
                    "code": [vendor], "start_date": [SESSIONS[0]], "end_date": [SESSIONS[1]],
                    "limit": ["4"], "fields": ["date,close"],
                })
                result = provider.inspect_archive(payload([EARLY, LATEST], code=vendor),
                                                  symbol, SESSIONS, AS_OF)
                self.assertEqual((result.status, result.accepted_sessions), ("complete_window", 2))

    def test_unsupported_symbols_are_not_coerced(self):
        for symbol in ("000001", "000001.SZ", "sz000001", "sp500", None, []):
            with self.subTest(symbol=symbol), self.assertRaisesRegex(Invalid, "unsupported_symbol"):
                provider.request_url(symbol, SESSIONS, AS_OF)

    def test_cutoff_uses_shanghai_time_and_never_calls_scope_final(self):
        with self.assertRaisesRegex(Invalid, "before_archive_candidate_time"):
            provider.request_url(SYMBOL, SESSIONS, "2026-06-12T07:59:59Z")
        result = provider.request_url(SYMBOL, SESSIONS, "2026-06-12T08:00:00Z")
        self.assertTrue(result.startswith(provider.ENDPOINT))

    def test_malformed_future_reverse_and_unbounded_windows(self):
        for sessions in ([], ("2026-06-11",), SESSIONS[::-1], ("2026-6-11", SESSIONS[1]),
                         ("2026-05-01", SESSIONS[1]), ("2026-06-12", "2026-06-13")):
            with self.subTest(sessions=sessions), self.assertRaises(Invalid):
                provider.request_url(SYMBOL, sessions, AS_OF)

    def test_overflow_in_timestamp_conversion_is_a_closed_failure(self):
        for as_of in ("9999-12-31T20:00:00Z", "0001-01-01T00:00:00+09:00"):
            with self.subTest(as_of=as_of):
                with self.assertRaisesRegex(Invalid, "invalid_as_of"):
                    provider.request_url(SYMBOL, SESSIONS, as_of)
                with self.assertRaisesRegex(Invalid, "invalid_as_of"):
                    provider.inspect_archive(b"{}", SYMBOL, SESSIONS, as_of)

    def test_identical_duplicates_are_deduped_without_exporting_rows(self):
        result = self.inspect(payload([LATEST, EARLY, dict(LATEST, close=12.0)]))
        self.assertEqual(asdict(result), {
            "status": "complete_window", "accepted_sessions": 2, "duplicate_rows": 1,
            "conflicting_rows": 0, "rejected_rows": 0, "missing_sessions": (),
        })

    def test_conflicting_duplicates_reject_the_whole_observation(self):
        result = self.inspect(payload([EARLY, LATEST, dict(LATEST, close=13)]))
        self.assertEqual((result.status, result.accepted_sessions, result.conflicting_rows,
                          result.missing_sessions), ("rejected_window", 1, 2, (SESSIONS[-1],)))

    def test_invalid_duplicate_cannot_hide_acceptance(self):
        for duplicate in (dict(LATEST, close=-1), dict(LATEST, code="sz000001")):
            with self.subTest(duplicate=duplicate):
                result = self.inspect(payload([EARLY, LATEST, duplicate]))
                self.assertEqual((result.status, result.rejected_rows, result.accepted_sessions),
                                 ("rejected_window", 2, 1))

    def test_stale_latest_only_and_empty_responses_are_distinct(self):
        for rows, status in [([EARLY], "stale_window"),
                             ([LATEST], "missing_previous_close"), ([], "empty_window")]:
            with self.subTest(status=status):
                self.assertEqual(self.inspect(payload(rows)).status, status)

    def test_outside_window_and_invalid_row_values_fail_closed(self):
        for row in (dict(LATEST, date="2026-06-13"), {"date": []}, dict(LATEST, close=True),
                    dict(LATEST, close="12"), dict(LATEST, close=0), {}, []):
            with self.subTest(row=row):
                result = self.inspect(payload([EARLY, row]))
                self.assertEqual((result.status, result.rejected_rows), ("rejected_window", 1))

    def test_bad_encoding_size_and_ambiguous_json_have_no_payload_output(self):
        for body, status in [
            (b"", "invalid_body"), (bytearray(b"{}"), "invalid_body"),
            (b" " * (provider.MAX_BODY_BYTES + 1), "invalid_body"), (b"\xff", "invalid_json"),
            (b'{"code": 0, "code": 1}', "invalid_json"),
            (b'{"x": NaN}', "invalid_json"), (b"[" * 3000 + b"]" * 3000, "invalid_json"),
        ]:
            with self.subTest(status=status):
                self.assertEqual(self.inspect(body), provider.ArchiveDiagnostic(
                    status, missing_sessions=SESSIONS))

    def test_depth_32_is_allowed_and_33_is_rejected_before_decoding(self):
        def body_at_depth(depth):
            extra = None
            for level in range(depth - 1):
                extra = [extra] if level % 2 else {"nested": extra}
            envelope = json.loads(payload([EARLY, LATEST]))
            envelope["extra"] = extra
            return json.dumps(envelope).encode()

        at_limit = self.inspect(body_at_depth(32))
        self.assertEqual((at_limit.status, at_limit.accepted_sessions), ("complete_window", 2))
        too_deep = body_at_depth(33)
        with patch.object(provider.json, "loads", side_effect=AssertionError("decoder called")):
            result = self.inspect(too_deep)
        self.assertEqual(result, provider.ArchiveDiagnostic("invalid_json", missing_sessions=SESSIONS))

    def test_escaped_quotes_backslashes_and_literal_brackets_do_not_add_depth(self):
        envelope = json.loads(payload([EARLY, LATEST]))
        envelope["message"] = (r'\"' + "[{" * 40 + "}]") * 2 + "\\"
        result = self.inspect(json.dumps(envelope).encode())
        self.assertEqual((result.status, result.accepted_sessions), ("complete_window", 2))

    def test_provider_message_mismatch_and_wrong_adjustment_do_not_leak(self):
        for body, status in [
            (payload([], status=401), "invalid_envelope"), (payload([], status=False), "invalid_envelope"),
            (payload([], status=0), "invalid_envelope"),
            (payload([], code="sz000001"), "wrong_symbol"),
            (payload([], adjustment="qfq"), "wrong_adjustment"),
            (payload([LATEST] * 5), "invalid_rows"),
        ]:
            with self.subTest(status=status):
                result = self.inspect(body)
                self.assertEqual(result.status, status)
                self.assertNotIn("INJECTED_IGNORED", repr(result))


class TurnoverArchiveTests(unittest.TestCase):
    def parse(self, body):
        return provider.parse_archive_window_with_turnover(body, SYMBOL, SESSIONS, AS_OF)

    def test_amount_field_is_opt_in(self):
        expected = (provider.ENDPOINT + "?code=sh000001&start_date=2026-06-11"
                    "&end_date=2026-06-12&limit=4&fields=date%2Cclose")
        self.assertEqual(provider.request_url(SYMBOL, SESSIONS, AS_OF), expected)
        self.assertEqual(provider.request_url(SYMBOL, SESSIONS, AS_OF, include_turnover=False),
                         expected)
        self.assertEqual(provider.request_url(SYMBOL, SESSIONS, AS_OF, include_turnover=True),
                         expected + "%2Camount")

    def test_turnover_flag_must_be_a_keyword_boolean(self):
        for flag in (None, 0, 1, "true", []):
            with self.subTest(flag=flag), self.assertRaisesRegex(Invalid, "^invalid_turnover_flag$"):
                provider.request_url(SYMBOL, SESSIONS, AS_OF, include_turnover=flag)
        with self.assertRaises(TypeError):
            provider.request_url(SYMBOL, SESSIONS, AS_OF, True)

    def test_integer_and_fractional_amounts_return_exact_decimals(self):
        body = payload([dict(EARLY, amount=9007199254740993), dict(LATEST, amount="FRACTION")])
        body = body.replace(b'"FRACTION"', b'12.000000000000000001')
        diagnostic, closes, turnovers = self.parse(body)
        self.assertEqual(diagnostic, provider.ArchiveDiagnostic("complete_window", accepted_sessions=2))
        self.assertEqual(closes, {SESSIONS[0]: Decimal("11"), SESSIONS[1]: Decimal("12")})
        self.assertEqual(turnovers, {SESSIONS[0]: Decimal("9007199254740993"),
                                     SESSIONS[1]: Decimal("12.000000000000000001")})
        for value in (*closes.values(), *turnovers.values()):
            self.assertIs(type(value), Decimal)

    def test_zero_and_upper_bound_are_valid_amounts(self):
        diagnostic, _, turnovers = self.parse(payload([dict(EARLY, amount=0),
                                                       dict(LATEST, amount=10**18)]))
        self.assertEqual(diagnostic.status, "complete_window")
        self.assertEqual(turnovers, {SESSIONS[0]: Decimal("0"), SESSIONS[1]: Decimal("1e18")})

    def test_absent_and_null_amounts_are_missing_and_deduplicate(self):
        rows = [EARLY, dict(EARLY, amount=None), dict(LATEST, amount=None)]
        diagnostic, _, turnovers = self.parse(payload(rows))
        self.assertEqual((diagnostic.status, diagnostic.duplicate_rows), ("complete_window", 1))
        self.assertEqual(turnovers, dict.fromkeys(SESSIONS))

    def test_identical_close_and_amount_pairs_deduplicate(self):
        rows = [dict(LATEST, amount=123), EARLY, dict(LATEST, close=12.0, amount=123.0)]
        diagnostic, _, turnovers = self.parse(payload(rows))
        self.assertEqual((diagnostic.status, diagnostic.duplicate_rows), ("complete_window", 1))
        self.assertEqual(turnovers, {SESSIONS[0]: None, SESSIONS[1]: Decimal("123")})

    def test_bad_amount_rejects_session_even_with_a_valid_duplicate(self):
        for amount in (-1, False, True, "12.5", 10**18 + 1, [], {}):
            with self.subTest(amount=amount):
                rows = [EARLY, dict(LATEST, amount=1), dict(LATEST, amount=amount)]
                self.assertEqual(self.parse(payload(rows)), (provider.ArchiveDiagnostic(
                    "rejected_window", accepted_sessions=1, rejected_rows=2,
                    missing_sessions=(SESSIONS[1],)), {}, {}))

    def test_conflict_in_either_close_or_amount_rejects_both_maps(self):
        for duplicate in (dict(LATEST, amount=2), LATEST, dict(LATEST, amount=None),
                          dict(LATEST, close=13, amount=1)):
            with self.subTest(duplicate=duplicate):
                rows = [EARLY, dict(LATEST, amount=1), duplicate]
                self.assertEqual(self.parse(payload(rows)), (provider.ArchiveDiagnostic(
                    "rejected_window", accepted_sessions=1, conflicting_rows=2,
                    missing_sessions=(SESSIONS[1],)), {}, {}))

    def test_turnover_parser_preserves_close_and_column_checks(self):
        for row in (dict(LATEST, extra=0), dict(LATEST, close=0), dict(LATEST, close=True),
                    dict(LATEST, close="12"), dict(LATEST, code="sz399001")):
            with self.subTest(row=row):
                self.assertEqual(self.parse(payload([EARLY, dict(row, amount=1)])),
                                 (provider.ArchiveDiagnostic("rejected_window", accepted_sessions=1,
                                  rejected_rows=1, missing_sessions=(SESSIONS[1],)), {}, {}))

    def test_original_parser_still_rejects_amount_column(self):
        for amount in (0, None):
            with self.subTest(amount=amount):
                result = provider.parse_archive_window(payload([EARLY, dict(LATEST, amount=amount)]),
                                                       SYMBOL, SESSIONS, AS_OF)
                self.assertEqual(result, (provider.ArchiveDiagnostic(
                    "rejected_window", accepted_sessions=1, rejected_rows=1,
                    missing_sessions=(SESSIONS[1],)), {}))

    def test_partial_and_invalid_windows_preserve_diagnostics_and_return_empty_maps(self):
        for body in (payload([]), payload([EARLY]), payload([LATEST]), payload([LATEST] * 5),
                     payload([], adjustment="qfq"), payload([], code="sz399001"), payload([], status=False),
                     b" " * (provider.MAX_BODY_BYTES + 1), b"[" * 33 + b"]" * 33,
                     b'{"code":200,"code":200}', payload([dict(EARLY, amount=float("nan")), LATEST])):
            with self.subTest(body=body[:60]):
                diagnostic, _ = provider.parse_archive_window(body, SYMBOL, SESSIONS, AS_OF)
                self.assertNotEqual(diagnostic.status, "complete_window")
                self.assertEqual(self.parse(body), (diagnostic, {}, {}))
