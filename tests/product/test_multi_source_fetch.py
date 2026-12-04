"""Offline P4LIVENEWS tests. All responses and journals are test-owned."""

from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from email.utils import format_datetime
import gzip
import json
from pathlib import Path
import socket
import subprocess
from tempfile import TemporaryDirectory
from threading import Event
from time import monotonic
import unittest
from unittest.mock import Mock, call, patch
from urllib.parse import parse_qs

from market_intelligence import multi_source_fetch as fetch
from market_intelligence import multi_source_news as news
from market_intelligence.models import Invalid, stamp


NOW = datetime(2026, 12, 3, 10, tzinfo=timezone.utc)
SNAPSHOT = "a" * 64
FED = "fed_press"
SEC = "sec_edgar"
CNINFO = "cninfo_disclosure"
MARKER = "Authored fixture headline"


def rss(source=FED, published=NOW):
    link = news.SOURCE_REGISTRY[source]["prefixes"][0] + "fixture"
    return (
        '<rss version="2.0"><channel><title>Test feed</title>'
        f"<item><title>{MARKER}</title><link>{link}</link>"
        f"<pubDate>{format_datetime(published, usegmt=True)}</pubDate></item></channel></rss>"
    ).encode()


def submissions():
    count = 600
    return {
        "cik": "0001045810",
        "name": "Fixture Company",
        "filings": {"recent": {
            "accessionNumber": [f"0001045810-26-{i:06d}" for i in range(count)],
            "form": ["8-K"] * count,
            "acceptanceDateTime": [stamp(NOW)] * count,
            "primaryDocument": ["fixture.htm"] * count,
            "primaryDocDescription": ["X" * 1000] * count,
        }},
    }


def success(request):
    source = request["source_id"]
    if source == SEC:
        return 200, {}, json.dumps(submissions()).encode()
    if source == CNINFO:
        announcement = {
            "secCode": "000001", "secName": "示例公司", "announcementTitle": MARKER,
            "announcementTime": int(NOW.timestamp() * 1000), "adjunctUrl": "finalpage/fixture.pdf",
        }
        return 200, {}, json.dumps({"announcements": [announcement]}).encode()
    return 200, {}, rss(source)


def last_attempt(observation, source=FED):
    return observation["sources"][source]["attempts"][-1]


class MultiSourceFetchTests(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.journal = Path(temporary.name) / "attempts.json"
        self.enterContext(patch.object(Path, "home", return_value=self.journal.parent))
        # Even if the fetcher accidentally ignores the injected transport, fail before DNS or I/O.
        self.dns = self.enterContext(patch("socket.getaddrinfo", side_effect=AssertionError("unexpected DNS")))
        self.sock = self.enterContext(patch("socket.socket", side_effect=AssertionError("unexpected socket")))

    def probe(self, transport=success, *, sources=(FED,), limit=1, authorize=lambda: SNAPSHOT, path=None,
              now=NOW):
        return fetch.run_live_probe(
            authorize, snapshot_id=SNAPSHOT, journal_path=path or self.journal,
            max_attempts_per_source_this_run=limit, sources=sources, transport=transport,
            clock=lambda: now,
        )

    def test_pending_is_strict_and_cannot_attest_terminal_readiness(self):
        pending = fetch.pending(SNAPSHOT)
        self.assertEqual(pending, {
            "schema_version": 1, "package": "P4LIVENEWS", "operation_id": fetch.OPERATION_ID,
            "snapshot_id": SNAPSHOT, "status": "NOT_RUN", "per_source_max_attempts": 5,
            "max_total_requests": 30, "total_requests_used": 0, "live_verified_count": 0,
            "abandoned_count": 0, "zero_raw_payloads_persisted": True, "zero_secrets_accessed": True,
            "live_verified_sources": [], "abandoned_sources": [], "sources": {},
        })
        self.assertEqual(fetch.validate_observation(pending, SNAPSHOT), pending)
        with self.assertRaises(Invalid):
            fetch.validate_observation(pending, SNAPSHOT, terminal=True)
        for changes in ({"schema_version": True}, {"zero_secrets_accessed": 1},
                        {"total_requests_used": False}, {"extra": None}, {"snapshot_id": "b" * 64}):
            with self.subTest(changes=changes), self.assertRaises(Invalid):
                fetch.validate_observation(dict(pending, **changes), SNAPSHOT)

    def test_six_official_formats_reach_terminal_with_only_fresh_evidence(self):
        calls = Mock(side_effect=success)
        receipt = self.probe(calls, sources=fetch.SOURCES)
        with self.assertRaisesRegex(Invalid, "^offline_test_attempt_not_allowed_for_release$"):
            fetch.validate_observation(receipt, SNAPSHOT, terminal=True)
        self.assertEqual(fetch.validate_observation(receipt, SNAPSHOT, terminal=True, allow_offline_test=True), receipt)
        self.assertEqual((receipt["status"], receipt["live_verified_count"], receipt["total_requests_used"]),
                         ("COMPLETED", 6, 6))
        self.assertEqual(set(receipt["live_verified_sources"]), set(fetch.SOURCES))
        self.assertEqual(receipt["abandoned_sources"], [])
        for source in fetch.SOURCES:
            row = receipt["sources"][source]
            self.assertEqual(row["status"], "live_verified")
            self.assertIsNone(row["abandoned_root_cause"])
            self.assertEqual(last_attempt(receipt, source)["outcome"], "verified")
            self.assertGreater(last_attempt(receipt, source)["fresh_count"], 0)
        self.assertLessEqual(last_attempt(receipt, SEC)["accepted_items"], 200)
        serialized = json.dumps(receipt) + self.journal.read_text(encoding="utf-8")
        for raw_value in (MARKER, "https://", "Fixture Company", "fixture.htm", "fixture.pdf"):
            self.assertNotIn(raw_value, serialized)
        self.assertEqual(self.probe(calls, sources=fetch.SOURCES), receipt)
        self.assertEqual(calls.call_count, 6)
        self.dns.assert_not_called()

    def test_sec_projection_preserves_aligned_prefixes_and_discards_extra_fields(self):
        raw = submissions()
        body = json.dumps(raw).encode()
        self.assertGreater(len(body), news.MAX_BODY_BYTES)
        self.assertGreater(len(raw["filings"]["recent"]["form"]), news.MAX_ITEMS)
        for max_rows in (3, 200):
            with self.subTest(max_rows=max_rows):
                projected = fetch._project_sec_submissions(body, max_rows=max_rows)
                result = json.loads(projected)
                self.assertLess(len(projected), news.MAX_BODY_BYTES)
                self.assertEqual(set(result), {"cik", "name", "filings"})
                self.assertEqual((result["cik"], result["name"]), (raw["cik"], raw["name"]))
                columns = result["filings"]["recent"]
                self.assertEqual(set(columns), {"accessionNumber", "form", "acceptanceDateTime", "primaryDocument"})
                for key, values in columns.items():
                    self.assertEqual(values, raw["filings"]["recent"][key][:max_rows])

    def test_sec_projection_reduces_row_count_when_selected_columns_exceed_parser_limit(self):
        raw = submissions()
        recent = raw["filings"]["recent"]
        recent.pop("primaryDocDescription")
        recent["primaryDocument"][:200] = ["界" * 1000] * 200
        body = json.dumps(raw, ensure_ascii=False).encode()
        self.assertLess(len(body), fetch.MAX_FETCH_BYTES)
        projected = fetch._project_sec_submissions(body)
        self.assertLess(len(projected), news.MAX_BODY_BYTES)
        columns = json.loads(projected)["filings"]["recent"]
        length = len(columns["form"])
        self.assertGreater(length, 0)
        self.assertLess(length, 200)
        for key, values in columns.items():
            self.assertEqual(values, recent[key][:length])

    def test_gzip_response_passes_without_persisting_text(self):
        response = (200, {"content-encoding": "gzip"}, gzip.compress(rss()))
        receipt = self.probe(lambda request: response)
        self.assertEqual(last_attempt(receipt)["outcome"], "verified")
        self.assertNotIn(MARKER, self.journal.read_text(encoding="utf-8"))

    def test_gzip_bomb_and_incomplete_stream_are_rejected(self):
        for name, body, code in (
            ("oversize", gzip.compress(b"z" * (fetch.MAX_FETCH_BYTES + 1)), "gzip_too_large"),
            ("broken", b"not a gzip stream", "invalid_gzip"),
            ("truncated", gzip.compress(rss())[:-2], "invalid_gzip"),
        ):
            with self.subTest(name=name):
                receipt = self.probe(lambda req: (200, {"Content-Encoding": "gzip"}, body))
                self.assertEqual(last_attempt(receipt)["failure_code"], code)

    def test_oversized_wire_response_is_rejected_before_parsing(self):
        body = b"x" * (fetch.MAX_FETCH_BYTES + 1)
        receipt = self.probe(lambda req: (200, {}, body))
        self.assertEqual(last_attempt(receipt)["failure_code"], "response_too_large")

    def test_raw_stream_without_length_stops_at_first_oversize_byte(self):
        response = Mock()
        response.headers.get_all.return_value = []
        response.getheader.return_value = None
        wire_bytes = 0

        def read(amount):
            nonlocal wire_bytes
            self.assertGreater(amount, 0)
            wire_bytes += amount
            self.assertLessEqual(wire_bytes, fetch.MAX_FETCH_BYTES + 1)
            return b"x" * amount

        response.read1.side_effect = read
        with self.assertRaisesRegex(Invalid, "response_too_large"):
            fetch._read_bounded_response(response, monotonic() + 30)
        self.assertEqual(wire_bytes, fetch.MAX_FETCH_BYTES + 1)

    def test_redirects_report_only_host_relation_and_never_dispatch_again(self):
        for status, location, same in (
            (301, "/recognizable-target?fixture=xyz", True),
            (302, "https://other.example/recognizable-target", False),
        ):
            with self.subTest(status=status):
                send = Mock(return_value=(status, {"Location": location}, b"fixture response text"))
                receipt = self.probe(send)
                attempt = last_attempt(receipt)
                self.assertEqual(attempt["failure_code"], f"http_redirect_{status}")
                relation = r"same[ _-]host" if same else r"(different|cross|other)[ _-]host"
                self.assertRegex(attempt["failure_reason"].lower(), relation)
                for marker in ("other.example", "recognizable-target", "fixture response text"):
                    self.assertNotIn(marker, json.dumps(receipt))
                send.assert_called_once()

    def test_mixed_public_and_private_or_empty_dns_never_opens_a_socket(self):
        def address(ip):
            family = socket.AF_INET6 if ":" in ip else socket.AF_INET
            return family, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", (ip, 443)

        for i, ip in enumerate(("127.0.0.1", "10.2.3.4", "169.254.1.2", "ff02::1", "::ffff:8.8.8.8", None)):
            with (
                self.subTest(ip=ip),
                patch.object(Path, "home", return_value=self.journal.parent / f"dns-{i}"),
                patch.object(fetch.os, "environ", {}),
                patch.object(fetch, "_verify_live_preprobe", return_value=None),
            ):
                self.dns.side_effect = None
                self.dns.return_value = [address("8.8.8.8"), address(ip)] if ip else []
                receipt = fetch.run_live_probe(None, snapshot_id=SNAPSHOT, sources=(FED,),
                                               max_attempts_per_source_this_run=1,
                                               allow_network=True)
                self.assertEqual(last_attempt(receipt)["outcome"], "failed")
                self.assertEqual(last_attempt(receipt)["failure_code"], "private_dns" if ip else "empty_dns")
                self.dns.assert_called_with("www.federalreserve.gov", 443, type=socket.SOCK_STREAM)
                self.sock.assert_not_called()

    def test_five_failures_exhaust_the_circuit_even_after_reload(self):
        blocked = Mock(return_value=(403, {}, b"Fixture denial message"))
        receipt = self.probe(blocked, limit=5)
        row = receipt["sources"][FED]
        self.assertEqual((row["status"], row["attempts_used"]), ("abandoned_after_5_attempts", 5))
        self.assertEqual(blocked.call_count, 5)
        self.assertGreaterEqual(len(row["abandoned_root_cause"]), 24)
        self.assertIn("403", row["abandoned_root_cause"])
        for attempt in row["attempts"]:
            self.assertEqual(attempt["outcome"], "failed")
            self.assertTrue(attempt["failure_code"])
            self.assertTrue(attempt["failure_reason"].strip())
            self.assertIn(attempt["strategy_id"], row["abandoned_root_cause"])
        with self.assertRaisesRegex(Invalid, "^source_attempt_budget_exhausted$"):
            fetch.AttemptJournal(self.journal).reserve(FED, snapshot_id=SNAPSHOT, captured_at=stamp(NOW))
        self.assertEqual(self.probe(blocked), receipt)
        self.assertEqual(blocked.call_count, 5)

    def test_interrupted_reservation_is_on_disk_before_dispatch_and_consumed_on_resume(self):
        def interrupt(request):
            evidence = json.loads(self.journal.read_bytes())
            self.assertEqual(evidence["total_requests_used"], 1)
            self.assertEqual(evidence["sources"][FED]["attempts_used"], 1)
            self.assertEqual(last_attempt(evidence)["outcome"], "interrupted_or_in_progress")
            raise KeyboardInterrupt("simulated stop")

        with self.assertRaises(KeyboardInterrupt):
            self.probe(interrupt)
        self.assertIn("interrupted_or_in_progress", self.journal.read_text(encoding="utf-8"))
        result = self.probe()
        attempts = result["sources"][FED]["attempts"]
        self.assertEqual([a["outcome"] for a in attempts], ["failed", "verified"])
        self.assertIn("interrupt", attempts[0]["failure_code"])
        self.assertEqual(result["total_requests_used"], 2)
        self.assertEqual(attempts[-1]["strategy_id"], "fed_press_all_identity")

    def test_staged_runs_reach_thirty_attempts_once_and_account_for_every_failure(self):
        blocked = Mock(return_value=(503, {}, b""))
        for round_number in range(1, 6):
            result = self.probe(blocked, sources=fetch.SOURCES)
            self.assertEqual(result["total_requests_used"], round_number * 6)
            for source in fetch.SOURCES:
                self.assertEqual(result["sources"][source]["attempts_used"], round_number)
            if round_number < 5:
                self.assertEqual(result["status"], "IN_PROGRESS")
                with self.assertRaises(Invalid):
                    fetch.validate_observation(result, SNAPSHOT, terminal=True, allow_offline_test=True)
        self.assertEqual((result["status"], result["abandoned_count"]), ("COMPLETED", 6))
        with self.assertRaisesRegex(Invalid, "^offline_test_attempt_not_allowed_for_release$"):
            fetch.validate_observation(result, SNAPSHOT, terminal=True)
        self.assertEqual(fetch.validate_observation(result, SNAPSHOT, terminal=True, allow_offline_test=True), result)
        self.assertEqual(self.probe(blocked, sources=fetch.SOURCES), result)
        self.assertEqual(blocked.call_count, 30)

    def test_crash_on_fifth_request_is_abandoned_on_restart_without_extra_dispatch(self):
        self.probe(lambda request: (503, {}, b""), limit=4)
        with self.assertRaises(KeyboardInterrupt):
            self.probe(Mock(side_effect=KeyboardInterrupt()))
        next_send = Mock()
        result = self.probe(next_send)
        next_send.assert_not_called()
        row = result["sources"][FED]
        self.assertEqual((row["status"], row["attempts_used"]), ("abandoned_after_5_attempts", 5))
        self.assertEqual(last_attempt(result)["failure_code"], "interrupted_or_in_progress")
        self.assertIn("http_status_503", row["abandoned_root_cause"])
        self.assertIn("fed_press_bcreg_identity", row["abandoned_root_cause"])

    def test_injected_live_transport_is_rejected_before_opening_a_journal(self):
        gate = Mock(return_value=SNAPSHOT)
        with (
            patch.object(fetch, "AttemptJournal") as journal,
            self.assertRaisesRegex(Invalid, "^live_transport_must_not_be_injected$"),
        ):
            self.probe(fetch._https_transport, authorize=gate)
        journal.assert_not_called()
        gate.assert_not_called()
        self.assertFalse(self.journal.exists())
        self.dns.assert_not_called()
        self.sock.assert_not_called()

    def test_wrapped_live_transport_is_rejected_before_dns_or_socket(self):
        with self.assertRaisesRegex(Invalid, "^direct_live_transport_forbidden$"):
            self.probe(lambda req: fetch._https_transport(req))
        self.dns.assert_not_called()
        self.sock.assert_not_called()
        self.assertFalse(fetch.default_journal_path().exists())

    def test_direct_live_transport_requires_dispatch_token_before_dns_or_socket(self):
        request = fetch._request_for(FED, 1, NOW)
        for kwargs in ({}, {"_token": object()}):
            with self.subTest(kwargs=kwargs), self.assertRaisesRegex(Invalid, "^direct_live_transport_forbidden$"):
                fetch._https_transport(request, **kwargs)
        self.dns.assert_not_called()
        self.sock.assert_not_called()

    def test_live_transport_rejects_custom_journal_before_authorization_or_reservation(self):
        with (
            patch.object(fetch.os, "environ", {}),
            patch.object(fetch, "_verify_live_preprobe") as gate,
            patch.object(fetch, "_https_transport") as send,
        ):
            for path in (self.journal, fetch.default_journal_path()):
                with (
                    self.subTest(path=path),
                    self.assertRaisesRegex(Invalid, "^custom_journal_forbidden_for_live_transport$"),
                ):
                    fetch.run_live_probe(None, snapshot_id=SNAPSHOT, journal_path=path, allow_network=True)
        gate.assert_not_called()
        send.assert_not_called()
        self.assertFalse(self.journal.exists())
        self.assertFalse(fetch.default_journal_path().exists())

    def test_live_entrypoint_rejects_overrides_and_missing_approval_before_journal_or_network(self):
        reviews = fetch.store.CHECKOUT / "docs" / "reviews"
        missing = {reviews / "p4livenews-review.json", reviews / "p4livenews-preprobe-release.json"}
        exists = Path.exists
        git_env = {k: fetch.os.environ[k] for k in ("PATH", "SystemRoot") if k in fetch.os.environ}
        for authorizer, options, error in (
            (lambda: SNAPSHOT, {}, "custom_authorizer_forbidden_for_live_transport"),
            (None, {"clock": lambda: NOW}, "custom_clock_forbidden_for_live_transport"),
            (None, {}, "missing_snapshot_authorization"),
        ):
            with (
                self.subTest(error=error),
                patch.object(fetch.os, "environ", git_env),
                patch.object(Path, "exists", lambda path: path not in missing and exists(path)),
                patch.object(fetch, "_verify_live_preprobe", wraps=fetch._verify_live_preprobe) as verify,
                patch.object(subprocess, "run", wraps=subprocess.run) as git,
                patch.object(fetch.AttemptJournal, "_session") as session,
                patch.object(fetch, "_https_transport") as send,
            ):
                with self.assertRaisesRegex(Invalid, f"^{error}$"):
                    fetch.run_live_probe(authorizer, snapshot_id=SNAPSHOT, allow_network=True, **options)
                if error == "missing_snapshot_authorization":
                    verify.assert_called_once_with(SNAPSHOT)
                    head_check = ["-C", str(fetch.store.CHECKOUT), "rev-parse", "--verify", "HEAD"]
                    self.assertTrue(any(command.args[0][-5:] == head_check for command in git.call_args_list),
                                    "checkout governance must reach the PR #22 HEAD check")
                else:
                    verify.assert_not_called()
                session.assert_not_called()
                send.assert_not_called()
                self.dns.assert_not_called()
                self.sock.assert_not_called()
                self.assertFalse(fetch.default_journal_path().exists())

    def test_stub_transport_cannot_spend_the_operation_journal(self):
        operation_path = fetch.default_journal_path()
        self.assertEqual(operation_path.name, f"{fetch.OPERATION_ID}.journal.json")
        self.assertEqual(operation_path, fetch.AttemptJournal().path)
        with self.assertRaisesRegex(Invalid, "^offline_transport_requires_test_journal$"):
            self.probe(path=operation_path)
        self.assertFalse(operation_path.exists())

    def test_standalone_reserve_refuses_operation_journal_before_locking(self):
        journal = fetch.AttemptJournal()
        with (
            patch.object(fetch, "_journal_lock") as lock,
            self.assertRaisesRegex(Invalid, "^standalone_reserve_forbidden_for_operation_journal$"),
        ):
            journal.reserve(FED, snapshot_id=SNAPSHOT, captured_at=stamp(NOW))
        lock.assert_not_called()
        self.assertFalse(journal.path.exists())
        self.assertFalse(journal.lock_path.exists())

    def test_standalone_reserve_records_only_offline_test_transport(self):
        journal = fetch.AttemptJournal(self.journal)
        reservation = journal.reserve(FED, snapshot_id=SNAPSHOT, captured_at=stamp(NOW))
        self.assertEqual(reservation["transport_mode"], "offline_test")
        receipt = json.loads(self.journal.read_bytes())
        self.assertEqual(last_attempt(receipt), reservation)

        last_attempt(receipt)["transport_mode"] = "official_https"
        prior = json.dumps(receipt).encode()
        self.journal.write_bytes(prior)
        with self.assertRaisesRegex(Invalid, "^journal_transport_mode_mismatch$"):
            journal.reserve(FED, snapshot_id=SNAPSHOT, captured_at=stamp(NOW))
        self.assertEqual(self.journal.read_bytes(), prior)

    def test_live_transport_requires_explicit_network_opt_in_and_non_ci_environment(self):
        for environment, options, error in (
            ({}, {}, "network_opt_in_required"),
            ({}, {"allow_network": False}, "network_opt_in_required"),
            ({"CI": "true"}, {"allow_network": True}, "ci_runtime_forbidden"),
            ({"GITHUB_ACTIONS": ""}, {"allow_network": True}, "ci_runtime_forbidden"),
        ):
            with (
                self.subTest(environment=environment, options=options),
                patch.object(fetch.os, "environ", environment),
                patch.object(fetch, "_verify_live_preprobe") as gate,
                patch.object(fetch, "_https_transport") as send,
                self.assertRaisesRegex(Invalid, f"^{error}$"),
            ):
                fetch.run_live_probe(None, snapshot_id=SNAPSHOT, **options)
            send.assert_not_called()
            gate.assert_not_called()
        self.assertFalse(fetch.default_journal_path().exists())

    def test_default_validation_rejects_offline_provenance_on_each_counted_attempt(self):
        # Exercise the official branch with an isolated home and mocked HTTPS.
        def authorized_success(request, *, _token):
            self.assertIs(_token, fetch._LIVE_DISPATCH_TOKEN)
            return success(request)

        options = dict(snapshot_id=SNAPSHOT, allow_network=True)
        with (
            patch.object(fetch.os, "environ", {}),
            patch.object(fetch, "_verify_live_preprobe", return_value=None) as verify,
            patch.object(fetch, "utc_now", return_value=NOW),
            patch.object(fetch, "_https_transport") as send,
        ):
            send.return_value = (503, {}, b"")
            partial = fetch.run_live_probe(None, sources=(FED,), max_attempts_per_source_this_run=1, **options)
            send.side_effect = authorized_success
            completed = fetch.run_live_probe(None, **options)
        self.assertEqual(verify.call_args_list, [call(SNAPSHOT)] * (2 + completed["total_requests_used"]))
        for receipt, terminal, index, outcome in (
            (partial, False, 0, "failed"), (completed, True, 0, "failed"), (completed, True, 1, "verified"),
        ):
            with self.subTest(terminal=terminal, outcome=outcome):
                self.assertEqual(fetch.validate_observation(receipt, SNAPSHOT, terminal=terminal), receipt)
                edited = deepcopy(receipt)
                attempt = edited["sources"][FED]["attempts"][index]
                self.assertEqual(attempt["outcome"], outcome)
                attempt["transport_mode"] = "offline_test"
                with self.assertRaisesRegex(Invalid, "^offline_test_attempt_not_allowed_for_release$"):
                    fetch.validate_observation(edited, SNAPSHOT, terminal=terminal)

    def test_changed_snapshot_preserves_prior_attempt_and_rechecks_authorization(self):
        self.probe(lambda request: (503, {}, b""))
        new_snapshot = "b" * 64
        send = Mock(side_effect=success)
        options = dict(snapshot_id=new_snapshot, journal_path=self.journal, sources=(FED,),
                       transport=send, clock=lambda: NOW)
        with self.assertRaisesRegex(Invalid, "missing_snapshot_authorization"):
            fetch.run_live_probe(lambda: SNAPSHOT, **options)
        send.assert_not_called()
        result = fetch.run_live_probe(lambda: new_snapshot, **options)
        attempts = result["sources"][FED]["attempts"]
        self.assertEqual([a["snapshot_id"] for a in attempts], [SNAPSHOT, new_snapshot])
        self.assertEqual(result["total_requests_used"], 2)

    def test_snapshot_digest_format_is_strict_at_run_receipt_and_attempt_boundaries(self):
        receipt = self.probe()
        for invalid in ("snapshot-v1", "A" * 64, "g" * 64, "a" * 63, "a" * 128,
                        "a" * 63 + ".", "a" * 63 + "_", "a" * 63 + "-"):
            with self.subTest(snapshot=invalid):
                gate, send = Mock(), Mock()
                with self.assertRaisesRegex(Invalid, "^invalid sha256$"):
                    fetch.run_live_probe(gate, snapshot_id=invalid, transport=send, journal_path=self.journal)
                gate.assert_not_called()
                send.assert_not_called()
                with self.assertRaisesRegex(Invalid, "^invalid sha256$"):
                    fetch.validate_observation(dict(receipt, snapshot_id=invalid), SNAPSHOT, allow_offline_test=True)
                edited = deepcopy(receipt)
                last_attempt(edited)["snapshot_id"] = invalid
                with self.assertRaisesRegex(Invalid, "^invalid sha256$"):
                    fetch.validate_observation(edited, SNAPSHOT, allow_offline_test=True)

    def test_deleted_used_journal_is_refused_before_dispatch(self):
        self.probe()
        # Simulate an operator losing only the test-owned JSON. The durable marker survives.
        self.journal.unlink()
        send = Mock()
        with self.assertRaisesRegex(Invalid, "missing_attempt_journal"):
            self.probe(send)
        send.assert_not_called()

    def test_validator_rejects_sensitive_values_and_missing_abandonment_evidence(self):
        result = self.probe(lambda req: (403, {}, b""), limit=5)
        for forbidden in ("https://fixture", "http://fixture", "C:\\private\\file", "/Users/a", "/home/u",
                          "<html", "<?xml", "Cookie", "Authorization", "api_key", "Bearer x", "\n", "\r", "\0"):
            with self.subTest(forbidden=forbidden):
                edited = deepcopy(result)
                edited["sources"][FED]["attempts"][0]["failure_reason"] += forbidden
                with self.assertRaises(Invalid):
                    fetch.validate_observation(edited, SNAPSHOT, allow_offline_test=True)
        for field, value in (("failure_reason", None), ("failure_reason", ""), ("failure_code", ""),
                             ("abandoned_root_cause", None), ("abandoned_root_cause", "unknown")):
            with self.subTest(field=field, value=value):
                edited = deepcopy(result)
                record = edited["sources"][FED]
                if field != "abandoned_root_cause":
                    record = record["attempts"][0]
                if value is None:
                    del record[field]
                else:
                    record[field] = value
                with self.assertRaises(Invalid):
                    fetch.validate_observation(edited, SNAPSHOT, allow_offline_test=True)

    def test_validator_rejects_forged_counts_outcomes_and_terminal_source_lists(self):
        receipt = self.probe(sources=fetch.SOURCES)
        for field, value in (("total_requests_used", 7), ("live_verified_count", 5),
                             ("live_verified_sources", [FED] * 6), ("abandoned_count", True)):
            with self.subTest(field=field), self.assertRaises(Invalid):
                fetch.validate_observation(dict(receipt, **{field: value}), SNAPSHOT,
                                           terminal=True, allow_offline_test=True)
        for field, value in (("fresh_count", 0), ("outcome", "failed"), ("accepted_items", True)):
            with self.subTest(field=field):
                edited = deepcopy(receipt)
                last_attempt(edited)[field] = value
                with self.assertRaises(Invalid):
                    fetch.validate_observation(edited, SNAPSHOT, terminal=True, allow_offline_test=True)

    def test_terminal_validation_allows_empty_failed_body_and_rejects_empty_verified_body(self):
        self.probe(lambda req: (200, {}, b""))
        receipt = self.probe(sources=fetch.SOURCES)
        failed, verified = receipt["sources"][FED]["attempts"]
        self.assertEqual((failed["outcome"], failed["failure_code"], failed["body_bytes"]),
                         ("failed", "invalid_body", 0))
        self.assertEqual(verified["outcome"], "verified")
        self.assertEqual(fetch.validate_observation(receipt, SNAPSHOT, terminal=True, allow_offline_test=True), receipt)
        verified["body_bytes"] = 0
        with self.assertRaises(Invalid):
            fetch.validate_observation(receipt, SNAPSHOT, terminal=True, allow_offline_test=True)

    def test_terminal_validation_checks_root_tag_on_verified_rss_attempt(self):
        receipt = self.probe(sources=fetch.SOURCES)
        attempt = last_attempt(receipt, FED)
        self.assertEqual((attempt["parse_status"], attempt["outcome"]), ("parsed", "verified"))
        for root_tag in ("rss", None):
            with self.subTest(root_tag=root_tag):
                attempt["xml_root_tag"] = root_tag
                self.assertEqual(fetch.validate_observation(receipt, SNAPSHOT, terminal=True,
                                                            allow_offline_test=True), receipt)
        for root_tag in ("html", "feed", "other"):
            with self.subTest(root_tag=root_tag):
                attempt["xml_root_tag"] = root_tag
                with self.assertRaises(Invalid):
                    fetch.validate_observation(receipt, SNAPSHOT, terminal=True, allow_offline_test=True)

    def test_terminal_validation_rejects_impossible_verified_source_counts(self):
        receipt = self.probe(sources=fetch.SOURCES)
        for source, counts in (
            (SEC, dict(total_items=201, accepted_items=201, fresh_count=201)),
            (CNINFO, dict(total_items=2, out_of_scope_items=1)),
        ):
            with self.subTest(source=source):
                edited = deepcopy(receipt)
                last_attempt(edited, source).update(counts)
                with self.assertRaises(Invalid):
                    fetch.validate_observation(edited, SNAPSHOT, terminal=True, allow_offline_test=True)

    def test_terminal_validation_applies_parser_body_limit_only_to_unprojected_sources(self):
        receipt = self.probe(sources=fetch.SOURCES)
        for source in (FED, CNINFO):
            last_attempt(receipt, source)["body_bytes"] = news.MAX_BODY_BYTES
        last_attempt(receipt, SEC)["body_bytes"] = news.MAX_BODY_BYTES + 1
        self.assertEqual(fetch.validate_observation(receipt, SNAPSHOT, terminal=True, allow_offline_test=True), receipt)
        for source in (FED, CNINFO):
            with self.subTest(source=source):
                edited = deepcopy(receipt)
                last_attempt(edited, source)["body_bytes"] += 1
                with self.assertRaises(Invalid):
                    fetch.validate_observation(edited, SNAPSHOT, terminal=True, allow_offline_test=True)

    def test_terminal_validation_rejects_item_counts_on_early_format_failures(self):
        bodies = {FED: b"<rss>", CNINFO: b"{}"}
        self.probe(lambda req: (200, {}, bodies[req["source_id"]]), sources=(FED, CNINFO))
        receipt = self.probe(sources=fetch.SOURCES)
        self.assertEqual(fetch.validate_observation(receipt, SNAPSHOT, terminal=True, allow_offline_test=True), receipt)
        for source, status in ((FED, "invalid_xml"), (CNINFO, "invalid_feed")):
            with self.subTest(status=status):
                edited = deepcopy(receipt)
                failed = edited["sources"][source]["attempts"][0]
                self.assertEqual(failed["parse_status"], status)
                failed.update(total_items=1, duplicate_items=1)
                with self.assertRaises(Invalid):
                    fetch.validate_observation(edited, SNAPSHOT, terminal=True, allow_offline_test=True)

    def test_validator_checks_body_bytes_for_each_failure_stage(self):
        empty_rss = b'<rss version="2.0"><channel><title>Test feed</title></channel></rss>'
        for status, body, parse, forged_bytes in (
            (200, empty_rss, "empty_feed", news.MAX_BODY_BYTES + 1),
            (200, b"", "invalid_body", 100),
            (503, b"unavailable", None, 1),
        ):
            with self.subTest(parse=parse):
                receipt = self.probe(lambda req: (status, {}, body))
                attempt = last_attempt(receipt)
                self.assertEqual(attempt["parse_status"], parse)
                self.assertEqual(fetch.validate_observation(receipt, SNAPSHOT, allow_offline_test=True), receipt)
                attempt["body_bytes"] = forged_bytes
                attempt["failure_reason"] = fetch._failure_reason(attempt["failure_code"], attempt)
                with self.assertRaises(Invalid):
                    fetch.validate_observation(receipt, SNAPSHOT, allow_offline_test=True)

    def test_validator_rejects_parse_errors_from_the_wrong_source_format(self):
        receipt = self.probe(lambda req: (200, {}, b"?"), sources=(FED, CNINFO))
        for source, actual, forged in (
            (FED, "invalid_xml", "invalid_json"),
            (CNINFO, "invalid_json", "invalid_xml"),
            (CNINFO, "invalid_json", "unsafe_xml"),
        ):
            with self.subTest(source=source, forged=forged):
                edited = deepcopy(receipt)
                attempt = last_attempt(edited, source)
                self.assertEqual(attempt["parse_status"], actual)
                attempt.update(parse_status=forged, failure_code=forged)
                attempt["failure_reason"] = fetch._failure_reason(forged, attempt)
                with self.assertRaises(Invalid):
                    fetch.validate_observation(edited, SNAPSHOT, allow_offline_test=True)

    def test_terminal_validation_checks_empty_rejected_and_conflicting_feeds(self):
        announcement = json.loads(success({"source_id": CNINFO})[2])["announcements"][0]
        conflicts = [announcement, dict(announcement, announcementTitle="Different fixture headline")]
        for rows in ([], [{}], conflicts):
            body = json.dumps({"announcements": rows}).encode()
            self.probe(lambda req: (200, {}, body), sources=(CNINFO,))
        receipt = self.probe(sources=fetch.SOURCES)
        self.assertEqual(fetch.validate_observation(receipt, SNAPSHOT, terminal=True, allow_offline_test=True), receipt)
        for index, status, changes in (
            (0, "empty_feed", {"total_items": 1}),
            (0, "empty_feed", {"source_status": "degraded", "news_status": "BLOCK"}),
            (1, "rejected_feed", {"total_items": 2, "rejected_items": 1}),
            (1, "rejected_feed", {"total_items": 2, "duplicate_items": 1}),
            (1, "rejected_feed", {"source_status": "PASS", "news_status": "PASS"}),
            (1, "rejected_feed", {"total_items": 2, "conflicting_items": 1}),
            (2, "conflicting_feed", {"conflicting_items": 0}),
            (2, "conflicting_feed", {"news_status": "PASS"}),
            (2, "conflicting_feed", {"source_status": "degraded"}),
        ):
            with self.subTest(status=status, changes=changes):
                edited = deepcopy(receipt)
                failed = edited["sources"][CNINFO]["attempts"][index]
                self.assertEqual(failed["parse_status"], status)
                failed.update(changes)
                with self.assertRaises(Invalid):
                    fetch.validate_observation(edited, SNAPSHOT, terminal=True, allow_offline_test=True)

    def test_verified_sec_feed_accounts_for_every_row_and_accepted_item(self):
        accession = "0001045810-26-000001"
        recent = {
            "accessionNumber": [accession, accession, "0001045810-26-000002", "invalid", "0001045810-26-000003"],
            "form": ["8-K", "8-K", "8-K", "8-K", "4"],
            "acceptanceDateTime": [stamp(NOW), stamp(NOW), stamp(NOW - timedelta(days=40)), stamp(NOW), stamp(NOW)],
            "primaryDocument": ["fixture.htm"] * 5,
        }
        body = json.dumps({"cik": "0001045810", "name": "Fixture Company", "filings": {"recent": recent}}).encode()
        receipt = self.probe(lambda req: (200, {}, body), sources=(SEC,))
        attempt = last_attempt(receipt, SEC)
        expected = dict(outcome="verified", total_items=5, accepted_items=2, duplicate_items=1,
                        conflicting_items=0, rejected_items=1, out_of_scope_items=1, fresh_count=1, stale_count=1)
        self.assertEqual({key: attempt[key] for key in expected}, expected)
        self.assertEqual(fetch.validate_observation(receipt, SNAPSHOT, allow_offline_test=True), receipt)
        for changes in (
            {"http_status": 201}, {"parse_status": "empty_feed"}, {"news_status": "BLOCK"},
            {"source_status": "degraded"}, {"conflicting_items": 1, "total_items": 6},
            {"fresh_count": 0, "stale_count": 2}, {"stale_count": 0}, {"stale_count": -1},
            {"fresh_count": 2}, {"accepted_items": 0}, {"total_items": 1}, {"total_items": 6},
        ):
            with self.subTest(changes=changes), self.assertRaises(Invalid):
                edited = deepcopy(receipt)
                last_attempt(edited, SEC).update(changes)
                fetch.validate_observation(edited, SNAPSHOT, allow_offline_test=True)

    def test_journal_inside_checkout_is_refused(self):
        send = Mock()
        inside_checkout = Path(__file__).resolve().parent / "invalid-probe-journal.json"
        with self.assertRaises(Invalid):
            self.probe(send, path=inside_checkout)
        send.assert_not_called()
        self.assertFalse(inside_checkout.exists())

    def test_denied_authorization_spends_zero_and_is_rechecked_before_every_request(self):
        blocked = Mock(side_effect=Invalid("gate closed"))
        send = Mock(return_value=(503, {}, b""))
        with self.assertRaisesRegex(Invalid, "gate closed"):
            self.probe(send, authorize=blocked)
        send.assert_not_called()
        gate = Mock(side_effect=[SNAPSHOT, None])
        with self.assertRaisesRegex(Invalid, "^missing_snapshot_authorization$"):
            self.probe(send, limit=5, authorize=gate)
        send.assert_called_once()
        self.assertEqual(send.call_args.args[0]["strategy_id"], "fed_press_all_gzip")
        resumed = self.probe()
        self.assertEqual(resumed["total_requests_used"], 2)
        self.assertEqual(last_attempt(resumed)["strategy_id"], "fed_press_all_identity")

    def test_missing_or_mismatched_snapshot_authorization_spends_zero_attempts(self):
        send = Mock()
        for answer in (None, True, False, "", "b" * 64):
            with self.subTest(answer=answer), self.assertRaisesRegex(Invalid, "^missing_snapshot_authorization$"):
                self.probe(send, authorize=Mock(return_value=answer))
            self.assertFalse(self.journal.exists())
        send.assert_not_called()

    def test_invalid_run_arguments_are_refused_before_dispatch(self):
        send = Mock()
        for limit, sources in ((0, (FED,)), (6, (FED,)), (True, (FED,)), (1, ("unknown",))):
            with self.subTest(limit=limit, sources=sources), self.assertRaises(Invalid):
                self.probe(send, limit=limit, sources=sources)
        send.assert_not_called()

    def test_stale_only_feed_exposes_accepted_and_stale_counts(self):
        body = rss(published=NOW - timedelta(seconds=fetch.FRESHNESS_SECONDS + 1))
        receipt = self.probe(lambda req: (200, {}, body))
        attempt = last_attempt(receipt)
        self.assertEqual(attempt["failure_code"], "stale_items_only")
        self.assertEqual((attempt["accepted_items"], attempt["stale_count"], attempt["fresh_count"]), (1, 1, 0))
        self.assertEqual(receipt["live_verified_count"], 0)
        attempt["body_bytes"] = 0
        attempt["failure_reason"] = attempt["failure_reason"].replace(f"body_bytes={len(body)}", "body_bytes=0")
        with self.assertRaises(Invalid):
            fetch.validate_observation(receipt, SNAPSHOT, allow_offline_test=True)
        boundary = rss(published=NOW - timedelta(seconds=fetch.FRESHNESS_SECONDS))
        self.assertEqual(last_attempt(self.probe(lambda req: (200, {}, boundary)))["outcome"], "verified")

    def test_stale_feed_with_a_rejected_item_preserves_the_assessment(self):
        stale = rss(published=NOW - timedelta(seconds=fetch.FRESHNESS_SECONDS + 1))
        body = stale.replace(b"</channel>", b"<item/></channel>")
        receipt = self.probe(lambda req: (200, {}, body))
        attempt = last_attempt(receipt)
        expected = dict(outcome="failed", failure_code="stale_items_only", parse_status="parsed",
                        news_status="BLOCK", source_status="degraded", total_items=2,
                        accepted_items=1, rejected_items=1, stale_count=1, fresh_count=0)
        self.assertEqual({key: attempt[key] for key in expected}, expected)
        self.assertEqual(fetch.validate_observation(receipt, SNAPSHOT, allow_offline_test=True), receipt)
        for changes in ({"news_status": "PASS", "source_status": "PASS"}, {"failure_code": "assessment_failed"}):
            with self.subTest(changes=changes):
                edited = deepcopy(receipt)
                failed = last_attempt(edited)
                failed.update(changes)
                failed["failure_reason"] = fetch._failure_reason(failed["failure_code"], failed)
                with self.assertRaises(Invalid):
                    fetch.validate_observation(edited, SNAPSHOT, allow_offline_test=True)

    def test_null_cninfo_announcements_report_a_distinct_reason(self):
        receipt = self.probe(lambda req: (200, {}, b'{"announcements":null}'), sources=(CNINFO,))
        self.assertEqual(last_attempt(receipt, CNINFO)["failure_code"], "cninfo_null_announcements")

    def test_oversized_cninfo_null_announcements_produce_invalid_body(self):
        body = b'{"announcements":null}'.ljust(news.MAX_BODY_BYTES + 1)
        receipt = self.probe(lambda req: (200, {}, body), sources=(CNINFO,))
        attempt = last_attempt(receipt, CNINFO)
        self.assertEqual(attempt["parse_status"], "invalid_body")
        self.assertEqual(attempt["failure_code"], "invalid_body")
        self.assertEqual(fetch.validate_observation(receipt, SNAPSHOT, allow_offline_test=True), receipt)

    def test_parser_failure_discloses_only_structural_hints(self):
        body = b'<html><title>Fixture private payload</title></html>'
        attempt = last_attempt(self.probe(lambda req: (200, {}, body)))
        self.assertEqual(attempt["failure_code"], "invalid_feed")
        reason = attempt["failure_reason"]
        for key in ("parse_status", "body_bytes", "xml_root_tag", "accepted_items",
                    "rejected_items", "out_of_scope_items"):
            self.assertIn(key, reason)
        self.assertNotIn("Fixture private payload", json.dumps(attempt))
        self.assertNotIn("<html", json.dumps(attempt))
        self.assertEqual(attempt["body_bytes"], len(body))
        self.assertEqual(attempt["xml_root_tag"], "html")

    def test_network_exception_details_do_not_escape_into_evidence(self):
        send = Mock(side_effect=TimeoutError("Cookie test; https://fixture.example/path"))
        receipt = self.probe(send)
        self.assertIn("timeout", last_attempt(receipt)["failure_code"])
        self.assertTrue(last_attempt(receipt)["failure_reason"])
        self.assertNotIn("fixture.example", self.journal.read_text(encoding="utf-8"))

    def test_unreadable_existing_journal_fails_closed_without_dispatch_or_overwrite(self):
        original = b'{"schema_version":1,"sources":'
        self.journal.write_bytes(original)
        send = Mock()
        with self.assertRaises(Invalid):
            self.probe(send)
        self.assertEqual(self.journal.read_bytes(), original)
        send.assert_not_called()

    def test_overlapping_runs_cannot_recover_an_active_request_or_spend_twice(self):
        entered, release = Event(), Event()

        def pause(request):
            entered.set()
            self.assertTrue(release.wait(10))
            return success(request)

        competing_send = Mock()
        with ThreadPoolExecutor(max_workers=1) as executor:
            first = executor.submit(self.probe, pause)
            try:
                self.assertTrue(entered.wait(10))
                with self.assertRaisesRegex(Invalid, "^journal_busy$"):
                    self.probe(competing_send)
                competing_send.assert_not_called()
            finally:
                release.set()
            result = first.result(timeout=10)
        self.assertEqual(result["total_requests_used"], 1)
        self.assertEqual(last_attempt(result)["outcome"], "verified")

    def test_cninfo_request_plans_use_ordered_form_fields_and_clock_dates(self):
        send = Mock(return_value=(403, {}, b""))
        shanghai_midnight = NOW.replace(hour=16)
        self.probe(send, sources=(CNINFO,), limit=5, now=shanghai_midnight)
        plans = (("szse", "sz", "30", 7), ("sse", "sh", "30", 7), ("szse", "sz", "20", 14),
                 ("szse", "sz", "20", 0), ("sse", "sh", "20", 0))
        self.assertEqual(send.call_count, len(plans))
        for call, (column, plate, size, days) in zip(send.call_args_list, plans):
            req = call.args[0]
            self.assertEqual((req["method"], req["host"], req["port"], req["path"], req["redirect"]),
                             ("POST", "www.cninfo.com.cn", 443, "/new/hisAnnouncement/query", False))
            self.assertEqual(req["headers"]["Content-Type"], "application/x-www-form-urlencoded; charset=UTF-8")
            self.assertEqual(req["headers"]["Origin"], "https://www.cninfo.com.cn")
            self.assertEqual(req["headers"]["X-Requested-With"], "XMLHttpRequest")
            form = parse_qs(req["body"].decode(), keep_blank_values=True, strict_parsing=True)
            for key, value in (("column", column), ("plate", plate), ("pageSize", size),
                               ("tabName", "fulltext"), ("pageNum", "1"), ("isHLtitle", "false")):
                self.assertEqual(form[key], [value])
            if days:
                start, end = map(date.fromisoformat, form["seDate"][0].split("~"))
                self.assertEqual(end, date(2026, 12, 4))
                self.assertEqual((end - start).days, days - 1)
            else:
                self.assertEqual(form["seDate"], [""])


if __name__ == "__main__":
    unittest.main()
