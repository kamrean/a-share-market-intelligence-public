"""Offline tests for V3 shared GET/POST transport, retries, CI fail-closed, and 2026-2027 calendar."""

from __future__ import annotations

from datetime import datetime, timezone
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from market_intelligence.models import Invalid
from market_intelligence.v3_calendar import (
    ADJUSTED_WORKDAY_WEEKENDS,
    STATUTORY_WEEKDAY_HOLIDAYS,
    build_builtin_v3_calendar,
    export_v3_calendar_json,
    holiday_name,
    load_v3_calendar,
    next_trading_day,
    prev_trading_day,
    session_close_utc,
    session_open_utc,
    trading_days_window_ending,
)
from market_intelligence.v3_transport import (
    FORBIDDEN_V3_HOSTS,
    assert_non_ci_network_allowed,
    dispatch_v3_request,
    external_v3_dir,
    fetch_with_retry,
    guard_secret_reflection,
    normalize_utc_key,
    resolve_v3_env_secrets,
    sanitize_utf8_text,
    v3_https_transport,
)


class V3TransportAndCalendarTests(unittest.TestCase):
    def test_utc_normalization_fixed_width_ordering(self):
        a = normalize_utc_key("2026-12-18T16:00:00+08:00")
        b = normalize_utc_key("2026-12-18T08:00:00.5Z")
        c = normalize_utc_key("2026-12-18T08:00:01Z")
        self.assertEqual(a, "2026-12-18T08:00:00.000000Z")
        self.assertEqual(b, "2026-12-18T08:00:00.500000Z")
        self.assertLess(a, b)
        self.assertLess(b, c)
        self.assertEqual(len(a), 27)

    def test_transport_forbids_sec_and_pdf_and_live_in_ci(self):
        for bad_host in sorted(FORBIDDEN_V3_HOSTS):
            req = {
                "host": bad_host,
                "method": "GET",
                "port": 443,
                "redirect": False,
                "path": "/test",
            }
            with self.subTest(host=bad_host), self.assertRaises(Invalid):
                dispatch_v3_request(req, transport=lambda r: (200, {}, b"{}"))

        # Live transport injection forbidden
        valid_req = {
            "host": "api.tushare.pro",
            "method": "POST",
            "port": 443,
            "redirect": False,
            "path": "/",
            "body": b"{}",
        }
        with self.assertRaisesRegex(Invalid, "live_transport_must_not_be_injected"):
            dispatch_v3_request(valid_req, transport=v3_https_transport)

        # Direct call without token forbidden
        with self.assertRaisesRegex(Invalid, "direct_live_transport_forbidden"):
            v3_https_transport(valid_req)

        # Network dispatch requires allow_network=True AND fails closed under CI env vars
        with self.assertRaisesRegex(Invalid, "network_opt_in_required"):
            dispatch_v3_request(valid_req, allow_network=False)

        with patch.dict(os.environ, {"CI": "true"}, clear=False):
            with self.assertRaises(Invalid):
                assert_non_ci_network_allowed()

    def test_post_and_get_header_isolation_and_secret_reflection(self):
        captured: list[dict] = []

        def mock_tr(req):
            captured.append(req)
            return 200, {"Content-Encoding": "identity"}, b'{"ok":true}'

        req = {
            "host": "www.cninfo.com.cn",
            "method": "POST",
            "port": 443,
            "redirect": False,
            "path": "/new/hisAnnouncement/query",
            "body": b"column=szse",
            "headers": {"X-API-Key": "leak_me", "Authorization": "Bearer leak_me"},
        }
        body = dispatch_v3_request(req, transport=mock_tr, secret_values=("my_secret_369",))
        self.assertEqual(body, b'{"ok":true}')
        # Stripped x-api-key & authorization on non-369 host
        self.assertNotIn("X-API-Key", captured[0]["headers"])
        self.assertNotIn("Authorization", captured[0]["headers"])

        # Secret reflection raises
        with self.assertRaisesRegex(Invalid, "secret_reflected"):
            dispatch_v3_request(
                req,
                transport=lambda r: (200, {}, b"echo my_secret_369"),
                secret_values=("my_secret_369",),
            )

    def test_fetch_with_retry_exponential_backoff(self):
        attempts = 0
        sleeps: list[float] = []

        def flaky(req):
            nonlocal attempts
            attempts += 1
            if attempts < 3:
                raise Invalid("collect_connection_error")
            return 200, {}, b'{"ok":1}'

        req = {
            "host": "www.szse.cn",
            "method": "GET",
            "port": 443,
            "redirect": False,
            "path": "/api/report/ShowReport/data",
        }
        body, used = fetch_with_retry(
            req,
            transport=flaky,
            max_attempts=3,
            base_delay_seconds=0.5,
            sleep_fn=sleeps.append,
        )
        self.assertEqual(body, b'{"ok":1}')
        self.assertEqual(used, 3)
        self.assertEqual(sleeps, [0.5, 1.0])

    def test_external_dir_blocks_repo_and_v1_v2_overlap(self):
        repo_path = Path(__file__).resolve().parents[2]
        with self.assertRaises(Invalid):
            external_v3_dir(repo_path / "tmp_v3")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "v2_like"
            root.mkdir()
            (root / "v2_market.sqlite3").write_bytes(b"placeholder")
            with self.assertRaisesRegex(Invalid, "must_not_overlap"):
                external_v3_dir(root)

    def test_resolve_env_secrets_space_named_deepseek_key(self):
        clean_env = {"deepseek api key": "  sk-test-space-123  "}
        with patch.dict(os.environ, clean_env, clear=True):
            with patch("market_intelligence.v3_transport._read_windows_user_env", return_value=None):
                res = resolve_v3_env_secrets(require_deepseek=True)
        self.assertEqual(res["DEEPSEEK_API_KEY"], "sk-test-space-123")

    def test_v3_calendar_covers_2026_2027_and_statutory_holidays(self):
        cal = build_builtin_v3_calendar()
        self.assertTrue(cal.covers_range("2026-01-01", "2027-12-31"))
        self.assertTrue(cal.is_trading_day("2026-12-18"))
        for hol in STATUTORY_WEEKDAY_HOLIDAYS:
            self.assertFalse(cal.is_trading_day(hol), hol)
            self.assertIsNotNone(holiday_name(hol))
        for wk in ADJUSTED_WORKDAY_WEEKENDS:
            self.assertFalse(cal.is_trading_day(wk), wk)
            self.assertIn("休市", holiday_name(wk) or "")

        self.assertEqual(prev_trading_day(cal, "2026-02-24"), "2026-02-13")
        self.assertEqual(next_trading_day(cal, "2026-09-30"), "2026-10-08")
        self.assertEqual(prev_trading_day(cal, "2027-02-15"), "2027-02-04")
        win = trading_days_window_ending(cal, "2026-12-18", 3)
        self.assertEqual(win, ("2026-12-16", "2026-12-17", "2026-12-18"))

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "cal.json"
            export_v3_calendar_json(p, calendar=cal)
            loaded = load_v3_calendar(p)
            self.assertEqual(loaded.trading_days, cal.trading_days)

    def test_adversarial_unicode_secret_pdf_dns_retry_and_naive_datetime(self):
        # P0-01: Unicode-escaped secret in JSON or malformed text must be caught
        secret = "tok_secret_xyz"
        escaped = "".join(f"\\u{ord(ch):04x}" for ch in secret)
        req = {
            "host": "api.tushare.pro",
            "method": "POST",
            "port": 443,
            "redirect": False,
            "path": "/",
            "body": b"{}",
        }
        with self.assertRaisesRegex(Invalid, "secret_reflected"):
            dispatch_v3_request(
                req,
                transport=lambda r: (200, {}, f'{{"msg":"{escaped}"}}'.encode("utf-8")),
                secret_values=(secret,),
            )
        with self.assertRaisesRegex(Invalid, "secret_reflected"):
            guard_secret_reflection({"nested": f"prefix_{escaped}_suffix"}, (secret,))

        # P0-09: Block .PDF paths (uppercase & percent-encoded), application/pdf header, and %PDF- body
        for bad_path in ("/finalpage/a.PDF", "/finalpage/a.%70df", "/finalpage/doc.pdf?x=1"):
            bad_req = {
                "host": "www.cninfo.com.cn",
                "method": "GET",
                "port": 443,
                "redirect": False,
                "path": bad_path,
            }
            with self.subTest(path=bad_path), self.assertRaisesRegex(Invalid, "pdf_fetch_permanently_forbidden"):
                dispatch_v3_request(bad_req, transport=lambda r: (200, {}, b"{}"))

        ok_cninfo = {
            "host": "www.cninfo.com.cn",
            "method": "GET",
            "port": 443,
            "redirect": False,
            "path": "/new/disclosure/detail",
        }
        with self.assertRaisesRegex(Invalid, "pdf_response_forbidden"):
            dispatch_v3_request(ok_cninfo, transport=lambda r: (200, {"Content-Type": "application/pdf"}, b"{}"))
        with self.assertRaisesRegex(Invalid, "pdf_body_forbidden"):
            dispatch_v3_request(ok_cninfo, transport=lambda r: (200, {}, b"%PDF-1.7\n..."))

        # P1-08: DNS & dns_timeout trigger exponential retry
        dns_attempts = 0
        dns_sleeps: list[float] = []

        def flaky_dns(r):
            nonlocal dns_attempts
            dns_attempts += 1
            if dns_attempts == 1:
                raise Invalid("dns_timeout")
            if dns_attempts == 2:
                raise Invalid("collect_dns_error")
            return 200, {}, b'{"ok":true}'

        body, att = fetch_with_retry(ok_cninfo, transport=flaky_dns, max_attempts=3, base_delay_seconds=0.25, sleep_fn=dns_sleeps.append)
        self.assertEqual(body, b'{"ok":true}')
        self.assertEqual(att, 3)
        self.assertEqual(dns_sleeps, [0.25, 0.5])

        # P2-01 & P1-07: Reject naive datetime & verify session_open_utc / session_close_utc
        with self.assertRaisesRegex(Invalid, "aware_timestamp_required"):
            normalize_utc_key(datetime(2026, 12, 18, 8, 0, 0))
        self.assertEqual(session_open_utc("2026-12-18"), "2026-12-18T01:30:00.000000Z")
        self.assertEqual(session_close_utc("2026-12-18"), "2026-12-18T07:00:00.000000Z")

    def test_round2_transport_and_calendar_hardening(self):
        # P1-01: Double/triple-encoded %252Epdf path, multi-header PDF Content-Type, BOM-prefixed %PDF- body rejected
        for enc_path in ("/doc/a%252Epdf", "/doc/a%25252Epdf"):
            req = {"host": "www.cninfo.com.cn", "method": "GET", "port": 443, "redirect": False, "path": enc_path}
            with self.assertRaisesRegex(Invalid, "pdf_fetch_permanently_forbidden"):
                dispatch_v3_request(req, transport=lambda r: (200, {}, b"{}"))

        ok_req = {"host": "www.cninfo.com.cn", "method": "GET", "port": 443, "redirect": False, "path": "/new/disclosure/detail"}
        with self.assertRaisesRegex(Invalid, "pdf_body_forbidden"):
            dispatch_v3_request(ok_req, transport=lambda r: (200, {}, b"\xef\xbb\xbf%PDF-1.7\n..."))

        # P1-04: Lone UTF-16 surrogates cleanly replaced without UnicodeEncodeError
        dirty = "行情摘要\ud800补充"
        cleaned = sanitize_utf8_text(dirty)
        self.assertEqual(cleaned.encode("utf-8").decode("utf-8"), cleaned)
        self.assertNotIn("\ud800", cleaned)

        # P2-01: load_v3_calendar rejects weekend, statutory holiday, or <400 trading days
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "bad_cal.json"
            cal = build_builtin_v3_calendar()
            all_days = sorted(cal.trading_days)
            p.write_text(
                '{"start_date": "2026-01-01", "end_date": "2027-12-31", "trading_days": ["2026-01-10", '
                + ", ".join(f'"{d}"' for d in all_days)
                + "]}",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(Invalid, "calendar_contains_weekend"):
                load_v3_calendar(p)
            hol = sorted(STATUTORY_WEEKDAY_HOLIDAYS)[0]
            p.write_text(
                '{"start_date": "2026-01-01", "end_date": "2027-12-31", "trading_days": ["'
                + hol
                + '", '
                + ", ".join(f'"{d}"' for d in all_days)
                + "]}",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(Invalid, "calendar_contains_statutory_holiday"):
                load_v3_calendar(p)
            p.write_text(
                '{"start_date": "2026-01-01", "end_date": "2027-12-31", "trading_days": ["2026-01-05"]}',
                encoding="utf-8",
            )
            with self.assertRaisesRegex(Invalid, "calendar_insufficient_trading_days_2026_2027"):
                load_v3_calendar(p)

    def test_round3_transport_and_calendar_hardening(self):
        # P0-01: NFKC fullwidth secret reflection rejected in both headers and body
        req = {"host": "www.cninfo.com.cn", "method": "GET", "port": 443, "redirect": False, "path": "/new/disclosure/detail"}
        fullwidth_secret = "\uff53\uff4b\uff0d\uff53\uff45\uff43\uff52\uff45\uff54\uff11\uff12\uff13\uff14\uff15\uff16\uff17\uff18"
        with self.assertRaisesRegex(Invalid, "secret_reflected"):
            dispatch_v3_request(
                req,
                transport=lambda r: (200, {}, fullwidth_secret.encode("utf-8")),
                secret_values=("sk-secret12345678",),
            )

        # P1-01: Matrix parameter .pdf;jsessionid=test, 4x percent-encoding, and whitespace+BOM+%PDF- body rejected
        for bad_path in ("/doc/report.pdf;jsessionid=test", "/doc/report%2525252Epdf"):
            pdf_req = {"host": "www.cninfo.com.cn", "method": "GET", "port": 443, "redirect": False, "path": bad_path}
            with self.assertRaisesRegex(Invalid, "pdf_fetch_permanently_forbidden"):
                dispatch_v3_request(pdf_req, transport=lambda r: (200, {}, b"{}"))

        with self.assertRaisesRegex(Invalid, "pdf_body_forbidden"):
            dispatch_v3_request(req, transport=lambda r: (200, {}, b"  \t\r\n\xef\xbb\xbf %PDF-1.7\n"))

        # P2-01->P1: Single missing statutory weekday trading day (still >400 days) must be rejected
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "gap_cal.json"
            cal = build_builtin_v3_calendar()
            without_one = [d for d in sorted(cal.trading_days) if d != "2026-12-21"]
            self.assertGreater(len(without_one), 450)
            p.write_text(
                '{"start_date": "2026-01-01", "end_date": "2027-12-31", "trading_days": ['
                + ", ".join(f'"{d}"' for d in without_one)
                + "]}",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(Invalid, "calendar_missing_trading_days:2026-12-21"):
                load_v3_calendar(p)

    def test_round4_transport_secret_and_pdf_defenses(self):
        # P0-01: Outgoing generic request headers/bodies carrying simulated secrets blocked BEFORE transport
        secret = "tok_secret_xyz"
        calls = 0

        def counting_tr(req):
            nonlocal calls
            calls += 1
            return 200, {}, b"{}"

        bad_hdr_req = {
            "host": "www.cninfo.com.cn",
            "method": "GET",
            "port": 443,
            "redirect": False,
            "path": "/new/disclosure/detail",
            "headers": {"X-Debug": secret},
        }
        with self.assertRaisesRegex(Invalid, "secret_reflected"):
            dispatch_v3_request(bad_hdr_req, transport=counting_tr, secret_values=(secret,))
        bad_auth_req = {
            "host": "api.369.top",
            "method": "GET",
            "port": 443,
            "redirect": False,
            "path": "/test",
            "headers": {"X-API-Key": secret, "X-Extra": secret},
        }
        with self.assertRaisesRegex(Invalid, "secret_reflected"):
            dispatch_v3_request(
                bad_auth_req,
                transport=counting_tr,
                secret_values=(secret,),
                authorized_auth_secret=secret,
            )
        bad_body_req = {
            "host": "www.cninfo.com.cn",
            "method": "POST",
            "port": 443,
            "redirect": False,
            "path": "/new/hisAnnouncement/query",
            "body": f"secret={secret}".encode("utf-8"),
        }
        with self.assertRaisesRegex(Invalid, "secret_reflected"):
            dispatch_v3_request(bad_body_req, transport=counting_tr, secret_values=(secret,))
        self.assertEqual(calls, 0)

        # P0-01: Mixed fullwidth backslash \uff3c + u0074 + remainder detected after iterative NFKC->unescape
        mixed_payload = {"msg": "\uff3cu0074" + secret[1:]}
        with self.assertRaisesRegex(Invalid, "secret_reflected"):
            guard_secret_reflection(mixed_payload, (secret,))

        # P1-01: >256 bytes leading whitespace + BOM before %PDF- still rejected
        ok_req = {"host": "www.cninfo.com.cn", "method": "GET", "port": 443, "redirect": False, "path": "/new/disclosure/detail"}
        with self.assertRaisesRegex(Invalid, "pdf_body_forbidden"):
            dispatch_v3_request(
                ok_req,
                transport=lambda r: (200, {}, b" " * 300 + b"\xef\xbb\xbf%PDF-1.7\n..."),
            )

        # R3-P1-13: String "false" for allow_network strictly rejected
        with self.assertRaisesRegex(Invalid, "allow_network_must_be_bool"):
            dispatch_v3_request(ok_req, allow_network="false")  # type: ignore[arg-type]

    def test_round5_tushare_duplicate_json_key_credential_rejected(self):
        from market_intelligence import v3_transport

        tok = "tushare_live_auth_tok_abc"
        sneaky_secret = "hidden_dup_secret_xyz"
        dup_body = (
            f'{{"api_name":"index_daily","token":"{tok}",'
            f'"params":{{"k":"{sneaky_secret}"}},"params":{{"ts_code":"000001.SH"}}}}'
        ).encode("utf-8")
        req = {
            "host": "api.tushare.pro",
            "method": "POST",
            "port": 443,
            "redirect": False,
            "path": "/",
            "headers": {"Content-Type": "application/json"},
            "body": dup_body,
        }
        calls = 0

        def counting_tr(_req):
            nonlocal calls
            calls += 1
            return 200, {}, b'{"code":0,"data":{"fields":["ts_code"],"items":[["000001.SH"]]}}'

        with self.assertRaisesRegex(Invalid, "duplicate_json_key:params"):
            dispatch_v3_request(
                req,
                transport=counting_tr,
                secret_values=(tok, sneaky_secret),
                authorized_auth_secret=tok,
            )
        self.assertEqual(calls, 0)

        with (
            patch.object(v3_transport, "assert_non_ci_network_allowed", return_value=None),
            patch.object(v3_transport, "_resolve_public", side_effect=AssertionError("must_not_open_socket")),
        ):
            with self.assertRaisesRegex(Invalid, "duplicate_json_key:params"):
                v3_https_transport(
                    req,
                    _token=v3_transport._LIVE_V3_TOKEN,
                    secret_values=(tok, sneaky_secret),
                    authorized_auth_secret=tok,
                )

        # Control: single params key with valid authorized token succeeds
        clean_req = dict(req)
        clean_req["body"] = (
            f'{{"api_name":"index_daily","token":"{tok}","params":{{"ts_code":"000001.SH"}}}}'
        ).encode("utf-8")
        body_out = dispatch_v3_request(
            clean_req,
            transport=counting_tr,
            secret_values=(tok, sneaky_secret),
            authorized_auth_secret=tok,
        )
        self.assertEqual(calls, 1)
        self.assertIn(b"000001.SH", body_out)

    def test_round6_tushare_duplicate_json_key_empty_secret_rejected(self):
        from market_intelligence import v3_transport

        dup_body = b'{"api_name":"index_daily","api_name":"daily","token":"abc"}'
        req = {
            "host": "api.tushare.pro",
            "method": "POST",
            "port": 443,
            "redirect": False,
            "path": "/",
            "headers": {"Content-Type": "application/json"},
            "body": dup_body,
        }
        calls = 0

        def counting_tr(_req):
            nonlocal calls
            calls += 1
            return 200, {}, b"{}"

        with self.assertRaisesRegex(Invalid, "duplicate_json_key:api_name"):
            dispatch_v3_request(
                req,
                transport=counting_tr,
                secret_values=(),
            )
        self.assertEqual(calls, 0)

        with (
            patch.object(v3_transport, "assert_non_ci_network_allowed", return_value=None),
            patch.object(v3_transport, "_resolve_public", side_effect=AssertionError("must_not_open_socket")),
        ):
            with self.assertRaisesRegex(Invalid, "duplicate_json_key:api_name"):
                v3_https_transport(
                    req,
                    _token=v3_transport._LIVE_V3_TOKEN,
                    secret_values=(),
                )

    def test_round7_tushare_secret_key_redaction_and_malformed_json_rejected(self):
        from market_intelligence import v3_transport

        calls = 0

        def counting_tr(_req):
            nonlocal calls
            calls += 1
            return 200, {}, b"{}"

        secret_key_req = {
            "host": "api.tushare.pro",
            "method": "POST",
            "port": 443,
            "redirect": False,
            "path": "/",
            "headers": {"Content-Type": "application/json"},
            "body": b'{"my_secret_key_99":"a","my_secret_key_99":"b"}',
        }
        with self.assertRaises(Invalid) as cm:
            dispatch_v3_request(secret_key_req, transport=counting_tr, secret_values=("my_secret_key_99",))
        self.assertEqual(str(cm.exception), "duplicate_json_key")
        self.assertNotIn("my_secret_key_99", str(cm.exception))
        self.assertEqual(calls, 0)

        trailing_req = {
            "host": "api.tushare.pro",
            "method": "POST",
            "port": 443,
            "redirect": False,
            "path": "/",
            "headers": {"Content-Type": "application/json"},
            "body": b'{"api_name":"daily","api_name":"daily",}',
        }
        with self.assertRaisesRegex(Invalid, "invalid_tushare_request_json|malformed_collect_json"):
            dispatch_v3_request(trailing_req, transport=counting_tr, secret_values=())
        self.assertEqual(calls, 0)
        _ = v3_transport

    def test_round8_tushare_post_absent_or_empty_body_rejected(self):
        from market_intelligence import v3_transport

        calls = 0

        def counting_tr(_req):
            nonlocal calls
            calls += 1
            return 200, {}, b"{}"

        for bad_body in (None, b""):
            req = {
                "host": "api.tushare.pro",
                "method": "POST",
                "port": 443,
                "redirect": False,
                "path": "/",
                "headers": {"Content-Type": "application/json"},
                "body": bad_body,
            }
            with self.assertRaisesRegex(Invalid, "invalid_tushare_request_json"):
                dispatch_v3_request(req, transport=counting_tr, secret_values=())
            self.assertEqual(calls, 0)
            with (
                patch.object(v3_transport, "assert_non_ci_network_allowed", return_value=None),
                patch.object(v3_transport, "_resolve_public", side_effect=AssertionError("must_not_open_socket")),
            ):
                with self.assertRaisesRegex(Invalid, "invalid_tushare_request_json"):
                    v3_https_transport(
                        req,
                        _token=v3_transport._LIVE_V3_TOKEN,
                        secret_values=(),
                    )
