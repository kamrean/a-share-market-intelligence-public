"""Bounded, operation-bound capture for the first private daily brief."""

from contextlib import contextmanager
import html
from email.utils import parsedate_to_datetime
from functools import partial
import hashlib
import http.client
import importlib.util
import json
import os
from pathlib import Path
import re
import socket
import sqlite3
import ssl
import sys
import tempfile
import threading
import time
from urllib.parse import urlsplit
from xml.etree import ElementTree
import zlib

from . import data369_daily, index_brief_369 as market, multi_source_fetch as fetch
from . import multi_source_news as news, sources, store
from .gate import Calendar, Session
from .models import Invalid, digest, exact, fingerprint, instant, integer, stamp, utc_now
from .multi_source_fetch import _PinnedHTTPS, _read_bounded_response, _remaining, _resolve_public


PACKAGE = "P4FIRSTDATA"
OPERATION_ID = "p4firstdata-daily-20261205-v1"
DEFAULT_CONTRACT = "contracts/p4firstdata_daily.toml"
SESSIONS = ("2026-12-03", "2026-12-04")
INDEX_SYMBOLS = ("000001.SH", "399001.SZ", "399006.SZ")
CORE_NEWS_SOURCES = ("cninfo_disclosure", "fed_press", "hkex_news")
FINAL_RETRY_SOURCES = ("nvidia_ir", "sec_edgar", "bls_macro")
ALLOWED_HOSTS = frozenset({
    "api.369.top", "www.cninfo.com.cn", "www.federalreserve.gov", "www.hkex.com.hk",
    "nvidianews.nvidia.com", "data.sec.gov", "api.bls.gov",
})
NVIDIA_ALLOWED_PREFIXES = (
    "https://nvidianews.nvidia.com/", "https://investor.nvidia.com/", "https://blogs.nvidia.com/",
)
KEY_ENV_VAR = "DATA369_API_KEY"
SEC_USER_AGENT = "KamreanResearch research@kamrean.github.io"
MAX_TOTAL_REQUESTS = 9
MAX_FETCH_BYTES = 2_097_152
TIMEOUT_SECONDS = 15
FRESHNESS_SECONDS = 2_678_400
_BLS_SERIES = ("CUUR0000SA0", "CES0000000001")
_NVIDIA_ITEM_HOSTS = frozenset(urlsplit(p).hostname for p in NVIDIA_ALLOWED_PREFIXES)
_MONTH_NAMES = "January February March April May June July August September October November December".split()
_LIVE_DISPATCH_TOKEN = object()
_TARGETS = tuple(f"{group}:{name}" for group, names in (
    ("index", INDEX_SYMBOLS), ("core_news", CORE_NEWS_SOURCES), ("final_retry", FINAL_RETRY_SOURCES)
) for name in names)


def _require(condition, code="invalid_observation"):
    if not condition:
        raise Invalid(code)


def _request_for(target, moment):
    _require(target in _TARGETS, "invalid_request_target")
    group, name = target.split(":")
    if group == "index":
        url = urlsplit(data369_daily.request_url(name, SESSIONS, stamp(moment)))
        request = {
            "method": "GET", "host": url.hostname, "path": url.path + "?" + url.query,
            "symbol": name, "body": None, "headers": {"Accept": "application/json", "Accept-Encoding": "gzip"},
        }
    elif name == "bls_macro":
        body = {"seriesid": list(_BLS_SERIES), "startyear": "2025", "endyear": "2026"}
        request = {
            "method": "POST", "host": "api.bls.gov", "path": "/publicAPI/v1/timeseries/data/",
            "body": json.dumps(body).encode("ascii"),
            "headers": {"Accept": "application/json", "Content-Type": "application/json", "User-Agent": SEC_USER_AGENT},
        }
    else:
        request = fetch._request_for(name, 1, moment)
        if name == "sec_edgar":
            request["headers"].update({"User-Agent": SEC_USER_AGENT, "Accept-Encoding": "gzip, deflate",
                                       "Connection": "close"})
    return dict(request, target=target, source_id=name, port=443, redirect=False)


def _decode_body(body, encoding):
    _require(type(body) is bytes, "invalid_http_response")
    _require(len(body) <= MAX_FETCH_BYTES, "response_too_large")
    if encoding == "identity":
        return body
    _require(encoding in ("gzip", "deflate"), "unsupported_encoding")
    windows = (zlib.MAX_WBITS | 16,) if encoding == "gzip" else (zlib.MAX_WBITS, -zlib.MAX_WBITS)
    for window in windows:
        decoder = zlib.decompressobj(window)
        try:
            expanded = decoder.decompress(body, MAX_FETCH_BYTES + 1)
        except zlib.error:
            continue
        _require(len(expanded) <= MAX_FETCH_BYTES, encoding + "_too_large")
        _require(decoder.eof and not decoder.unused_data and not decoder.unconsumed_tail, "invalid_" + encoding)
        return expanded
    raise Invalid("invalid_" + encoding)


def _response_body(response):
    _require(type(response) is tuple and len(response) == 3, "invalid_http_response")
    status, headers, body = response
    _require(type(status) is int and 100 <= status <= 599 and type(headers) is dict
             and all(type(k) is str and type(v) is str for k, v in headers.items()), "invalid_http_response")
    if 300 <= status < 400:
        raise Invalid(f"http_redirect_{status}")
    _require(status == 200, f"http_status_{status}")
    encoding = [v.strip().lower() for k, v in headers.items() if k.lower() == "content-encoding"]
    _require(len(encoding) <= 1, "invalid_http_response")
    return _decode_body(body, encoding[0] if encoding else "identity")


def _https_transport(request, *, _token=None, api_key=None):
    _require(_token is _LIVE_DISPATCH_TOKEN, "direct_live_transport_forbidden")
    _check_live_environment()
    host = request["host"]
    _require(host in ALLOWED_HOSTS and request["port"] == 443 and request["redirect"] is False,
             "invalid_request_target")
    headers = {k: v for k, v in request["headers"].items() if k.lower() != "x-api-key"}
    if host == "api.369.top":
        _require(type(api_key) is str and api_key and api_key.isascii()
                 and all(32 < ord(c) < 127 for c in api_key), "invalid_data369_api_key")
        headers["X-API-Key"] = api_key
    deadline = time.monotonic() + TIMEOUT_SECONDS
    connection = timer = None
    try:
        address = _resolve_public(host, deadline)[0]
        connection = _PinnedHTTPS(host, address, deadline)
        connection.debuglevel = 0
        connection.connect()
        tls_socket = connection.sock

        def stop_io():
            try:
                tls_socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

        timer = threading.Timer(_remaining(deadline), stop_io)
        timer.daemon = True
        timer.start()
        connection.request(request["method"], request["path"], body=request["body"], headers=headers)
        with connection.getresponse() as response:
            encoding = response.getheader("Content-Encoding")
            wire_headers = {"Content-Encoding": encoding} if encoding is not None else {}
            raw = _read_bounded_response(response, deadline) if response.status == 200 else b""
            body = _response_body((response.status, wire_headers, raw))
            _remaining(deadline)
            _require(not api_key or api_key.encode() not in body, "secret_reflected")
            return 200, {}, body
    except sources.TransportError as error:
        code = error.args[0] if error.args else ""
        if code not in {"private_dns", "empty_dns", "dns_timeout", "response_too_large", "invalid_http_response"}:
            code = "invalid_http_response"
    except Invalid:
        raise
    except TimeoutError:
        code = "timeout"
    except ssl.SSLError:
        code = "tls_error"
    except socket.gaierror:
        code = "dns_error"
    except (OSError, http.client.HTTPException, ValueError):
        code = "connection_error"
    finally:
        if timer is not None:
            timer.cancel()
        if connection is not None:
            connection.close()
    raise Invalid(code)


def _nvidia_entries(body):
    raw, error = news._decode_utf8(body)
    if error:
        raise Invalid(error)
    encoding = re.match(r"""^\ufeff?<\?xml\s+[^?]*?\bencoding\s*=\s*(['"])([^'"]*)\1""", raw)
    if encoding and encoding[2].lower() not in ("utf-8", "utf8"):
        raise Invalid("invalid_encoding")
    if re.search(r"<!\s*(?:DOCTYPE|ENTITY)\b", raw, re.IGNORECASE):
        raise Invalid("unsafe_xml")
    try:
        root = ElementTree.fromstring(raw)
    except ElementTree.ParseError:
        raise Invalid("invalid_xml") from None
    if root.tag != "rss" or root.get("version") != "2.0" or len(root) != 1 or root[0].tag != "channel":
        raise Invalid("invalid_feed")
    entries = root[0].findall("item")
    if not root[0].findtext("title", "").strip() or len(entries) > news.MAX_ITEMS:
        raise Invalid("invalid_feed")
    return entries


def _nvidia_items(body, captured_at):
    """Apply this operation's official NVIDIA locator scope without changing the historical registry."""
    try:
        entries = _nvidia_entries(body)
    except Invalid as exc:
        return [], _nvidia_scope(), str(exc)
    cutoff = instant(captured_at)
    candidates, tainted, conflicts, host_classes = {}, set(), set(), set()
    out_of_scope_items = 0
    for entry in entries:
        try:
            link = news._xml_field(entry, "link").strip(" ")
            host = urlsplit(link).hostname
            if host and host not in _NVIDIA_ITEM_HOSTS:
                out_of_scope_items += 1
                owned = host == "nvidia.com" or host.endswith(".nvidia.com")
                host_classes.add("nvidia_other_host" if owned else "third_party_host")
            news._validate_url(link, "nvidia_ir")
            if not link.startswith(NVIDIA_ALLOWED_PREFIXES):
                continue
            title = news._xml_field(entry, "title").strip(" ")
            news._validate_title(title)
            published = stamp(parsedate_to_datetime(news._xml_field(entry, "pubDate").strip()))
            if instant(published) > cutoff:
                raise Invalid("published_after_retrieval")
        except (ValueError, OverflowError):
            for field in entry.findall("link"):
                base, fragment, _ = (field.text or "").strip().partition("#")
                if base.startswith(NVIDIA_ALLOWED_PREFIXES):
                    (conflicts if fragment else tainted).add(base)
            continue
        if candidates.setdefault(link, (title, published)) != (title, published):
            conflicts.add(link)
    host_class = "mixed" if len(host_classes) > 1 else next(iter(host_classes), "none")
    scope = _nvidia_scope(out_of_scope_items, host_class)
    if candidates.keys() & conflicts:
        return [], scope, "conflicting_feed"
    valid = {link: row for link, row in candidates.items() if link not in tainted}
    payload_digest = digest(body)
    rows = [dict(source_id="nvidia_ir", category="us_tech", tier="A", item_url=link, title=title,
                 published_at=published, retrieved_at=captured_at, payload_sha256=payload_digest)
            for link, (title, published) in valid.items()
            if (cutoff - instant(published)).total_seconds() <= FRESHNESS_SECONDS]
    if rows:
        rows.sort(key=lambda r: (-news._utc_us(r["published_at"]), r["item_url"]))
        return rows, scope, None
    if valid:
        return [], scope, "stale_items_only"
    if out_of_scope_items:
        return [], scope, "out_of_scope_items"
    return [], scope, "rejected_feed" if entries else "empty_feed"


def _fresh_bls_rows(rows, as_of):
    cutoff = instant(as_of)
    cutoff_month = cutoff.year * 12 + cutoff.month
    return [row for row in rows
            if 0 <= cutoff_month - (int(row["year"]) * 12 + int(row["period"][1:])) <= 2]


def _bls_snapshot(body, captured_at):
    if type(body) is not bytes or not 0 < len(body) <= MAX_FETCH_BYTES:
        raise Invalid("invalid_json")
    try:
        data = fetch._json_document(body)
    except Invalid:
        raise Invalid("invalid_json") from None
    results = data.get("Results") if isinstance(data, dict) and data.get("status") == "REQUEST_SUCCEEDED" else None
    if not isinstance(results, dict) or not isinstance(results.get("series"), list):
        raise Invalid("invalid_feed")
    cutoff = instant(captured_at).strftime("%Y-M%m")
    latest = {}
    for series in results["series"]:
        if not isinstance(series, dict) or series.get("seriesID") not in _BLS_SERIES:
            continue
        sid = series["seriesID"]
        if not isinstance(series.get("data"), list):
            continue
        for entry in series["data"]:
            if not isinstance(entry, dict):
                continue
            year, period, name, value = (entry.get(k) for k in ("year", "period", "periodName", "value"))
            if (type(year) not in (str, int) or str(year) not in ("2025", "2026") or not isinstance(period, str)
                    or not re.fullmatch(r"M(?:0[1-9]|1[0-2])", period)
                    or name != _MONTH_NAMES[int(period[1:]) - 1] or type(value) not in (str, float, int)):
                continue
            value = str(value)
            date = f"{year}-{period}"
            if date > cutoff or not re.fullmatch(r"[+-]?[0-9]{1,20}(?:\.[0-9]{1,16})?", value):
                continue
            record = dict(series_id=sid, year=str(year), period=period, periodName=name, value=value)
            previous = latest.get(sid)
            if previous is None or date > previous[0]:
                latest[sid] = (date, record)
            elif date == previous[0] and record != previous[1]:
                latest[sid] = (date, None)
    rows = [latest[sid][1] for sid in _BLS_SERIES if sid in latest and latest[sid][1] is not None]
    if not rows:
        raise Invalid("no_macro_data")
    fresh = _fresh_bls_rows(rows, captured_at)
    if not fresh:
        raise Invalid("stale_macro_series")
    return fresh


def _check_live_environment():
    _require("CI" not in os.environ and "GITHUB_ACTIONS" not in os.environ, "ci_runtime_forbidden")
    _require("SSLKEYLOGFILE" not in os.environ, "tls_key_logging_forbidden")


def _verify_live_preprobe(snapshot_id, contract_path):
    path = store.CHECKOUT / "tools" / "governance_contract.py"
    _require((store.CHECKOUT / contract_path).resolve() == (store.CHECKOUT / DEFAULT_CONTRACT).resolve(),
             "invalid_contract_path")
    with fetch._PREPROBE_IMPORT_LOCK:
        prefix, dont_write = sys.pycache_prefix, sys.dont_write_bytecode
        try:
            sys.pycache_prefix, sys.dont_write_bytecode = str(path), True
            spec = importlib.util.spec_from_file_location("_p4firstdata_live_preprobe", path)
            module = importlib.util.module_from_spec(spec)
            exec(compile(path.read_bytes(), str(path), "exec"), module.__dict__)
            approval = module.preprobe(store.CHECKOUT, contract_path=contract_path)
        except Exception:
            approval = None
        finally:
            sys.pycache_prefix, sys.dont_write_bytecode = prefix, dont_write
    _require(type(approval) is str and approval == snapshot_id, "missing_snapshot_authorization")
    return approval


def _private_write(path, data):
    target = store.external_path(path)
    target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd, name = tempfile.mkstemp(dir=target.parent, prefix=target.name + ".", suffix=".tmp")
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, store.external_path(target))
        if os.name != "nt":
            directory = os.open(target.parent, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
    finally:
        Path(name).unlink(missing_ok=True)


def _data_dir():
    return (Path.home() / ".local" / "share" / "a-share-market-intelligence").resolve()


class DailyLiveJournal:
    """Persist a reservation before send, independent of snapshot and process lifetime."""

    @staticmethod
    def default_path():
        return store.external_path(_data_dir() / f"{OPERATION_ID}.journal.json")

    def __init__(self, journal_path=None):
        canonical = self.default_path()
        self.path = canonical if journal_path is None else store.external_path(journal_path)
        self.is_operation_journal = self.path == canonical
        self.lock_path = store.external_path(self.path.with_name(self.path.name + ".lock"))
        historical = fetch.default_journal_path()
        if not self.is_operation_journal:
            protected = {historical, canonical, historical.with_name(historical.name + ".lock"),
                         canonical.with_name(canonical.name + ".lock")}
            _require(protected.isdisjoint((self.path, self.lock_path)), "protected_journal_path")

    @contextmanager
    def _session(self, mode, *, _token=None):
        _require(not self.is_operation_journal or _token is _LIVE_DISPATCH_TOKEN, "journal_authorization_required")
        expected_mode = "official_https" if self.is_operation_journal else "offline_test"
        _require(mode == expected_mode, "journal_transport_mode_mismatch")
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        with fetch._journal_lock(self.lock_path) as lock:
            path = store.external_path(self.path)
            marker = lock.read(2)
            if path.exists():
                _require(marker == b"1", "invalid_attempt_journal")
                with path.open("rb") as stream:
                    raw = stream.read(65_537)
                try:
                    _require(0 < len(raw) <= 65_536, "invalid_attempt_journal")
                    doc = json.loads(raw.decode("utf-8"), object_pairs_hook=fetch._unique_fields)
                    exact(doc, ("operation_id", "transport_mode", "records"))
                    records = doc["records"]
                    _require(doc["operation_id"] == OPERATION_ID and doc["transport_mode"] == mode
                             and type(records) is dict and 0 < len(records) <= MAX_TOTAL_REQUESTS)
                    for target, record in records.items():
                        _require(target in _TARGETS)
                        exact(record, ("snapshot_id", "recorded_at", "outcome"))
                        fingerprint(record["snapshot_id"])
                        _require(stamp(instant(record["recorded_at"])) == record["recorded_at"])
                        if record["outcome"] != {"status": "interrupted_or_in_progress"}:
                            _validate_target_result(target, record["outcome"])
                except (ValueError, TypeError, RecursionError):
                    raise Invalid("invalid_attempt_journal") from None
            else:
                _require(not marker, "missing_attempt_journal")
                records = {}
            yield records, lock

    def _save(self, records, lock, mode):
        lock.seek(0)
        if not lock.read(1):
            lock.write(b"1")
            lock.flush()
            os.fsync(lock.fileno())
        doc = {"operation_id": OPERATION_ID, "transport_mode": mode, "records": records}
        _private_write(self.path, json.dumps(doc, separators=(",", ":"), allow_nan=False).encode())

    def _reserve(self, records, lock, target, snapshot_id, mode, recorded_at):
        fingerprint(snapshot_id)
        _require(target in _TARGETS, "invalid_request_target")
        _require(target not in records and len(records) < MAX_TOTAL_REQUESTS, "target_budget_exhausted")
        records[target] = {"snapshot_id": snapshot_id, "recorded_at": recorded_at,
                           "outcome": {"status": "interrupted_or_in_progress"}}
        self._save(records, lock, mode)

    def _finish(self, records, lock, target, result, mode, recorded_at=None):
        _require(target in records and records[target]["outcome"] == {"status": "interrupted_or_in_progress"},
                 "invalid_attempt_transition")
        _validate_target_result(target, result)
        records[target]["outcome"] = result
        if recorded_at is not None:
            records[target]["recorded_at"] = recorded_at
        self._save(records, lock, mode)

    def reserve(self, target, *, snapshot_id):
        _require(not self.is_operation_journal, "standalone_reserve_forbidden_for_operation_journal")
        with self._session("offline_test") as (records, lock):
            self._reserve(records, lock, target, snapshot_id, "offline_test", stamp(utc_now()))


# Receipt strings come exclusively from this vocabulary and the fixed target lists.
_FAILURES = {
    **fetch._EXPLANATIONS,
    "secret_reflected": "The response contained the private request credential.",
    "invalid_deflate": "The response was not a complete deflate stream.",
    "deflate_too_large": "The expanded response exceeded the byte limit.",
    "out_of_scope_items": "All candidate article links fell outside the approved publishers.",
    "no_macro_data": "Neither requested monthly series had a valid observation.",
    "stale_macro_series": "The latest available observations for the requested series were more than two calendar months old.",
    "missing_market_evidence": "The stored archive lacked both required session closes.",
    "conflicting_market_evidence": "The archive contained conflicting closes for the same session.",
    "invalid_envelope": "The provider did not return a successful archive envelope.",
    "wrong_symbol": "The provider returned a different benchmark.",
    "wrong_adjustment": "The provider did not identify unadjusted closes.",
    "invalid_rows": "The provider returned an invalid archive row set.",
    "rejected_window": "The archive contained invalid or conflicting rows.",
    "empty_window": "The archive contained neither requested session.",
    "stale_window": "The archive omitted the latest requested session.",
    "missing_previous_close": "The archive omitted the preceding session.",
}
_SHARED_FAILURES = {
    "connection_error", "deflate_too_large", "dns_error", "dns_timeout", "empty_dns", "gzip_too_large",
    "interrupted_or_in_progress", "invalid_deflate", "invalid_gzip", "invalid_http_response", "private_dns",
    "response_too_large", "secret_reflected", "timeout", "tls_error", "unsupported_encoding",
}
_HTTP_FAILURE = re.compile(r"http_redirect_3[0-9]{2}|http_status_(?!200)[1245][0-9]{2}")
_INDEX_FAILURES = {
    "invalid_body", "invalid_encoding", "invalid_json", "invalid_envelope", "wrong_symbol", "wrong_adjustment",
    "invalid_rows", "rejected_window", "empty_window", "stale_window", "missing_previous_close",
    "missing_market_evidence", "conflicting_market_evidence", "invalid_feed",
}
_NEWS_FAILURES = {
    "invalid_body", "invalid_encoding", "invalid_feed", "empty_feed", "rejected_feed", "conflicting_feed",
    "stale_items_only",
}
_JSON_NEWS_FAILURES = _NEWS_FAILURES | {"invalid_json", "assessment_failed"}
_RSS_FAILURES = _NEWS_FAILURES | {"unsafe_xml", "invalid_xml"}
_TARGET_FAILURES = {
    **{f"index:{symbol}": _INDEX_FAILURES for symbol in INDEX_SYMBOLS},
    "core_news:cninfo_disclosure": _JSON_NEWS_FAILURES | {"cninfo_null_announcements"},
    "core_news:fed_press": _RSS_FAILURES | {"assessment_failed"},
    "core_news:hkex_news": _RSS_FAILURES | {"assessment_failed"},
    "final_retry:sec_edgar": _JSON_NEWS_FAILURES,
    "final_retry:nvidia_ir": _RSS_FAILURES | {"out_of_scope_items"},
    "final_retry:bls_macro": {"invalid_json", "invalid_feed", "no_macro_data", "stale_macro_series"},
}
_GROUPS = {"indices": ("index", INDEX_SYMBOLS), "core_news": ("core_news", CORE_NEWS_SOURCES),
           "final_retries": ("final_retry", FINAL_RETRY_SOURCES)}
_HOST_CLASSES = ("none", "nvidia_other_host", "third_party_host", "mixed")
_RUN_MODE = "live_observation"
_MODEL_NOTICE = "Product Gemini model adapter deferred to next package; no unverified model claims generated here"
_SENSITIVE = re.compile(r"https?://|[a-z]:[\\/]|/Users/|/home/|X-API-Key|DATA369_API_KEY|"
                        r"sk-|Cookie|Authorization|Bearer |<html|<\?xml|[\x00-\x1f\x7f]", re.I)


def _safe_strings(value):
    if isinstance(value, str):
        _require(not _SENSITIVE.search(value), "sensitive_receipt_string")
    elif isinstance(value, dict):
        for key, child in value.items():
            _require(type(key) is str, "invalid_receipt_key")
            _safe_strings(key)
            _safe_strings(child)
    elif isinstance(value, (list, tuple)):
        for child in value:
            _safe_strings(child)


def _allowed_failure(target, code):
    if target not in _TARGETS or type(code) is not str:
        return False
    return code in _SHARED_FAILURES or code in _TARGET_FAILURES[target] or _HTTP_FAILURE.fullmatch(code) is not None


def _explanation(code):
    if type(code) is not str:
        return None
    if _HTTP_FAILURE.fullmatch(code):
        reason = f"The official endpoint returned HTTP {code[-3:]}."
        return reason + " Redirects are forbidden." if code.startswith("http_redirect_") else reason
    return _FAILURES.get(code)


def _nvidia_scope(out_of_scope_items=0, out_of_scope_host_class="none"):
    integer(out_of_scope_items, 0, news.MAX_ITEMS)
    _require(out_of_scope_host_class in _HOST_CLASSES
             and (out_of_scope_host_class == "none") == (out_of_scope_items == 0)
             and (out_of_scope_host_class != "mixed" or out_of_scope_items >= 2), "invalid_host_class")
    return dict(out_of_scope_items=out_of_scope_items, out_of_scope_host_class=out_of_scope_host_class)


def _failed(target, code, **nvidia_scope):
    _require(_allowed_failure(target, code), "unknown_failure_code")
    group, source = target.split(":")
    reason = _explanation(code)
    if group == "index":
        return dict(status="failed", official_comparison="NOT_COMPARED", obtained_cells=0,
                    failure_code=code, failure_reason=reason)
    row = dict(status="failed", capability_type="primary_news", fresh_items=0,
               failure_code=code, failure_reason=reason)
    if group == "final_retry":
        row.update(status="permanently_abandoned",
                   abandoned_root_cause=f"{reason} The final request for {source} was consumed.")
    if source == "nvidia_ir":
        row.update(_nvidia_scope(**nvidia_scope))
        _require(code != "out_of_scope_items" or row["out_of_scope_items"] >= 1, "invalid_target_result")
    if source == "bls_macro":
        del row["fresh_items"]
        row.update(capability_type="macro_data", series_obtained=0)
    return row


def _success(target, count, **nvidia_scope):
    group, source = target.split(":")
    if group == "index":
        integer(count, 2, 2)
        return dict(status="obtained", official_comparison="NOT_COMPARED", obtained_cells=count)
    if source == "bls_macro":
        return dict(status="macro_data_verified", capability_type="macro_data",
                    series_obtained=integer(count, 1, len(_BLS_SERIES)))
    row = dict(status="live_verified", capability_type="primary_news",
               fresh_items=integer(count, 1, news.MAX_ITEMS))
    if source == "nvidia_ir":
        row.update(_nvidia_scope(**nvidia_scope))
        _require(row["fresh_items"] + row["out_of_scope_items"] <= news.MAX_ITEMS, "invalid_target_result")
    return row


def _validate_target_result(target, result):
    _require(type(result) is dict, "invalid_target_result")
    group, source = target.split(":")
    count_key = "obtained_cells" if group == "index" else "series_obtained" if source == "bls_macro" else "fresh_items"
    scope = {}
    if source == "nvidia_ir":
        scope = {k: result.get(k) for k in ("out_of_scope_items", "out_of_scope_host_class")}
    if "failure_code" in result:
        integer(result.get(count_key), 0, 0)
        expected = _failed(target, result["failure_code"], **scope)
    else:
        expected = _success(target, result.get(count_key), **scope)
    _require(result == expected, "invalid_target_result")


def pending(snapshot_id: str) -> dict:
    fingerprint(snapshot_id)
    return dict(schema_version=1, package=PACKAGE, operation_id=OPERATION_ID, snapshot_id=snapshot_id,
                status="NOT_RUN", transport_mode="official_https", total_requests_used=0,
                indices={}, core_news={}, final_retries={}, obtained_cells=0,
                official_comparison="NOT_COMPARED", market_status="NOT_RUN", news_status="NOT_RUN",
                live_verified_news_sources=[], local_brief_sha256=None, dated_mvp_runs=0,
                zero_secrets_in_receipt=True, zero_raw_payloads_in_git=True,
                product_model_enabled=False, telegram_delivery_enabled=False)


def validate_observation(value: dict, snapshot_id: str, *, terminal: bool = False,
                         allow_offline_test: bool = False) -> dict:
    base = pending(snapshot_id)
    exact(value, base)
    _safe_strings(value)
    for field in ("schema_version", "package", "operation_id", "snapshot_id", "official_comparison",
                  "dated_mvp_runs", "zero_secrets_in_receipt", "zero_raw_payloads_in_git",
                  "product_model_enabled", "telegram_delivery_enabled"):
        _require(type(value[field]) is type(base[field]) and value[field] == base[field], "invalid_observation")
    mode = value["transport_mode"]
    _require(mode == "official_https" or (allow_offline_test is True and mode == "offline_test"),
             "invalid_transport_mode")
    used = integer(value["total_requests_used"], 0, MAX_TOTAL_REQUESTS)
    status = value["status"]
    _require(status in ("NOT_RUN", "IN_PROGRESS", "COMPLETED") and (not terminal or status == "COMPLETED"),
             "invalid_observation_status")
    count = 0
    verified = []
    for field, (group, names) in _GROUPS.items():
        rows = value[field]
        _require(type(rows) is dict and set(rows) <= set(names), "invalid_target_set")
        if status == "COMPLETED":
            exact(rows, names)
        for name, row in rows.items():
            _validate_target_result(f"{group}:{name}", row)
            if row["status"] == "live_verified":
                verified.append(name)
        count += len(rows)
    _require(count == used and value["live_verified_news_sources"] == sorted(verified), "invalid_accounting")
    cells = sum(r["obtained_cells"] for r in value["indices"].values())
    _require(integer(value["obtained_cells"], 0, 6) == cells, "invalid_archive_count")
    if status == "COMPLETED":
        market_status = "PASS" if cells == 6 else "BLOCK"
        news_status = "PASS" if set(CORE_NEWS_SOURCES) <= set(verified) else "BLOCK"
    else:
        _require((status == "NOT_RUN") == (used == 0) and used < MAX_TOTAL_REQUESTS, "invalid_accounting")
        market_status = news_status = "NOT_RUN"
    _require(value["market_status"] == market_status and value["news_status"] == news_status,
             "invalid_assessment")
    if (market_status, news_status) == ("PASS", "PASS"):
        fingerprint(value["local_brief_sha256"])
    else:
        _require(value["local_brief_sha256"] is None, "unexpected_brief")
    return value


def _guard_key(value, key):
    """Check normalized fields too: an XML entity or JSON escape can hide a reflected key."""
    if not key:
        return
    if isinstance(value, dict):
        for k, v in value.items():
            _guard_key(k, key)
            _guard_key(v, key)
    elif isinstance(value, (tuple, list)):
        for item in value:
            _guard_key(item, key)
    elif isinstance(value, bytes):
        _require(key.encode() not in value, "secret_reflected")
    elif value is not None:
        _require(key not in str(value), "secret_reflected")


def _capture_body(request, transport):
    _require(callable(transport) and transport is not _https_transport, "direct_live_transport_forbidden")
    return _response_body(transport(request))


def _save_private(db, source, value):
    # Store parser diagnostics and normalized supplementary evidence for crash recovery.
    with db:
        db.execute("CREATE TABLE IF NOT EXISTS daily_evidence "
                   "(source TEXT PRIMARY KEY, document TEXT NOT NULL)")
        db.execute("INSERT OR REPLACE INTO daily_evidence VALUES (?,?)",
                   (source, json.dumps(value, ensure_ascii=False, allow_nan=False)))


def _load_private(db, source):
    row = db.execute("SELECT document FROM daily_evidence WHERE source=?", (source,)).fetchone()
    _require(row is not None, "missing_local_evidence")
    return json.loads(row[0])


def _assess_news(reader, selected, as_of):
    items, diagnostics, taints, conflicts = [], [], [], []
    for source in selected:
        query = dict(source_id=source, as_of=as_of, run_mode=_RUN_MODE)
        diag = news.SourceParseDiagnostic(**_load_private(reader.db, source))
        diagnostics.append(diag)
        # Match this capture, retaining other versions of its URLs for the conflict gate.
        rows = reader.load_items(**query)
        accepted = set(diag.accepted_digests)
        urls = {i.item_url for i in rows if news._item_digest(i) in accepted}
        items.extend(i for i in rows if i.item_url in urls)
        taints.extend(reader.load_taints(**query))
        conflicts.extend(reader.load_conflicts(**query))
    return news.evaluate_multi_source_news(
        as_of, items=items, diagnostics=diagnostics, required_sources=selected,
        tainted_digests=taints, conflict_digests=conflicts,
        run_mode=_RUN_MODE, max_age_seconds=FRESHNESS_SECONDS)


def _ingest(target, body, captured_at, index_path, news_path, guard_key):
    group, source = target.split(":")
    capture = dict(retrieved_at=captured_at, run_mode=_RUN_MODE)
    if group == "index":
        diag, bars = market.ingest_archive_response(body, source, SESSIONS, captured_at, **capture)
        if diag.status != "complete_window":
            return _failed(target, diag.status)
        guard_key([vars(bar) for bar in bars])
        with market.IndexBarStore(index_path) as writer:
            writer.put_bars(bars)
        return _success(target, len(bars))

    scope = {}
    if source == "nvidia_ir":
        data, scope, error = _nvidia_items(body, captured_at)
        if error:
            return _failed(target, error, **scope)
    elif source == "bls_macro":
        data = _bls_snapshot(body, captured_at)
    else:
        if source == "cninfo_disclosure":
            diag, items = news.parse_cninfo_announcements(body, **capture)
        elif source == "sec_edgar":
            diag, items = news.parse_sec_edgar_submissions(fetch._project_sec_submissions(body), **capture)
        else:
            diag, items = news.parse_source_rss(source, body, **capture)
        guard_key([vars(i) for i in items])
        guard_key(vars(diag))
        with news.MultiSourceNewsStore(news_path) as writer:
            writer.put_items(items, diagnostic=diag)
            _save_private(writer.db, source, vars(diag))
        with news.MultiSourceNewsStore(news_path) as reader:
            assessment = _assess_news(reader, (source,), captured_at)
        if assessment["news_status"] == "PASS" and assessment["fresh_count"]:
            return _success(target, assessment["fresh_count"])
        if assessment["conflicting_count"]:
            return _failed(target, "conflicting_feed")
        code = "stale_items_only" if assessment["stale_count"] else "assessment_failed"
        return _failed(target, diag.status if diag.status != "parsed" else code)

    guard_key(data)
    with news.MultiSourceNewsStore(news_path) as writer:
        _save_private(writer.db, source, data)
    return _success(target, len(data), **scope)


def _collect(target, request, transport, clock, guard_key, index_path, news_path):
    # Provider data and transport exceptions are untrusted. Never serialize exception text.
    try:
        body = _capture_body(request, transport)
        guard_key(body)
    except Invalid as error:
        code = error.args[0] if error.args else None
        if code == "direct_live_transport_forbidden":
            raise Invalid("direct_live_transport_forbidden") from None
        return _failed(target, code if _allowed_failure(target, code) else "connection_error")
    except TimeoutError:
        return _failed(target, "timeout")
    except Exception:
        return _failed(target, "connection_error")
    try:
        return _ingest(target, body, stamp(clock()), index_path, news_path, guard_key)
    except (ValueError, RecursionError, OverflowError) as error:
        code = error.args[0] if isinstance(error, Invalid) and error.args else None
        return _failed(target, code if _allowed_failure(target, code) else "invalid_feed")


def _open_stores(store_dir, mode):
    paths = [store.external_path(store_dir / name) for name in
             ("p4firstdata_indices.sqlite3", "p4firstdata_news.sqlite3")]
    for path in paths:
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        path.touch(mode=0o600, exist_ok=True)
        # Both historical evaluators require live_observation. Bind the physical files
        # to the transport so simulated captures can never qualify an official run.
        db = sqlite3.connect(path)
        try:
            with db:
                db.execute("CREATE TABLE IF NOT EXISTS daily_store_mode "
                           "(id INTEGER PRIMARY KEY CHECK(id=1), mode TEXT NOT NULL)")
                db.execute("INSERT OR IGNORE INTO daily_store_mode VALUES (1,?)", (mode,))
                _require(db.execute("SELECT mode FROM daily_store_mode WHERE id=1").fetchone() == (mode,),
                         "store_transport_mode_mismatch")
        finally:
            db.close()
    return paths


def _assess_market(rows, index_path, as_of):
    calendar = Calendar("p4firstdata", tuple(
        Session(exchange, "Asia/Shanghai", day, day + "T15:00:00+08:00")
        for exchange in ("SSE", "SZSE") for day in SESSIONS))
    with market.IndexBarStore(index_path) as reader:
        bars = reader.load_window(SESSIONS, run_mode=_RUN_MODE, as_of=as_of)
    eligible = [bar for bar in bars if rows[bar.symbol]["status"] == "obtained"]
    result = market.evaluate_369_market(SESSIONS, as_of, calendar, bars=eligible, run_mode=_RUN_MODE)
    for benchmark in result["benchmarks"]:
        symbol = benchmark["symbol"]
        if rows[symbol]["status"] == "obtained" and benchmark["status"] != "obtained":
            reason = "conflicting_market_evidence" if benchmark["status"] == "conflicting" else "missing_market_evidence"
            rows[symbol] = _failed("index:" + symbol, reason)
    return result


def _render(paths, market_result, news_result, supplementary, macro, retries, key):
    base = news.render_multi_source_daily_brief(market_result, news_result, sector_notes=())
    items = sorted([*news_result["fresh_items"], *supplementary], key=lambda r: (
        news.CATEGORY_ORDER.index(r["category"]), -news._utc_us(r["published_at"]), r["source_id"], r["item_url"]))
    lines = ["# 每日市场简报 · " + SESSIONS[-1], "", "## 1. 来源新闻 · Sourced news"]
    for category in news.CATEGORY_ORDER:
        lines.extend(("", "### " + category))
        group = [r for r in items if r["category"] == category]
        if not group:
            lines.append("暂无已核验新闻。")
        for row in group:
            # Titles are untrusted publisher text, never Markdown/HTML instructions.
            title = re.sub(r"([\\()*_!\[\]\x60])", r"\\\1", html.escape(row["title"], quote=False))
            lines.append(f"- {row['published_at']} · {row['source_id']} · {title} · <{html.escape(row['item_url'], quote=True)}>")
    abandoned = {s: row["abandoned_root_cause"] for s, row in retries.items()
                 if row["status"] == "permanently_abandoned"}
    if abandoned:
        lines.extend(("", "### 已放弃的数据源 · Permanently abandoned"))
        lines.extend(f"- {s} · {reason}" for s, reason in abandoned.items())
    lines.extend(("", "## " + base["parts"][1], "资金流数值 / Flow value = null"))
    if macro:
        lines.extend(("", "BLS 宏观数据 · Monthly observations"))
        lines.extend(f"- {r['series_id']} · {r['year']} {r['periodName']} · {r['value']}" for r in macro)
    sector_notice = base["parts"][2].split("\n", 1)[1]
    lines.extend(("", "## 3. 模型分析 · Model analysis", "", sector_notice, "", _MODEL_NOTICE))
    markdown = ("\n".join(lines) + "\n").encode()
    structured = dict(as_of=market_result["as_of"], part1=dict(news=items, permanently_abandoned=abandoned),
                      part2=dict(sessions=list(SESSIONS), benchmarks=market_result["benchmarks"],
                                 optional_context=market_result["optional_context"],
                                 flow=market_result["flow_context"], bls_macro=macro),
                      part3=dict(product_model_enabled=False, sector_notice=sector_notice, notice=_MODEL_NOTICE))
    _guard_key(structured, key)
    _guard_key(markdown, key)
    manifest = (json.dumps(structured, ensure_ascii=False, indent=2, allow_nan=False) + "\n").encode()
    _guard_key(manifest, key)
    _private_write(paths["json"], manifest)
    _private_write(paths["markdown"], markdown)
    return hashlib.sha256(markdown).hexdigest()


def _finalize(records, snapshot_id, mode, as_of, index_path, news_path, paths, key):
    observation = pending(snapshot_id)
    for field, (group, sources_) in _GROUPS.items():
        observation[field] = {s: records[f"{group}:{s}"]["outcome"] for s in sources_}
    indices, core, retries = (observation[k] for k in _GROUPS)
    market_result = _assess_market(indices, index_path, as_of)
    with news.MultiSourceNewsStore(news_path) as reader:
        selected = [s for s in core if core[s]["status"] == "live_verified"]
        news_result = _assess_news(reader, selected, as_of)
        for source in selected:
            state = news_result["source_statuses"][source]
            if state["status"] != "PASS" or not state["fresh_count"]:
                core[source] = _failed("core_news:" + source, "assessment_failed")
            else:
                core[source] = _success("core_news:" + source, state["fresh_count"])
        supplementary = []
        if retries["sec_edgar"]["status"] == "live_verified":
            sec = _assess_news(reader, ("sec_edgar",), as_of)
            if sec["news_status"] == "PASS" and sec["fresh_count"]:
                supplementary.extend(sec["fresh_items"])
                retries["sec_edgar"] = _success("final_retry:sec_edgar", sec["fresh_count"])
            else:
                retries["sec_edgar"] = _failed("final_retry:sec_edgar", "assessment_failed")
        nvidia = retries["nvidia_ir"]
        if nvidia["status"] == "live_verified":
            rows = [r for r in _load_private(reader.db, "nvidia_ir")
                    if 0 <= (instant(as_of) - instant(r["published_at"])).total_seconds() <= FRESHNESS_SECONDS]
            if rows:
                supplementary.extend(rows)
                retries["nvidia_ir"] = dict(nvidia, fresh_items=len(rows))
            else:
                retries["nvidia_ir"] = _failed("final_retry:nvidia_ir", "stale_items_only",
                                              out_of_scope_items=nvidia["out_of_scope_items"],
                                              out_of_scope_host_class=nvidia["out_of_scope_host_class"])
        macro = []
        if retries["bls_macro"]["status"] == "macro_data_verified":
            macro = _fresh_bls_rows(_load_private(reader.db, "bls_macro"), as_of)
            if macro:
                retries["bls_macro"] = _success("final_retry:bls_macro", len(macro))
            else:
                retries["bls_macro"] = _failed("final_retry:bls_macro", "stale_macro_series")
    news_pass = news_result["news_status"] == "PASS" and all(r["status"] == "live_verified" for r in core.values())
    rendered = None
    if news_pass and market_result["market_status"] == "PASS":
        observation["local_brief_sha256"] = _render(paths, market_result, news_result, supplementary, macro, retries, key)
        rendered = {k: str(p) for k, p in paths.items()}
    observation.update(status="COMPLETED", transport_mode=mode, total_requests_used=len(records),
                       obtained_cells=sum(row["obtained_cells"] for row in indices.values()),
                       market_status=market_result["market_status"], news_status="PASS" if news_pass else "BLOCK",
                       live_verified_news_sources=sorted(s for s, r in (core | retries).items() if r["status"] == "live_verified"))
    _guard_key(observation, key)
    return validate_observation(observation, snapshot_id, terminal=True, allow_offline_test=mode == "offline_test"), rendered


def run_first_daily(authorize_fn=None, *, snapshot_id: str, contract_path=DEFAULT_CONTRACT,
                    journal_path=None, store_dir=None, output_dir=None, transport=None,
                    clock=None, allow_network: bool = False, api_key=None) -> tuple[dict, dict | None]:
    """Return the public receipt and separate private brief paths. Only live mode uses credentials."""
    _require(transport is not _https_transport, "live_transport_must_not_be_injected")
    fingerprint(snapshot_id)
    live = transport is None
    mode = "official_https" if live else "offline_test"
    if live:
        _check_live_environment()
        _require(allow_network is True, "network_opt_in_required")
        _require(authorize_fn is None, "custom_authorizer_forbidden_for_live_transport")
        _require(clock is None, "custom_clock_forbidden_for_live_transport")
        _require(journal_path is None, "custom_journal_forbidden_for_live_transport")
        _require(api_key is None, "custom_key_forbidden_for_live_transport")

        def authorize():
            _check_live_environment()
            _verify_live_preprobe(snapshot_id, contract_path)

        authorize()
    else:
        _require(callable(transport) and callable(authorize_fn), "missing_probe_authorization")
        _require(journal_path is not None, "offline_transport_requires_test_journal")

        def authorize():
            _require(authorize_fn() == snapshot_id, "missing_snapshot_authorization")

        authorize()
    now = utc_now if clock is None else clock
    _require(callable(now), "invalid_clock")
    journal = DailyLiveJournal(journal_path)
    _require(journal.is_operation_journal == live, "offline_transport_requires_test_journal")
    root = _data_dir() if live else journal.path.with_name(journal.path.name + ".offline")
    data = root if store_dir is None else Path(store_dir)
    directory = root / "daily_briefs" if output_dir is None else Path(output_dir)
    paths = {k: store.external_path(directory / f"{OPERATION_ID}.{ext}")
             for k, ext in (("markdown", "md"), ("json", "json"))}
    if not live:
        live_root = _data_dir()
        _require(data.resolve() != live_root and paths["markdown"].parent != live_root / "daily_briefs",
                 "offline_data_in_live_directory")
    destinations = (*paths.values(), data / "p4firstdata_indices.sqlite3", data / "p4firstdata_news.sqlite3")
    _require({journal.path, journal.lock_path}.isdisjoint(store.external_path(p) for p in destinations),
             "protected_journal_path")

    def check_key_and_paths(key):
        _require(type(key) is str and key and all(32 < ord(c) < 127 for c in key), "invalid_data369_api_key")
        _guard_key([snapshot_id, journal.path, data, *paths.values()], key)

    if api_key is not None:
        check_key_and_paths(api_key)
    with journal._session(mode, _token=_LIVE_DISPATCH_TOKEN if live else None) as (records, lock):
        if live and any(f"index:{symbol}" not in records for symbol in INDEX_SYMBOLS):
            api_key = os.environ.get(KEY_ENV_VAR, "").strip()
            _require(api_key, "missing_data369_api_key")
            check_key_and_paths(api_key)
        guard_key = partial(_guard_key, key=api_key)
        index_path, news_path = _open_stores(data, mode)
        for target in _TARGETS:
            if target in records:
                if records[target]["outcome"]["status"] == "interrupted_or_in_progress":
                    journal._finish(records, lock, target, _failed(target, "interrupted_or_in_progress"), mode)
                continue
            moment = now()
            request = _request_for(target, moment)
            authorize()
            journal._reserve(records, lock, target, snapshot_id, mode, stamp(moment))
            sender = transport
            index_request = target.startswith("index:") and request["host"] == "api.369.top"
            if live:
                if index_request:
                    sender = lambda req, *, _key=api_key: _https_transport(req, _token=_LIVE_DISPATCH_TOKEN, api_key=_key)
                else:
                    sender = lambda req: _https_transport(req, _token=_LIVE_DISPATCH_TOKEN)
            elif index_request and api_key:
                request["headers"]["X-API-Key"] = api_key
            result = _collect(target, request, sender, now, guard_key, index_path, news_path)
            guard_key(result)
            journal._finish(records, lock, target, result, mode, stamp(now()))
        # Recovery evaluates the original capture window even if restarted on a later day.
        as_of = max((r["recorded_at"] for r in records.values()), key=instant)
        return _finalize(records, snapshot_id, mode, as_of, index_path, news_path, paths, api_key)
