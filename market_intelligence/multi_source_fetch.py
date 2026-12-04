"""Bounded six-source primary news observation with a durable external attempt journal."""

from contextlib import contextmanager
from datetime import timedelta, timezone
import http.client
import importlib.util
import json
import os
from pathlib import Path
import queue
import re
import socket
import ssl
import sys
import tempfile
import threading
import time
from urllib.parse import urlencode, urlsplit
import zlib

from . import multi_source_news as news
from . import sources as source_transport
from . import store
from .models import Invalid, exact, fingerprint, instant, integer, stamp, utc_now


PACKAGE = "P4LIVENEWS"
OPERATION_ID = "p4livenews-6source-probe-20261203-v1"
SOURCES = ("fed_press", "bls_macro", "hkex_news", "nvidia_ir", "sec_edgar", "cninfo_disclosure")
PER_SOURCE_MAX_ATTEMPTS = 5
MAX_TOTAL_REQUESTS = 30
MAX_FETCH_BYTES = 2_097_152
TIMEOUT_SECONDS = 15
FRESHNESS_SECONDS = 2_678_400
ALLOWED_HOSTS = frozenset({
    "www.federalreserve.gov", "www.bls.gov", "www.hkex.com.hk", "nvidianews.nvidia.com",
    "investor.nvidia.com", "data.sec.gov", "www.cninfo.com.cn",
})
USER_AGENT = "AShareMarketIntelligenceResearch 275369146+kamrean@users.noreply.github.com"

_LIVE_DISPATCH_TOKEN = object()
_PREPROBE_IMPORT_LOCK = threading.Lock()
_RSS_ACCEPT = "application/rss+xml, application/xml, text/xml;q=0.9"
_FED = "www.federalreserve.gov"
_BLS = "www.bls.gov"
_HKEX = "www.hkex.com.hk"
_NVIDIA = "nvidianews.nvidia.com"
_SEC = "data.sec.gov"
_CNINFO = "www.cninfo.com.cn"
_HKEX_FEEDS = "/Services/RSS-Feeds/"
_SHANGHAI = timezone(timedelta(hours=8))


def _get(strategy_id, host, path, encoding, accept=_RSS_ACCEPT):
    headers = {"User-Agent": USER_AGENT, "Accept": accept, "Accept-Encoding": encoding}
    if host == _BLS:
        headers["Accept-Language"] = "en-US,en;q=0.9"
    return {"strategy_id": strategy_id, "method": "GET", "host": host, "port": 443,
            "path": path, "headers": headers, "redirect": False}


def _cninfo(strategy_id, column, plate, page_size, window_days):
    return {
        "strategy_id": strategy_id, "method": "POST", "host": _CNINFO, "port": 443,
        "path": "/new/hisAnnouncement/query", "redirect": False,
        "headers": {
            "User-Agent": USER_AGENT,
            "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
            "Origin": "https://www.cninfo.com.cn",
            "Referer": "https://www.cninfo.com.cn/new/commonUrl/pageOfSearch?url=disclosure/list/search",
            "X-Requested-With": "XMLHttpRequest",
        },
        "form": {"column": column, "plate": plate, "tabName": "fulltext",
                 "pageNum": 1, "pageSize": page_size, "isHLtitle": "false"},
        "window_days": window_days,
    }


SOURCE_STRATEGIES = {
    "fed_press": (
        _get("fed_press_all_gzip", _FED, "/feeds/press_all.xml", "gzip"),
        _get("fed_press_all_identity", _FED, "/feeds/press_all.xml", "identity"),
        _get("fed_press_monetary_gzip", _FED, "/feeds/press_monetary.xml", "gzip"),
        _get("fed_press_monetary_identity", _FED, "/feeds/press_monetary.xml", "identity"),
        _get("fed_press_bcreg_identity", _FED, "/feeds/press_bcreg.xml", "identity"),
    ),
    "bls_macro": (
        _get("bls_cpi_rss_gzip", _BLS, "/feed/cpi.rss", "gzip"),
        _get("bls_empsit_rss_gzip", _BLS, "/feed/empsit.rss", "gzip"),
        _get("bls_latest_rss_gzip", _BLS, "/feed/bls_latest.rss", "gzip"),
        _get("bls_cpi_rss_identity", _BLS, "/feed/cpi.rss", "identity", "*/*"),
        _get("bls_empsit_rss_identity", _BLS, "/feed/empsit.rss", "identity", "*/*"),
    ),
    "hkex_news": (
        _get("hkex_news_en_gzip", _HKEX, _HKEX_FEEDS + "News-Releases?sc_lang=en", "gzip"),
        _get("hkex_reg_en_gzip", _HKEX, _HKEX_FEEDS + "regulatory-announcements?sc_lang=en", "gzip"),
        _get("hkex_news_zhhk_gzip", _HKEX, _HKEX_FEEDS + "News-Releases?sc_lang=zh-HK", "gzip"),
        _get("hkex_news_en_identity", _HKEX, _HKEX_FEEDS + "News-Releases?sc_lang=en", "identity"),
        _get("hkex_mkt_en_identity", _HKEX, _HKEX_FEEDS + "market-communications?sc_lang=en", "identity"),
    ),
    "nvidia_ir": (
        _get("nvidia_releases_xml_gzip", _NVIDIA, "/releases.xml", "gzip"),
        _get("nvidia_rss_xml_gzip", _NVIDIA, "/rss.xml", "gzip"),
        _get("nvidia_releases_xml_identity", _NVIDIA, "/releases.xml", "identity"),
        _get("nvidia_rss_xml_identity", _NVIDIA, "/rss.xml", "identity"),
        _get("nvidia_investor_rss_identity", "investor.nvidia.com", "/rss/news-releases.xml", "identity"),
    ),
    "sec_edgar": (
        _get("sec_nvda_gzip", _SEC, "/submissions/CIK0001045810.json", "gzip", "application/json"),
        _get("sec_nvda_identity", _SEC, "/submissions/CIK0001045810.json", "identity", "application/json"),
        _get("sec_aapl_gzip", _SEC, "/submissions/CIK0000320193.json", "gzip", "application/json"),
        _get("sec_msft_gzip", _SEC, "/submissions/CIK0000789019.json", "gzip", "application/json"),
        _get("sec_tsm_gzip", _SEC, "/submissions/CIK0001046179.json", "gzip", "application/json"),
    ),
    "cninfo_disclosure": (
        _cninfo("cninfo_szse_7d", "szse", "sz", 30, 7),
        _cninfo("cninfo_sse_7d", "sse", "sh", 30, 7),
        _cninfo("cninfo_szse_14d", "szse", "sz", 20, 14),
        _cninfo("cninfo_szse_latest", "szse", "sz", 20, 0),
        _cninfo("cninfo_sse_latest", "sse", "sh", 20, 0),
    ),
}


def _request_for(source_id, attempt_number, now_dt):
    if (source_id not in SOURCES or type(attempt_number) is not int
            or not 1 <= attempt_number <= PER_SOURCE_MAX_ATTEMPTS):
        raise Invalid("invalid_probe_strategy")
    request = SOURCE_STRATEGIES[source_id][attempt_number - 1].copy()
    request.update(source_id=source_id, headers=request["headers"].copy(), body=None)
    if source_id == "cninfo_disclosure":
        if now_dt.utcoffset() is None:
            raise Invalid("aware clock required")
        end = now_dt.astimezone(_SHANGHAI).date()
        days = request.pop("window_days")
        window = f"{end - timedelta(days=days - 1)}~{end}" if days else ""
        request["body"] = urlencode(dict(request.pop("form"), seDate=window)).encode("ascii")
    return request


def _remaining(deadline):
    seconds = deadline - time.monotonic()
    if seconds <= 0:
        raise TimeoutError("probe_timeout")
    return seconds


def _resolve_public(host, deadline):
    # System DNS resolution does not honor a Python socket timeout.
    answer = queue.Queue(maxsize=1)

    def lookup():
        try:
            answer.put(socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM))
        except OSError as error:
            answer.put(error)

    threading.Thread(target=lookup, daemon=True).start()
    try:
        addresses = answer.get(timeout=_remaining(deadline))
    except queue.Empty:
        raise source_transport.TransportError("dns_timeout") from None
    if isinstance(addresses, OSError):
        raise addresses
    return source_transport.public_addresses(addresses)


class _PinnedHTTPS(http.client.HTTPSConnection):
    def __init__(self, host, address, deadline):
        super().__init__(host, port=443, timeout=_remaining(deadline),
                         context=ssl.create_default_context())
        self.address = address
        self.deadline = deadline

    def connect(self):
        # Keep the original HTTPS name for Host, SNI and certificate verification.
        family, kind, protocol, _, sockaddr = self.address
        with socket.socket(family, kind, protocol) as raw:
            raw.settimeout(_remaining(self.deadline))
            raw.connect(sockaddr)
            raw.settimeout(_remaining(self.deadline))
            self.sock = self._context.wrap_socket(raw, server_hostname=self.host)


def _read_bounded_response(response, deadline):
    lengths = response.headers.get_all("Content-Length", [])
    transfer = response.getheader("Transfer-Encoding")
    if len(lengths) > 1 or (transfer is not None and (lengths or transfer.lower() != "chunked")):
        raise source_transport.TransportError("invalid_http_response")
    expected = None
    if lengths:
        field = lengths[0].strip()
        if not field.isascii() or not field.isdecimal():
            raise source_transport.TransportError("invalid_http_response")
        digits = field.lstrip("0") or "0"
        if len(digits) > len(str(MAX_FETCH_BYTES)) or int(digits) > MAX_FETCH_BYTES:
            raise source_transport.TransportError("response_too_large")
        expected = int(digits)
    body = bytearray()
    while True:
        _remaining(deadline)
        chunk = response.read1(min(65_536, MAX_FETCH_BYTES + 1 - len(body)))
        if not chunk:
            break
        body.extend(chunk)
        if len(body) > MAX_FETCH_BYTES:
            raise source_transport.TransportError("response_too_large")
    if expected is not None and expected != len(body):
        raise source_transport.TransportError("invalid_http_response")
    return bytes(body)


def _https_transport(request, *, _token=None):
    """Send one fixed request over verified TLS to an already validated public address."""
    _require(_token is _LIVE_DISPATCH_TOKEN, "direct_live_transport_forbidden")
    host = request["host"]
    if host not in ALLOWED_HOSTS or request["port"] != 443 or request["redirect"] is not False:
        raise Invalid("invalid_probe_strategy")
    deadline = time.monotonic() + TIMEOUT_SECONDS
    address = _resolve_public(host, deadline)[0]
    connection = _PinnedHTTPS(host, address, deadline)
    timer = None
    try:
        connection.connect()
        tls_socket = connection.sock

        def stop_io():
            # Header reads and chunk framing can each contain many small reads.
            # Keep the socket reference even if HTTPResponse takes ownership of it.
            try:
                tls_socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

        timer = threading.Timer(_remaining(deadline), stop_io)
        timer.daemon = True
        timer.start()
        connection.request(request["method"], request["path"], body=request["body"],
                           headers=request["headers"])
        with connection.getresponse() as response:
            headers = {key: response.getheader(key) for key in ("Location", "Content-Encoding")
                       if response.getheader(key) is not None}
            body = _read_bounded_response(response, deadline) if response.status == 200 else b""
            _remaining(deadline)
            return response.status, headers, body
    except (OSError, http.client.HTTPException):
        _remaining(deadline)
        raise
    finally:
        if timer is not None:
            timer.cancel()
        connection.close()


_REDIRECTS = {301, 302, 303, 307, 308}
_SEC_MAX_ROWS = 200
_SEC_COLUMNS = ("accessionNumber", "form", "acceptanceDateTime", "primaryDocument")
_COUNTS = ("total_items", "accepted_items", "duplicate_items", "conflicting_items",
           "rejected_items", "out_of_scope_items", "fresh_count", "stale_count")
_ROOT_TAGS = {"rss", "feed", "html", "rdf:RDF", "RDF", "channel", "other"}
_FORMAT_ERRORS = {"invalid_feed", "invalid_xml", "invalid_json", "invalid_encoding", "unsafe_xml", "invalid_body"}
_PARSE_ERRORS = _FORMAT_ERRORS | {"rejected_feed", "conflicting_feed", "empty_feed", "stale_items_only",
                                 "assessment_failed", "cninfo_null_announcements"}
_EXPLANATIONS = {
    "private_dns": "DNS returned an address outside the public network.",
    "empty_dns": "DNS returned no addresses.",
    "dns_error": "The official hostname could not be resolved.",
    "dns_timeout": "DNS resolution exceeded the time limit.",
    "timeout": "The official endpoint did not respond within the time limit.",
    "tls_error": "The verified TLS connection failed.",
    "connection_error": "The connection to the official endpoint failed.",
    "invalid_http_response": "The endpoint returned an invalid HTTP response.",
    "response_too_large": "The response exceeded the raw byte limit.",
    "gzip_too_large": "The expanded response exceeded the byte limit.",
    "invalid_gzip": "The response was not a complete single gzip stream.",
    "unsupported_encoding": "The endpoint used an unsupported content encoding.",
    "cninfo_null_announcements": "The disclosure query returned a null announcements field.",
    "stale_items_only": "Every accepted item was older than the freshness window.",
    "assessment_failed": "The news assessment did not verify fresh evidence.",
    "invalid_feed": "The document structure did not match the source format.",
    "invalid_xml": "The XML document was malformed.",
    "invalid_json": "The JSON document was malformed.",
    "invalid_encoding": "The source document had invalid text encoding.",
    "unsafe_xml": "The XML document contained a prohibited declaration.",
    "invalid_body": "The document was empty or exceeded the parser byte limit.",
    "rejected_feed": "The parser rejected the item records.",
    "conflicting_feed": "The feed contained conflicting item records.",
    "empty_feed": "The parser found no in-scope items.",
    "interrupted_or_in_progress": "Dispatch was reserved but its result was not recorded.",
}
_SENSITIVE = re.compile(r"https?://|[a-z]:[\\/]|/Users/|/home/|Cookie|Authorization|"
                        r"api_key|Bearer |<html|<\?xml|[\x00-\x1f\x7f]", re.IGNORECASE)


def _require(condition, code="invalid_observation"):
    if not condition:
        raise Invalid(code)


def _safe_strings(value):
    if isinstance(value, str):
        _require(not _SENSITIVE.search(value), "sensitive_receipt_string")
    elif type(value) is dict:
        for key, child in value.items():
            _require(type(key) is str)
            _safe_strings(key)
            _safe_strings(child)
    elif type(value) is list:
        for child in value:
            _safe_strings(child)


def pending(snapshot_id: str) -> dict:
    fingerprint(snapshot_id)
    return {
        "schema_version": 1, "package": PACKAGE, "operation_id": OPERATION_ID,
        "snapshot_id": snapshot_id, "status": "NOT_RUN",
        "per_source_max_attempts": PER_SOURCE_MAX_ATTEMPTS, "max_total_requests": MAX_TOTAL_REQUESTS,
        "total_requests_used": 0, "live_verified_count": 0, "abandoned_count": 0,
        "zero_raw_payloads_persisted": True, "zero_secrets_accessed": True,
        "live_verified_sources": [], "abandoned_sources": [], "sources": {},
    }


def _reserved_attempt(source_id, number, snapshot_id, captured_at, transport_mode):
    return {
        "attempt_number": number, "strategy_id": SOURCE_STRATEGIES[source_id][number - 1]["strategy_id"],
        "snapshot_id": snapshot_id, "captured_at": captured_at,
        "transport_mode": transport_mode,
        "outcome": "interrupted_or_in_progress", "failure_code": None, "failure_reason": None,
        "http_status": None, "redirect_target": None, "body_bytes": 0, "xml_root_tag": None,
        "parse_status": None, "news_status": None, "source_status": None,
        **dict.fromkeys(_COUNTS, 0),
    }


def _explanation(code, attempt):
    if code.startswith("http_redirect_"):
        target = {"same_host": "same host", "different_host": "different host",
                  "undetermined": "undetermined host"}[attempt["redirect_target"]]
        return f"HTTP {attempt['http_status']} redirect refused ({target})."
    if code.startswith("http_status_"):
        status = attempt["http_status"]
        if status == 403:
            return "The official endpoint denied access with HTTP 403."
        if status == 429:
            return "The official endpoint rate-limited the request with HTTP 429."
        return f"The official endpoint returned HTTP {status}."
    return _EXPLANATIONS[code]


def _failure_reason(code, attempt):
    reason = _explanation(code, attempt)
    if code in _PARSE_ERRORS:
        fields = ("parse_status", "body_bytes", "xml_root_tag", "accepted_items",
                  "rejected_items", "out_of_scope_items", "stale_count")
        hints = " ".join(f"{key}={attempt[key]}" for key in fields if attempt[key] is not None)
        reason = f"{reason} {hints}"
    return reason


def _failed(attempt, code):
    return dict(attempt, outcome="failed", failure_code=code, failure_reason=_failure_reason(code, attempt))


def _root_cause(attempts):
    # Group identical causes while retaining each of the five ordered strategy IDs.
    groups = {}
    for attempt in attempts:
        code = attempt["failure_code"]
        key = (code, _explanation(code, attempt))
        groups.setdefault(key, []).append(attempt["strategy_id"])
    return " ".join(f"{reason} Attempts ({code}): {', '.join(strategies)}."
                    for (code, reason), strategies in groups.items())


def _source_record(attempts):
    status, cause = "in_progress", None
    if attempts[-1]["outcome"] == "verified":
        status = "live_verified"
    elif len(attempts) == PER_SOURCE_MAX_ATTEMPTS and attempts[-1]["outcome"] == "failed":
        status, cause = "abandoned_after_5_attempts", _root_cause(attempts)
    return {"status": status, "attempts_used": len(attempts), "attempts": attempts,
            "abandoned_root_cause": cause}


def _summarize(snapshot_id, records):
    result = pending(snapshot_id)
    verified = [s for s in SOURCES if s in records and records[s]["status"] == "live_verified"]
    abandoned = [s for s in SOURCES if s in records and records[s]["status"] == "abandoned_after_5_attempts"]
    return dict(result, sources=records, status="COMPLETED" if len(verified + abandoned) == len(SOURCES)
                else "IN_PROGRESS", live_verified_sources=verified, abandoned_sources=abandoned,
                live_verified_count=len(verified), abandoned_count=len(abandoned),
                total_requests_used=sum(record["attempts_used"] for record in records.values()))


def _valid_attempt(source_id, number, attempt):
    empty = _reserved_attempt(source_id, number, None, None, None)
    exact(attempt, empty)
    integer(attempt["attempt_number"], number, number)
    _require(attempt["strategy_id"] == empty["strategy_id"])
    fingerprint(attempt["snapshot_id"])
    instant(attempt["captured_at"])
    _require(attempt["transport_mode"] in ("official_https", "offline_test"))
    status = attempt["http_status"]
    if status is not None:
        integer(status, 100, 599)
    body_bytes = integer(attempt["body_bytes"], 0, MAX_FETCH_BYTES)
    max_items = _SEC_MAX_ROWS if source_id == "sec_edgar" else news.MAX_ITEMS
    for key in _COUNTS:
        integer(attempt[key], 0, max_items)
    if source_id == "cninfo_disclosure":
        _require(attempt["out_of_scope_items"] == 0)
    dated_items = attempt["fresh_count"] + attempt["stale_count"]
    classified_items = sum(attempt[k] for k in ("accepted_items", "duplicate_items", "conflicting_items",
                                                "rejected_items", "out_of_scope_items"))
    parse = attempt["parse_status"]
    fmt = news.SOURCE_REGISTRY[source_id]["format"]
    root_tag = attempt["xml_root_tag"]
    _require(root_tag is None or (fmt == "rss" and type(root_tag) is str and root_tag in _ROOT_TAGS))
    if fmt == "rss" and parse in ("parsed", "empty_feed", "rejected_feed", "conflicting_feed"):
        _require(root_tag in (None, "rss"))
    if parse is None:
        _require(body_bytes == 0 and all(attempt[k] == 0 for k in _COUNTS) and root_tag is None)
        expected_statuses = (None, None)
    else:
        _require(status == 200 and type(parse) is str)
        if parse == "invalid_body":
            _require(source_id == "sec_edgar" or body_bytes == 0 or body_bytes > news.MAX_BODY_BYTES)
        else:
            body_limit = MAX_FETCH_BYTES if source_id == "sec_edgar" else news.MAX_BODY_BYTES
            _require(0 < body_bytes <= body_limit)

        if parse in _FORMAT_ERRORS:
            if parse in ("unsafe_xml", "invalid_xml"):
                _require(fmt == "rss")
            elif parse == "invalid_json":
                _require(fmt != "rss")
            _require(all(attempt[k] == 0 for k in _COUNTS))
            expected_statuses = ("BLOCK", "degraded")
        elif parse == "empty_feed":
            _require(attempt["out_of_scope_items"] == classified_items == attempt["total_items"]
                     and dated_items == 0)
            expected_statuses = ("PASS", "PASS")
        elif parse == "rejected_feed":
            _require(attempt["accepted_items"] == attempt["duplicate_items"] == attempt["conflicting_items"] == 0
                     and attempt["rejected_items"] > 0 and dated_items == 0
                     and classified_items == attempt["total_items"])
            expected_statuses = ("BLOCK", "degraded")
        elif parse == "conflicting_feed":
            _require(attempt["accepted_items"] == 0 and attempt["conflicting_items"] > 0 and dated_items == 0
                     and classified_items <= attempt["total_items"])
            expected_statuses = ("BLOCK", "BLOCK")
        else:
            _require(parse == "parsed" and dated_items == attempt["accepted_items"] > 0
                     and attempt["conflicting_items"] == 0 and classified_items == attempt["total_items"])
            if attempt["fresh_count"] > 0 or attempt["rejected_items"] == 0:
                expected_statuses = ("PASS", "PASS")
            else:
                expected_statuses = ("BLOCK", "degraded")
    _require((attempt["news_status"], attempt["source_status"]) == expected_statuses)
    if status in _REDIRECTS:
        _require(attempt["redirect_target"] in ("same_host", "different_host", "undetermined"))
    else:
        _require(attempt["redirect_target"] is None)
    outcome, code = attempt["outcome"], attempt["failure_code"]
    if outcome == "interrupted_or_in_progress":
        _require(attempt == dict(empty, snapshot_id=attempt["snapshot_id"], captured_at=attempt["captured_at"],
                                 transport_mode=attempt["transport_mode"]))
    elif outcome == "verified":
        _require(parse == "parsed" and attempt["fresh_count"] > 0
                 and code is None and attempt["failure_reason"] is None)
    else:
        _require(outcome == "failed" and type(code) is str)
        if parse == "parsed":
            _require(attempt["fresh_count"] == 0 and code == "stale_items_only")
        elif parse is not None:
            _require(code == parse or (source_id == "cninfo_disclosure" and parse == "invalid_feed"
                                       and code == "cninfo_null_announcements"))
        elif status is None:
            _require(code in _EXPLANATIONS and code not in _PARSE_ERRORS)
        elif status == 200:
            _require(code in ("response_too_large", "invalid_gzip", "gzip_too_large", "unsupported_encoding"))
        else:
            prefix = "http_redirect_" if status in _REDIRECTS else "http_status_"
            _require(code == prefix + str(status))
        _require(attempt["failure_reason"] == _failure_reason(code, attempt))


def validate_observation(value: dict, snapshot_id: str, *, terminal: bool = False,
                         allow_offline_test: bool = False) -> dict:
    template = pending(snapshot_id)
    exact(value, template)
    fingerprint(value["snapshot_id"])
    _safe_strings(value)
    for key, initial in template.items():
        _require(type(value[key]) is type(initial))
        if key not in ("status", "total_requests_used", "live_verified_count", "abandoned_count",
                       "live_verified_sources", "abandoned_sources", "sources"):
            _require(value[key] == initial)
    if value["status"] == "NOT_RUN":
        _require(not terminal and value == template)
        return value
    records = value["sources"]
    _require(records.keys() <= set(SOURCES))
    transport_modes = set()
    for source, record in records.items():
        exact(record, ("status", "attempts_used", "attempts", "abandoned_root_cause"))
        count = integer(record["attempts_used"], 1, PER_SOURCE_MAX_ATTEMPTS)
        attempts = record["attempts"]
        _require(type(attempts) is list and len(attempts) == count)
        for number, attempt in enumerate(attempts, 1):
            _valid_attempt(source, number, attempt)
            _require(allow_offline_test is True or attempt["transport_mode"] == "official_https",
                     "offline_test_attempt_not_allowed_for_release")
            transport_modes.add(attempt["transport_mode"])
            _require(number == count or attempt["outcome"] == "failed")
        _require(record == _source_record(attempts))
    _require(len(transport_modes) <= 1)
    _require(value == _summarize(snapshot_id, records))
    _require(not terminal or value["status"] == "COMPLETED")
    return value


def _invalid_constant(_):
    raise ValueError("invalid_json")


def _json_document(body):
    try:
        return json.loads(body.decode("utf-8"), parse_constant=_invalid_constant)
    except UnicodeDecodeError:
        raise Invalid("invalid_encoding") from None
    except (ValueError, RecursionError):
        raise Invalid("invalid_json") from None


def _project_sec_submissions(body, max_rows=_SEC_MAX_ROWS):
    """Keep an aligned prefix of the original filing columns within the offline parser's limit."""
    _require(type(body) is bytes and 0 < len(body) <= MAX_FETCH_BYTES, "invalid_body")
    integer(max_rows, 1, news.MAX_ITEMS)
    data = _json_document(body)
    _require(type(data) is dict and type(data.get("filings")) is dict, "invalid_feed")
    recent = data["filings"].get("recent")
    _require(type(recent) is dict and all(type(recent.get(k)) is list for k in _SEC_COLUMNS),
             "invalid_feed")
    _require(len({len(recent[k]) for k in _SEC_COLUMNS}) == 1, "invalid_feed")
    _require(type(data.get("cik")) is str and type(data.get("name")) is str, "invalid_feed")

    def encode(count):
        projection = {"cik": data["cik"], "name": data["name"],
                      "filings": {"recent": {k: recent[k][:count] for k in _SEC_COLUMNS}}}
        try:
            return json.dumps(projection, ensure_ascii=False, separators=(",", ":"),
                              allow_nan=False).encode("utf-8")
        except (ValueError, RecursionError):
            raise Invalid("invalid_feed") from None

    count = min(max_rows, len(recent["form"]))
    projected = encode(count)
    if len(projected) < news.MAX_BODY_BYTES:
        return projected
    # Retain the largest complete prefix. A nonempty filing list cannot shrink to an empty feed.
    low, high = 1, count - 1
    best = None
    while low <= high:
        mid = (low + high) // 2
        projected = encode(mid)
        if len(projected) < news.MAX_BODY_BYTES:
            best, low = projected, mid + 1
        else:
            high = mid - 1
    _require(best is not None, "invalid_body")
    return best


def _root_hint(body):
    # Recognize only structural tag names. Untrusted element names never enter the journal.
    match = re.match(rb'(?:\xef\xbb\xbf)?\s*(?:<\?xml[^?]*\?>\s*)?<([A-Za-z0-9_:-]{1,32})(?=[\s/>])',
                     body[:1024])
    if match is None:
        return None
    tag = match[1].decode("ascii")
    return tag if tag in _ROOT_TAGS else "other"


def _assess(source_id, body, attempt):
    captured_at = attempt["captured_at"]
    options = {"retrieved_at": captured_at, "run_mode": "live_observation"}
    attempt["body_bytes"] = len(body)
    special_code = None
    try:
        if source_id == "sec_edgar":
            diag, items = news.parse_sec_edgar_submissions(_project_sec_submissions(body), **options)
        elif source_id == "cninfo_disclosure":
            if 0 < len(body) <= news.MAX_BODY_BYTES:
                try:
                    data = _json_document(body)
                except Invalid:
                    data = None
                if type(data) is dict and "announcements" in data and data["announcements"] is None:
                    special_code = "cninfo_null_announcements"
                    raise Invalid("invalid_feed")
            diag, items = news.parse_cninfo_announcements(body, **options)
        else:
            attempt["xml_root_tag"] = _root_hint(body)
            diag, items = news.parse_source_rss(source_id, body, **options)
    except (ValueError, RecursionError) as error:
        code = str(error) if isinstance(error, Invalid) and str(error) in _PARSE_ERRORS else "invalid_feed"
        diag = news.SourceParseDiagnostic(source_id, code, **options)
        items = ()
    assessment = news.evaluate_multi_source_news(
        captured_at, items=items, diagnostics=(diag,), run_mode="live_observation",
        max_age_seconds=FRESHNESS_SECONDS, required_sources=(source_id,))
    source = assessment["source_statuses"][source_id]
    for key in _COUNTS:
        attempt[key] = source[key] if key in ("fresh_count", "stale_count") else getattr(diag, key)
    attempt.update(parse_status=diag.status, news_status=assessment["news_status"], source_status=source["status"])
    if (diag.status == "parsed" and diag.accepted_items > 0 and source["fresh_count"] > 0
            and assessment["news_status"] == source["status"] == "PASS"):
        return dict(attempt, outcome="verified")
    if diag.accepted_items and diag.accepted_items == source["stale_count"] and not source["fresh_count"]:
        return _failed(attempt, "stale_items_only")
    return _failed(attempt, special_code or (diag.status if diag.status != "parsed" else "assessment_failed"))


def _redirect_target(location, host):
    if not location:
        return "undetermined"
    try:
        target = urlsplit(location)
        if target.hostname:
            return "same_host" if target.hostname == host else "different_host"
        if not target.scheme and not target.netloc:
            return "same_host"
    except ValueError:
        pass
    return "undetermined"


def _decompress(body, encoding):
    if encoding == "identity":
        return body
    if encoding != "gzip":
        raise source_transport.TransportError("unsupported_encoding")
    decoder = zlib.decompressobj(16 + zlib.MAX_WBITS)
    try:
        expanded = decoder.decompress(body, max_length=MAX_FETCH_BYTES + 1)
    except zlib.error:
        raise source_transport.TransportError("invalid_gzip") from None
    if len(expanded) > MAX_FETCH_BYTES:
        raise source_transport.TransportError("gzip_too_large")
    if not decoder.eof or decoder.unused_data or decoder.unconsumed_tail:
        raise source_transport.TransportError("invalid_gzip")
    return expanded


def _dispatch(request, reserved, send):
    attempt = reserved.copy()
    try:
        status, headers, body = send(request)
        if (type(status) is not int or not 100 <= status <= 599 or type(headers) is not dict
                or type(body) is not bytes or any(type(k) is not str or type(v) is not str
                                                  for k, v in headers.items())):
            raise source_transport.TransportError("invalid_http_response")
        headers = {k.lower(): v for k, v in headers.items()}
        attempt["http_status"] = status
        if status in _REDIRECTS:
            attempt["redirect_target"] = _redirect_target(headers.get("location"), request["host"])
            return _failed(attempt, f"http_redirect_{status}")
        if status != 200:
            return _failed(attempt, f"http_status_{status}")
        if len(body) > MAX_FETCH_BYTES:
            return _failed(attempt, "response_too_large")
        body = _decompress(body, headers.get("content-encoding", "identity").lower().strip())
    except source_transport.TransportError as error:
        code = str(error)
        allowed = {"private_dns", "empty_dns", "dns_timeout", "response_too_large",
                   "invalid_http_response", "invalid_gzip", "gzip_too_large", "unsupported_encoding"}
        return _failed(attempt, code if code in allowed else "connection_error")
    except TimeoutError:
        return _failed(attempt, "timeout")
    except ssl.SSLError:
        return _failed(attempt, "tls_error")
    except socket.gaierror:
        return _failed(attempt, "dns_error")
    except http.client.HTTPException:
        return _failed(attempt, "invalid_http_response")
    except OSError:
        return _failed(attempt, "connection_error")
    return _assess(request["source_id"], body, attempt)


def _unique_fields(pairs):
    obj = dict(pairs)
    _require(len(obj) == len(pairs), "invalid_attempt_journal")
    return obj


@contextmanager
def _journal_lock(path):
    # The lock inode stays put while the JSON inode is atomically replaced.
    # Both OS locks are released by the kernel on process death.
    with store.external_path(path).open("a+b") as lock:
        lock.seek(0)
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise Invalid("journal_busy") from None
        yield lock


def default_journal_path():
    directory = Path.home() / ".local" / "share" / "a-share-market-intelligence"
    return store.external_path(directory / f"{OPERATION_ID}.journal.json")


class AttemptJournal:
    """Single-writer accounting across processes, retries, crashes, and approved snapshot changes."""

    @staticmethod
    def default_path():
        return default_journal_path()

    def __init__(self, journal_path=None):
        operation_path = self.default_path()
        self.path = operation_path if journal_path is None else store.external_path(journal_path)
        self.is_operation_journal = self.path == operation_path
        self.lock_path = store.external_path(self.path.with_name(self.path.name + ".lock"))

    @contextmanager
    def _session(self, snapshot_id, transport_mode=None):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with _journal_lock(self.lock_path) as lock:
            path = store.external_path(self.path)
            if path.exists():
                with path.open("rb") as stream:
                    raw = stream.read(262_145)
                try:
                    _require(0 < len(raw) <= 262_144)
                    previous = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_fields)
                    _require(type(previous) is dict and "snapshot_id" in previous)
                    validate_observation(previous, previous["snapshot_id"],
                                         allow_offline_test=not self.is_operation_journal)
                    _require(previous["total_requests_used"] > 0)
                except (ValueError, RecursionError):
                    raise Invalid("invalid_attempt_journal") from None
                records = previous["sources"]
                first = next(iter(records.values()))["attempts"][0]
                _require(transport_mode is None or first["transport_mode"] == transport_mode,
                         "journal_transport_mode_mismatch")
            else:
                # A surviving marker distinguishes first use from loss of a used journal.
                _require(not lock.read(1), "missing_attempt_journal")
                records = {}
            for source, record in records.items():
                attempts = record["attempts"]
                if attempts[-1]["outcome"] == "interrupted_or_in_progress":
                    attempts[-1] = _failed(attempts[-1], "interrupted_or_in_progress")
                    records[source] = _source_record(attempts)
                    self._write(records, snapshot_id, lock)
            yield records, lock

    def _write(self, records, snapshot_id, lock):
        observation = validate_observation(_summarize(snapshot_id, records), snapshot_id,
                                           allow_offline_test=not self.is_operation_journal)
        data = json.dumps(observation, separators=(",", ":"), allow_nan=False).encode("utf-8")
        lock.seek(0)
        if not lock.read(1):
            lock.write(b"1")
            lock.flush()
            os.fsync(lock.fileno())
        target = store.external_path(self.path)
        fd, name = tempfile.mkstemp(dir=target.parent, prefix=target.name + ".", suffix=".tmp")
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(name, target)
            if os.name != "nt":
                directory = os.open(target.parent, os.O_RDONLY)
                try:
                    os.fsync(directory)
                finally:
                    os.close(directory)
        finally:
            Path(name).unlink(missing_ok=True)

    def _reserve(self, records, lock, source_id, snapshot_id, captured_at, transport_mode):
        record = records.get(source_id, {})
        attempts = record.get("attempts", [])
        total = sum(row["attempts_used"] for row in records.values())
        if len(attempts) >= PER_SOURCE_MAX_ATTEMPTS or total >= MAX_TOTAL_REQUESTS:
            raise Invalid("source_attempt_budget_exhausted")
        _require(record.get("status") != "live_verified", "source_already_verified")
        attempt = _reserved_attempt(source_id, len(attempts) + 1, snapshot_id, captured_at, transport_mode)
        records[source_id] = _source_record([*attempts, attempt])
        self._write(records, snapshot_id, lock)
        return attempt

    def reserve(self, source_id, *, snapshot_id, captured_at):
        """Reserve an offline test attempt. A later run accounts for it as interrupted."""
        _require(not self.is_operation_journal, "standalone_reserve_forbidden_for_operation_journal")
        _require(source_id in SOURCES, "invalid_probe_source")
        fingerprint(snapshot_id)
        instant(captured_at)
        with self._session(snapshot_id, "offline_test") as (records, lock):
            return self._reserve(records, lock, source_id, snapshot_id, captured_at, "offline_test")


def _check_live_environment():
    _require("CI" not in os.environ and "GITHUB_ACTIONS" not in os.environ, "ci_runtime_forbidden")
    # create_default_context honors this setting by writing TLS session secrets.
    _require("SSLKEYLOGFILE" not in os.environ, "tls_key_logging_forbidden")


def _verify_live_preprobe(snapshot_id: str):
    path = store.CHECKOUT / "tools" / "governance_p4livenews.py"
    # The cache prefix is a regular file, so even a stale .pyc cannot be loaded.
    # Serialize changes to the interpreter-wide cache settings across live calls.
    with _PREPROBE_IMPORT_LOCK:
        prefix, dont_write = sys.pycache_prefix, sys.dont_write_bytecode
        try:
            sys.pycache_prefix, sys.dont_write_bytecode = str(path), True
            spec = importlib.util.spec_from_file_location("_p4livenews_live_preprobe", path)
            gov_mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(gov_mod)
            approval = gov_mod.preprobe(store.CHECKOUT)
        except Exception:
            raise Invalid("missing_snapshot_authorization") from None
        finally:
            sys.pycache_prefix, sys.dont_write_bytecode = prefix, dont_write
    _require(type(approval) is str and approval == snapshot_id, "missing_snapshot_authorization")


def run_live_probe(authorize_fn=None, *, snapshot_id: str, journal_path=None,
                   max_attempts_per_source_this_run: int = 5, sources=SOURCES,
                   transport=None, clock=None, allow_network: bool = False) -> dict:
    """Check checkout governance before opening the live journal and before each live reservation.

    Offline tests can inject a callable taking one request dict and returning (status, headers, bytes).
    """
    _require(transport is not _https_transport, "live_transport_must_not_be_injected")
    fingerprint(snapshot_id)
    if transport is None:
        _check_live_environment()
        _require(allow_network is True, "network_opt_in_required")
        _require(journal_path is None, "custom_journal_forbidden_for_live_transport")
        _require(clock is None, "custom_clock_forbidden_for_live_transport")
        _require(authorize_fn is None, "custom_authorizer_forbidden_for_live_transport")
    integer(max_attempts_per_source_this_run, 1, PER_SOURCE_MAX_ATTEMPTS)
    try:
        selected = tuple(sources)
    except TypeError:
        raise Invalid("invalid_probe_sources") from None
    _require(all(type(s) is str and s in SOURCES for s in selected), "invalid_probe_sources")
    selected = tuple(dict.fromkeys(selected))
    if transport is not None:
        _require(callable(authorize_fn), "missing_probe_authorization")
    send = transport if transport is not None else (
        lambda request: _https_transport(request, _token=_LIVE_DISPATCH_TOKEN)
    )
    now = utc_now if clock is None else clock
    _require(callable(send) and callable(now), "invalid_probe_parameters")
    mode = "official_https" if transport is None else "offline_test"
    if transport is None:
        _verify_live_preprobe(snapshot_id)
        journal = AttemptJournal()
    else:
        journal = AttemptJournal(journal_path)
        _require(not journal.is_operation_journal, "offline_transport_requires_test_journal")
    # Keep the lock across I/O: only an abandoned reservation can be recovered by another process.
    with journal._session(snapshot_id, mode) as (records, lock):
        for source in selected:
            for _ in range(max_attempts_per_source_this_run):
                record = records.get(source, {})
                if record.get("status") in ("live_verified", "abandoned_after_5_attempts"):
                    break
                moment = now()
                captured_at = stamp(moment)
                request = _request_for(source, record.get("attempts_used", 0) + 1, moment)
                if transport is None:
                    _check_live_environment()
                    _verify_live_preprobe(snapshot_id)
                else:
                    approval = authorize_fn()
                    _require(type(approval) is str and approval == snapshot_id, "missing_snapshot_authorization")
                attempt = journal._reserve(records, lock, source, snapshot_id, captured_at, mode)
                settled = _dispatch(request, attempt, send)
                attempts = records[source]["attempts"]
                attempts[-1] = settled
                records[source] = _source_record(attempts)
                journal._write(records, snapshot_id, lock)
        return validate_observation(_summarize(snapshot_id, records), snapshot_id,
                                    allow_offline_test=transport is not None)
