"""V2 post-close live collector, strict-TLS 3-table bundle builder, and one-shot runner."""

from __future__ import annotations

import argparse
from datetime import date, datetime, time as dt_time, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import socket
import ssl
import sys
import tempfile
import threading
import time
from typing import Any, Callable, Mapping, Sequence
from urllib.parse import quote, urlsplit
import zlib

from . import daily_live, data369_daily, v2_daily
from .models import Invalid, digest, instant, stamp, text, utc_now
from .multi_source_fetch import _remaining, _resolve_public
from .sources import TransportError
from .store import external_path
from .v2_brief_guard import DEDICATED_SOURCE_NAMES, DUAL_USE_INSTITUTIONS
from .v2_contracts import (
    V2Contract,
    V2Taxonomy,
    load_v2_contract,
    load_v2_taxonomy,
    resolve_sector_code,
)
from .v2_event_ingest import NormalizedEventCandidate
from .v2_event_store import TradingCalendar
from .v2_market_ingest import AMOUNT_UNIT_FACTORS, decimal_to_str, parse_market_json
from .v2_outbound import (
    ALL_OUTBOUND_FIELDS,
    POLICY_PURPOSE,
    LicenseRule,
    V2OutboundPolicy,
    load_outbound_policy,
)
from .v2_source_adapters import (
    NEW_NEWS_SOURCES,
    build_endpoint_request,
    parse_eastmoney_fast_news,
    parse_sina_7x24_finance,
    parse_wallstreetcn_lives,
)

MAX_COLLECT_BODY_BYTES = 4 * 1024 * 1024
MAX_JSON_DEPTH = 48
TIMEOUT_SECONDS = 20
BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)

COLLECT_SOURCE_ID = "v2_daily_market_bundle"
COLLECT_SOURCE_LICENSE = "v2_public_market_bundle"
UPSTREAM_MARKET_LICENSES = (
    "data369_archive_api",
    "sse_szse_public_stats",
    "swsresearch_public_web",
)

ALLOWED_COLLECT_HOSTS = frozenset(
    {
        "api.369.top",
        "www.swsresearch.com",
        "query.sse.com.cn",
        "www.szse.cn",
        "zhibo.sina.com.cn",
        "np-weblist.eastmoney.com",
        "api-one-wscn.awtmt.com",
    }
)

_CI_ENV_VARS = (
    "CI",
    "GITHUB_ACTIONS",
    "GITLAB_CI",
    "BUILDKITE",
    "JENKINS_URL",
    "TF_BUILD",
)

_LIVE_COLLECT_TOKEN = object()
_ZERO = Decimal("0")
_ONE = Decimal("1")
_HUNDRED = Decimal("100")
_MILLION = Decimal("1000000")
_HUNDRED_MILLION = Decimal("100000000")
_MIN_CROSS_RATIO = Decimal("0.85")
_MAX_CROSS_RATIO = Decimal("1.25")
_DEFAULT_MIN_NEWS_SOURCES = 2
_ALL_BENCHMARKS = ("000001.SH", "399001.SZ", "399006.SZ")

_SWS_HISTORY_PATH_PREFIX = "/institute-sw/api/index_publish/history/"
_SWS_SW_INDEX_PATH = "/institute-sw/api/index_publish/sw_index/?page=1&page_size=5"
_SWS_CURRENT_PATH = (
    "/institute-sw/api/index_publish/current/?page=1&page_size=50&indextype="
    + quote("一级行业")
)

_EXTRA_WIRE_OUTLETS = (
    "界面新闻",
    "每日经济新闻",
    "每经AI快讯",
    "中证报",
    "上证报",
    "澎湃新闻",
    "证券日报",
    "中国基金报",
    "智通财经",
    "21世纪经济报道",
    "经济参考报",
)
_ALL_WIRE_NAMES = tuple(
    sorted(set((*DEDICATED_SOURCE_NAMES, *_EXTRA_WIRE_OUTLETS)), key=len, reverse=True)
)
_WIRE_NAME_ALT = "|".join(
    rf"\b{re.escape(n)}\b" if re.fullmatch(r"[A-Za-z0-9 ]+", n) else re.escape(n)
    for n in _ALL_WIRE_NAMES
)
_DUAL_INST_ALT = "|".join(
    rf"\b{re.escape(n)}\b" if re.fullmatch(r"[A-Za-z ]+", n) else re.escape(n)
    for n in sorted(DUAL_USE_INSTITUTIONS, key=len, reverse=True)
)

_LEAD_BRACKET_WIRE_RE = re.compile(
    rf"^(?:【[^】\n]{{0,24}}(?:{_WIRE_NAME_ALT})[^】\n]{{0,24}}】\s*)+"
)
_LEAD_PLAIN_WIRE_RE = re.compile(
    rf"^(?:(?:{_WIRE_NAME_ALT})(?:\d{{1,2}}月\d{{1,2}}日)?(?:电|讯|报道|消息|快讯)?\s*[:：，,、\-—]?\s*)+"
)
_PAREN_WIRE_RE = re.compile(
    rf"[（(]\s*(?:据|来自|引自|源自|援引|转自|来源[:：]?|出处[:：]?|报道[:：]?)?\s*(?:{_WIRE_NAME_ALT})[^）)]{{0,16}}[）)]"
)
_INLINE_WIRE_RE = re.compile(
    rf"(?:据|来自|引自|源自|援引|转自|来源[:：]|出处[:：])?\s*(?:{_WIRE_NAME_ALT})(?:\s*\d{{1,2}}月\d{{1,2}}日)?(?:电|讯|报道|消息|快讯)?",
    re.IGNORECASE,
)
_LABEL_ATTR_RE = re.compile(r"(?:来源|消息源|信息源|数据来源|出处|报道来源|资料来源)\s*[:：]\s*\S+")
_DUAL_PAREN_ATTR_RE = re.compile(
    rf"[（(]\s*(?:据|来自|引自|源自|援引|来源[:：]?|出处[:：]?|报道[:：]?)?\s*(?:{_DUAL_INST_ALT})\s*(?:官网|官方网站|网站|公告|报道|快讯|新闻|消息|电)?\s*[）)]"
)
_DUAL_ATTR_PREFIX_RE = re.compile(
    rf"(?:据|来自|引自|源自|援引|转自)\s*(?=({_DUAL_INST_ALT}))"
)
_DUAL_OUTLET_SUFFIX_RE = re.compile(
    rf"({_DUAL_INST_ALT})\s*(?:官网|官方网站|网站|新闻页|新闻网|快讯频道|RSS|Feed|API|接口|披露网站|资讯平台)",
    re.IGNORECASE,
)
_BENCHMARK_KEEP_RE = re.compile(r"\b(?:000001\.SH|399001\.SZ|399006\.SZ)\b", re.IGNORECASE)
_URL_STRIP_RE = re.compile(
    r"(?:https?://\S+|\bwww\.[A-Za-z0-9.-]+(?:/\S*)?)",
    re.IGNORECASE,
)
_BARE_DOMAIN_STRIP_RE = re.compile(
    r"(?<![A-Za-z0-9_.-])[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.(?:com|cn|net|org|gov|edu|io|top|hk|us|info|biz|tv|cc|news|co)(?:/[^\s，。、；：！？」】)）]*)?(?![A-Za-z0-9_-]|\.[A-Za-z0-9_-])",
    re.IGNORECASE,
)
_FOOTNOTE_STRIP_RE = re.compile(r"\[\^[^\]]+\]|\[[0-9]{1,3}\]")


def default_v2_data_dir() -> Path:
    """Return isolated local V2 external storage path without touching V1 artifacts."""
    return Path.home() / ".local" / "share" / "a-share-market-intelligence" / "v2"


def _default_calendar_days() -> list[str]:
    """Generate explicit 2026-11-01..2027-03-31 A-share calendar excluding weekends and known holidays."""
    known_holidays = {
        "2027-01-01",  # New Year's Day
    }
    cur = date(2026, 11, 1)
    end = date(2027, 3, 31)
    days: list[str] = []
    while cur <= end:
        iso = cur.isoformat()
        if cur.weekday() < 5 and iso not in known_holidays:
            days.append(iso)
        cur += timedelta(days=1)
    return days


def default_outbound_policy_dict(*, allow_external_model_input: bool = False) -> dict[str, Any]:
    """Return 4D outbound policy (fail-closed by default; only authorized when explicitly requested)."""
    licenses = (
        COLLECT_SOURCE_LICENSE,
        *UPSTREAM_MARKET_LICENSES,
        "personal_local_table",
        "sina_finance_public_feed",
        "eastmoney_fastnews_public_feed",
        "wallstreetcn_public_feed",
    )
    fields = sorted(ALL_OUTBOUND_FIELDS)
    return {
        "schema_version": 1,
        "purpose": POLICY_PURPOSE,
        "recipient": "deepseek_api",
        "licenses": {
            lic: {
                "allow_external_model_input": bool(allow_external_model_input),
                "allowed_roles": ["role1_analyst_llm", "role2_risk_reviewer_llm"],
                "allowed_fields": fields,
            }
            for lic in licenses
        },
    }


def intersect_bundle_outbound_policy(
    policy: str | Path | dict[str, Any] | V2OutboundPolicy,
    upstream_licenses: Sequence[str] = (),
) -> V2OutboundPolicy:
    """Intersect COLLECT_SOURCE_LICENSE with all constituent upstream licenses (fail-closed if any denied)."""
    pol = policy if isinstance(policy, V2OutboundPolicy) else load_outbound_policy(policy)
    effective_upstream = tuple(dict.fromkeys((*UPSTREAM_MARKET_LICENSES, *upstream_licenses)))
    rules = dict(pol.licenses)
    bundle_rule = rules.get(COLLECT_SOURCE_LICENSE)

    all_ok = bundle_rule is not None and bundle_rule.allow_external_model_input
    roles_acc = set(bundle_rule.allowed_roles) if bundle_rule is not None else set()
    fields_acc = set(bundle_rule.allowed_fields) if bundle_rule is not None else set()
    for lic in effective_upstream:
        r = rules.get(lic)
        if r is None or not r.allow_external_model_input:
            all_ok = False
            roles_acc = set()
            fields_acc = set()
            break
        roles_acc &= set(r.allowed_roles)
        fields_acc &= set(r.allowed_fields)

    if bundle_rule is not None or all_ok:
        rules[COLLECT_SOURCE_LICENSE] = LicenseRule(
            source_license=COLLECT_SOURCE_LICENSE,
            recipient=pol.recipient,
            purpose=pol.purpose,
            allow_external_model_input=bool(all_ok and roles_acc and fields_acc),
            allowed_roles=frozenset(roles_acc),
            allowed_fields=frozenset(fields_acc),
        )
    return V2OutboundPolicy(
        schema_version=pol.schema_version,
        purpose=pol.purpose,
        recipient=pol.recipient,
        policy_digest=pol.policy_digest,
        licenses=rules,
    )


def _atomic_write_json_pair(items: Sequence[tuple[Path, Any]]) -> list[Path]:
    """Write and replace multiple JSON files together; roll back already-replaced targets on failure."""
    staged: list[tuple[Path, Path, str, bytes | None]] = []
    replaced: list[tuple[Path, bytes | None]] = []
    try:
        for raw_path, payload in items:
            checked = external_path(raw_path)
            checked.parent.mkdir(parents=True, exist_ok=True)
            prev_bytes = checked.read_bytes() if checked.is_file() else None
            raw = (json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8")
            expected_sha = hashlib.sha256(raw).hexdigest()
            fd, tmp_name = tempfile.mkstemp(prefix=".v2c_", suffix=".tmp", dir=str(checked.parent))
            tmp_path = Path(tmp_name)
            try:
                with os.fdopen(fd, "wb") as handle:
                    handle.write(raw)
                    handle.flush()
                    os.fsync(handle.fileno())
            except Exception:
                tmp_path.unlink(missing_ok=True)
                raise
            staged.append((checked, tmp_path, expected_sha, prev_bytes))

        for checked, tmp_path, expected_sha, prev_bytes in staged:
            os.replace(tmp_path, checked)
            replaced.append((checked, prev_bytes))
            if hashlib.sha256(checked.read_bytes()).hexdigest() != expected_sha:
                raise Invalid("collector_atomic_write_hash_mismatch")
    except Exception:
        for _, tmp_path, _, _ in staged:
            tmp_path.unlink(missing_ok=True)
        for checked, prev_bytes in reversed(replaced):
            if prev_bytes is None:
                checked.unlink(missing_ok=True)
            else:
                fd_rb, tmp_rb = tempfile.mkstemp(prefix=".v2rb_", suffix=".tmp", dir=str(checked.parent))
                try:
                    with os.fdopen(fd_rb, "wb") as h_rb:
                        h_rb.write(prev_bytes)
                        h_rb.flush()
                        os.fsync(h_rb.fileno())
                    os.replace(tmp_rb, checked)
                except Exception:
                    Path(tmp_rb).unlink(missing_ok=True)
        raise
    return [checked for checked, _, _, _ in staged]


def _atomic_write_json(path: Path, payload: Any) -> Path:
    return _atomic_write_json_pair([(path, payload)])[0]


def _external_dir_path(data_dir: str | Path) -> Path:
    """Validate an external V2 directory using store.external_path checks without requiring a file."""
    raw = Path(data_dir)
    if not raw.is_absolute():
        raise Invalid("absolute external store path required")
    if raw.exists() and not raw.is_dir():
        raise Invalid("v2_data_dir_must_be_directory")
    probe = external_path(raw / ".v2_dir_probe")
    return probe.parent


def ensure_v2_workspace(
    data_dir: str | Path,
    *,
    authorize_outbound: bool = False,
) -> dict[str, Path]:
    """Initialize isolated V2 external workspace files without overwriting existing config or touching V1."""
    root = _external_dir_path(data_dir)
    if any(
        part.lower().startswith(("p4firstdata", "p4livenews")) or part.lower() == "daily_briefs"
        for part in root.parts
    ):
        raise Invalid("protected_v1_path_forbidden")
    v1_markers = ("daily_briefs", "gemini_brief_budget.sqlite3", "p4firstdata_indices.sqlite3")
    if any((root / name).exists() for name in v1_markers):
        raise Invalid("v2_workspace_must_not_overlap_v1_root")

    root.mkdir(parents=True, exist_ok=True)
    inputs_dir = root / "inputs"
    inputs_dir.mkdir(parents=True, exist_ok=True)
    briefs_dir = root / "briefs"
    briefs_dir.mkdir(parents=True, exist_ok=True)

    cal_path = root / "calendar.json"
    if not cal_path.exists():
        cal_payload = {
            "start_date": "2026-11-01",
            "end_date": "2027-03-31",
            "trading_days": _default_calendar_days(),
        }
        _atomic_write_json(cal_path, cal_payload)
    else:
        TradingCalendar.from_json(cal_path)

    policy_path = root / "outbound_policy.json"
    if not policy_path.exists():
        _atomic_write_json(
            policy_path,
            default_outbound_policy_dict(allow_external_model_input=authorize_outbound),
        )
    else:
        load_outbound_policy(policy_path)

    return {
        "data_dir": root,
        "inputs_dir": inputs_dir,
        "briefs_dir": briefs_dir,
        "calendar": cal_path,
        "policy": policy_path,
        "market_db": root / "v2_market.sqlite3",
        "event_db": root / "v2_events.sqlite3",
        "budget_db": root / "v2_budget.sqlite3",
    }


def _read_windows_user_env(var_name: str) -> str | None:
    if os.name != "nt":
        return None
    try:
        import winreg

        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, "Environment") as key:
            value, _ = winreg.QueryValueEx(key, var_name)
        return str(value) if value is not None else None
    except OSError:
        return None


def resolve_runtime_secrets(*, require_369: bool = True, require_deepseek: bool = False) -> dict[str, str]:
    """Resolve runtime credentials into current process env only; never persist or log secrets."""
    resolved: dict[str, str] = {}

    k369 = os.environ.get("DATA369_API_KEY", "").strip()
    if not k369:
        reg_369 = _read_windows_user_env("DATA369_API_KEY")
        if reg_369:
            k369 = reg_369.strip()
            if k369:
                os.environ["DATA369_API_KEY"] = k369
    if k369:
        if not k369.isascii() or not all(32 < ord(c) < 127 for c in k369):
            raise Invalid("invalid_data369_api_key")
        resolved["DATA369_API_KEY"] = k369
    elif require_369:
        raise Invalid("missing_data369_api_key")

    ds_key = os.environ.get("DEEPSEEK_API_KEY", "").strip()
    if not ds_key:
        alt_ds = os.environ.get("deepseek api key", "").strip()
        if not alt_ds:
            reg_ds = _read_windows_user_env("deepseek api key") or _read_windows_user_env("DEEPSEEK_API_KEY")
            if reg_ds:
                alt_ds = reg_ds.strip()
        if alt_ds:
            ds_key = alt_ds
            os.environ["DEEPSEEK_API_KEY"] = ds_key
    if ds_key:
        if not ds_key.isascii() or not all(32 < ord(c) < 127 for c in ds_key):
            raise Invalid("invalid_deepseek_api_key")
        resolved["DEEPSEEK_API_KEY"] = ds_key
    elif require_deepseek:
        raise Invalid("missing_deepseek_api_key")

    return resolved


def _check_collect_environment() -> None:
    daily_live._check_live_environment()
    for var in _CI_ENV_VARS:
        if os.environ.get(var, "").strip():
            raise Invalid("network_dispatch_forbidden_in_ci")


def _build_strict_ssl_context(host: str) -> ssl.SSLContext:
    ctx = ssl.create_default_context()
    if hasattr(ssl, "VERIFY_X509_PARTIAL_CHAIN"):
        ctx.verify_flags &= ~ssl.VERIFY_X509_PARTIAL_CHAIN
    if ctx.verify_mode != ssl.CERT_REQUIRED or ctx.check_hostname is not True:
        raise Invalid("tls_strict_verification_required")
    if host == "www.swsresearch.com" and hasattr(ssl, "enum_certificates"):
        pems: list[str] = []
        for der, encoding, trust in ssl.enum_certificates("CA"):
            if encoding != "x509_asn":
                continue
            if trust is not True and (
                not isinstance(trust, (set, frozenset)) or "1.3.6.1.5.5.7.3.1" not in trust
            ):
                continue
            try:
                pems.append(ssl.DER_cert_to_PEM_cert(der))
            except ValueError:
                continue
        if pems:
            try:
                ctx.load_verify_locations(cadata="\n".join(pems))
            except ssl.SSLError:
                for pem in pems:
                    try:
                        ctx.load_verify_locations(cadata=pem)
                    except ssl.SSLError:
                        continue
    if ctx.verify_mode != ssl.CERT_REQUIRED or ctx.check_hostname is not True:
        raise Invalid("tls_strict_verification_required")
    return ctx


class _V2CollectHTTPS(http.client.HTTPSConnection):
    """Strict TLS HTTPS connection pinned to a validated public IP address."""

    def __init__(self, host: str, address: tuple[Any, ...], deadline: float, context: ssl.SSLContext):
        super().__init__(host, port=443, timeout=_remaining(deadline), context=context)
        self.address = address
        self.deadline = deadline

    def connect(self) -> None:
        family, kind, protocol, _, sockaddr = self.address
        with socket.socket(family, kind, protocol) as raw:
            raw.settimeout(_remaining(self.deadline))
            raw.connect(sockaddr)
            raw.settimeout(_remaining(self.deadline))
            self.sock = self._context.wrap_socket(raw, server_hostname=self.host)


def _decode_collect_body(body: bytes, encoding: str) -> bytes:
    if type(body) is not bytes or len(body) > MAX_COLLECT_BODY_BYTES:
        raise Invalid("invalid_or_oversize_collect_body")
    if encoding == "identity":
        return body
    if encoding not in ("gzip", "deflate"):
        raise Invalid(f"unsupported_collect_encoding:{encoding}")
    windows = (zlib.MAX_WBITS | 16,) if encoding == "gzip" else (zlib.MAX_WBITS, -zlib.MAX_WBITS)
    for window in windows:
        decoder = zlib.decompressobj(window)
        try:
            expanded = decoder.decompress(body, MAX_COLLECT_BODY_BYTES + 1)
        except zlib.error:
            continue
        if len(expanded) > MAX_COLLECT_BODY_BYTES:
            raise Invalid("oversize_decoded_collect_body")
        if not decoder.eof or decoder.unused_data or decoder.unconsumed_tail:
            raise Invalid("corrupt_compressed_collect_body")
        return expanded
    raise Invalid(f"invalid_compressed_collect_body:{encoding}")


def _read_bounded_collect_response(response: http.client.HTTPResponse, deadline: float) -> bytes:
    lengths = response.headers.get_all("Content-Length", [])
    transfer = response.getheader("Transfer-Encoding")
    if len(lengths) > 1 or (transfer is not None and (lengths or transfer.lower() != "chunked")):
        raise TransportError("invalid_http_response")
    expected = None
    if lengths:
        field = lengths[0].strip()
        if not field.isascii() or not field.isdecimal():
            raise TransportError("invalid_http_response")
        digits = field.lstrip("0") or "0"
        if len(digits) > len(str(MAX_COLLECT_BODY_BYTES)) or int(digits) > MAX_COLLECT_BODY_BYTES:
            raise TransportError("response_too_large")
        expected = int(digits)
    body = bytearray()
    while True:
        _remaining(deadline)
        chunk = response.read1(min(65_536, MAX_COLLECT_BODY_BYTES + 1 - len(body)))
        if not chunk:
            break
        body.extend(chunk)
        if len(body) > MAX_COLLECT_BODY_BYTES:
            raise TransportError("response_too_large")
    if expected is not None and expected != len(body):
        raise TransportError("invalid_http_response")
    return bytes(body)


def _pinned_https_transport(
    request: dict[str, Any],
    *,
    _token: object = None,
    secret_values: Sequence[str] = (),
) -> tuple[int, dict[str, str], bytes]:
    if _token is not _LIVE_COLLECT_TOKEN:
        raise Invalid("direct_live_transport_forbidden")
    _check_collect_environment()
    host = request.get("host")
    if (
        host not in ALLOWED_COLLECT_HOSTS
        or request.get("port") != 443
        or request.get("redirect") is not False
        or request.get("method") != "GET"
    ):
        raise Invalid("invalid_collect_request")

    headers = {str(k): str(v) for k, v in (request.get("headers") or {}).items()}
    if host != "api.369.top":
        headers = {k: v for k, v in headers.items() if k.lower() != "x-api-key"}
    headers = {k: v for k, v in headers.items() if k.lower() != "authorization"}

    ssl_ctx = _build_strict_ssl_context(host)
    deadline = time.monotonic() + TIMEOUT_SECONDS
    address = _resolve_public(host, deadline)[0]
    conn = _V2CollectHTTPS(host, address, deadline, ssl_ctx)
    conn.debuglevel = 0
    timer = None
    try:
        conn.connect()
        tls_sock = conn.sock

        def stop_io() -> None:
            try:
                tls_sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

        timer = threading.Timer(_remaining(deadline), stop_io)
        timer.daemon = True
        timer.start()
        conn.request("GET", request["path"], body=None, headers=headers)
        with conn.getresponse() as resp:
            resp_headers = {k: v for k, v in resp.getheaders()}
            raw = _read_bounded_collect_response(resp, deadline) if resp.status == 200 else b""
            _remaining(deadline)
            for secret in secret_values:
                if secret:
                    daily_live._guard_key(resp_headers, secret)
                    daily_live._guard_key(raw, secret)
            return resp.status, resp_headers, raw
    except Invalid:
        raise
    except TransportError as exc:
        raise Invalid(exc.args[0] if exc.args else "transport_error") from None
    except TimeoutError:
        raise Invalid("collect_timeout") from None
    except ssl.SSLError:
        raise Invalid("collect_tls_error") from None
    except socket.gaierror:
        raise Invalid("collect_dns_error") from None
    except (OSError, http.client.HTTPException, ValueError):
        raise Invalid("collect_connection_error") from None
    finally:
        if timer is not None:
            timer.cancel()
        conn.close()


def _extract_200_body(
    response: tuple[int, dict[str, str], bytes],
    *,
    secret_values: Sequence[str] = (),
) -> bytes:
    if type(response) is not tuple or len(response) != 3:
        raise Invalid("invalid_http_response")
    status, headers, body = response
    if (
        type(status) is not int
        or not 100 <= status <= 599
        or type(headers) is not dict
        or not all(type(k) is str and type(v) is str for k, v in headers.items())
    ):
        raise Invalid("invalid_http_response")
    if 300 <= status < 400:
        raise Invalid(f"http_redirect_{status}")
    if status != 200:
        raise Invalid(f"http_status_{status}")
    encs = [v.strip().lower() for k, v in headers.items() if k.lower() == "content-encoding"]
    if len(encs) > 1:
        raise Invalid("invalid_http_response")
    decoded = _decode_collect_body(body, encs[0] if encs else "identity")
    for secret in secret_values:
        if secret:
            daily_live._guard_key(headers, secret)
            daily_live._guard_key(decoded, secret)
    return decoded


def _unique_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in pairs:
        if k in out:
            raise Invalid("duplicate_json_key")
        out[k] = v
    return out


def _reject_nonfinite(token: str) -> Any:
    raise Invalid(f"nonfinite_json_constant:{token}")


def _check_json_depth(raw_text: str) -> None:
    depth = 0
    quoted = False
    escaped = False
    for ch in raw_text:
        if quoted:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                quoted = False
        elif ch == '"':
            quoted = True
        elif ch in "[{":
            depth += 1
            if depth > MAX_JSON_DEPTH:
                raise Invalid("excessive_json_depth")
        elif ch in "]}":
            depth -= 1
            if depth < 0:
                raise Invalid("malformed_json_brackets")


def _parse_json_bytes(body: bytes) -> Any:
    if type(body) is not bytes or not 0 < len(body) <= MAX_COLLECT_BODY_BYTES:
        raise Invalid("invalid_or_oversize_collect_body")
    try:
        raw_text = body.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise Invalid("invalid_utf8_collect_body") from exc
    if "\x00" in raw_text:
        raise Invalid("null_byte_in_collect_body")
    if raw_text.startswith("\ufeff"):
        raw_text = raw_text[1:]
    if raw_text.lstrip().startswith("<"):
        raise Invalid("unexpected_html_collect_body")
    _check_json_depth(raw_text)
    try:
        return json.loads(
            raw_text,
            object_pairs_hook=_unique_pairs,
            parse_constant=_reject_nonfinite,
            parse_float=Decimal,
        )
    except Invalid:
        raise
    except ValueError as exc:
        raise Invalid("malformed_collect_json") from exc


def _parse_positive_decimal(val: Any, label: str) -> Decimal:
    if val is None or isinstance(val, bool):
        raise Invalid(f"missing_{label}")
    cleaned = str(val).replace(",", "").strip()
    if not cleaned or cleaned == "-":
        raise Invalid(f"missing_{label}")
    try:
        dec = val if isinstance(val, Decimal) else Decimal(cleaned)
    except (InvalidOperation, ValueError) as exc:
        raise Invalid(f"invalid_{label}") from exc
    if not dec.is_finite() or dec <= _ZERO:
        raise Invalid(f"nonpositive_{label}")
    return dec


def _parse_optional_decimal(val: Any) -> Decimal | None:
    if val is None or isinstance(val, bool):
        return None
    cleaned = str(val).replace(",", "").strip()
    if not cleaned or cleaned == "-":
        return None
    try:
        dec = val if isinstance(val, Decimal) else Decimal(cleaned)
    except (InvalidOperation, ValueError):
        return None
    return dec if dec.is_finite() else None


def _validate_iso_date(val: str, label: str = "trade_date") -> str:
    if type(val) is not str or len(val) != 10:
        raise Invalid(f"invalid_{label}")
    try:
        parsed = date.fromisoformat(val)
    except ValueError as exc:
        raise Invalid(f"invalid_{label}") from exc
    if parsed.isoformat() != val:
        raise Invalid(f"invalid_{label}")
    return val


def build_sse_turnover_request(trade_date: str) -> dict[str, Any]:
    td = _validate_iso_date(trade_date)
    return {
        "endpoint_id": "sse_daily_deal",
        "source_id": COLLECT_SOURCE_ID,
        "method": "GET",
        "host": "query.sse.com.cn",
        "port": 443,
        "path": (
            "/commonQuery.do?isPagination=false"
            "&sqlId=COMMON_SSE_SJ_GPSJ_CJGK_MRGK_C"
            f"&SEARCH_DATE={td}"
        ),
        "redirect": False,
        "body": None,
        "headers": {
            "User-Agent": BROWSER_UA,
            "Accept": "application/json, text/plain, */*",
            "Accept-Encoding": "gzip",
            "Referer": "https://www.sse.com.cn/",
        },
    }


def build_szse_turnover_request(trade_date: str) -> dict[str, Any]:
    td = _validate_iso_date(trade_date)
    return {
        "endpoint_id": "szse_daily_overview",
        "source_id": COLLECT_SOURCE_ID,
        "method": "GET",
        "host": "www.szse.cn",
        "port": 443,
        "path": (
            "/api/report/ShowReport/data?SHOWTYPE=JSON"
            f"&CATALOGID=1803_sczm&txtQueryDate={td}&TABKEY=tab1"
        ),
        "redirect": False,
        "body": None,
        "headers": {
            "User-Agent": BROWSER_UA,
            "Accept": "application/json, text/plain, */*",
            "Accept-Encoding": "gzip",
            "Referer": "https://www.szse.cn/market/overview/index.html",
        },
    }


def build_sws_history_request(trade_date: str) -> dict[str, Any]:
    td = _validate_iso_date(trade_date)
    l1 = quote("一级行业")
    return {
        "endpoint_id": "sws_history_l1",
        "source_id": COLLECT_SOURCE_ID,
        "method": "GET",
        "host": "www.swsresearch.com",
        "port": 443,
        "path": (
            f"{_SWS_HISTORY_PATH_PREFIX}?page=1&page_size=50"
            f"&index_type={l1}&start_date={td}&end_date={td}&type=DAY&index_code=all"
        ),
        "redirect": False,
        "body": None,
        "headers": {
            "User-Agent": BROWSER_UA,
            "Accept": "application/json, text/plain, */*",
            "Accept-Encoding": "gzip",
            "Referer": "https://www.swsresearch.com/institute_sw/allIndex/releasedIndex",
        },
    }


def build_sws_sw_index_request() -> dict[str, Any]:
    return {
        "endpoint_id": "sws_sw_index",
        "source_id": COLLECT_SOURCE_ID,
        "method": "GET",
        "host": "www.swsresearch.com",
        "port": 443,
        "path": _SWS_SW_INDEX_PATH,
        "redirect": False,
        "body": None,
        "headers": {
            "User-Agent": BROWSER_UA,
            "Accept": "application/json, text/plain, */*",
            "Accept-Encoding": "gzip",
            "Referer": "https://www.swsresearch.com/institute_sw/allIndex/releasedIndex",
        },
    }


def build_sws_current_request() -> dict[str, Any]:
    return {
        "endpoint_id": "sws_current_l1",
        "source_id": COLLECT_SOURCE_ID,
        "method": "GET",
        "host": "www.swsresearch.com",
        "port": 443,
        "path": _SWS_CURRENT_PATH,
        "redirect": False,
        "body": None,
        "headers": {
            "User-Agent": BROWSER_UA,
            "Accept": "application/json, text/plain, */*",
            "Accept-Encoding": "gzip",
            "Referer": "https://www.swsresearch.com/institute_sw/allIndex/releasedIndex",
        },
    }


def build_369_request(symbol: str, sessions: tuple[str, str], as_of_utc: str, api_key: str) -> dict[str, Any]:
    url = urlsplit(data369_daily.request_url(symbol, sessions, as_of_utc, include_turnover=False))
    return {
        "endpoint_id": f"369_{symbol}",
        "source_id": COLLECT_SOURCE_ID,
        "method": "GET",
        "host": url.hostname,
        "port": 443,
        "path": f"{url.path}?{url.query}",
        "redirect": False,
        "body": None,
        "symbol": symbol,
        "headers": {
            "User-Agent": BROWSER_UA,
            "Accept": "application/json",
            "Accept-Encoding": "gzip",
            "X-API-Key": api_key,
        },
    }


def parse_sse_a_share_turnover(body: bytes, *, trade_date: str) -> Decimal:
    """Parse SSE daily overview JSON and return canonical CNY turnover for 主板A + 科创板 only."""
    td = _validate_iso_date(trade_date)
    compact_td = td.replace("-", "")
    payload = _parse_json_bytes(body)
    if not isinstance(payload, dict) or not isinstance(payload.get("result"), list):
        raise Invalid("unrecognized_sse_schema")

    rows_by_code: dict[str, Decimal] = {}
    for row in payload["result"]:
        if not isinstance(row, dict):
            continue
        p_code = str(row.get("PRODUCT_CODE", "")).strip()
        if p_code not in ("01", "03"):
            continue
        row_date = str(row.get("TRADE_DATE", "")).replace("-", "").strip()
        if row_date != compact_td:
            raise Invalid(f"sse_trade_date_mismatch:{row_date}!={compact_td}")
        if p_code in rows_by_code:
            raise Invalid(f"sse_duplicate_product_code:{p_code}")
        amt_yi = _parse_positive_decimal(row.get("TRADE_AMT"), f"sse_amt_{p_code}")
        rows_by_code[p_code] = amt_yi * _HUNDRED_MILLION

    if set(rows_by_code) != {"01", "03"}:
        raise Invalid(f"sse_missing_a_share_products:{sorted(rows_by_code)}")
    return rows_by_code["01"] + rows_by_code["03"]


def parse_szse_a_share_turnover(body: bytes, *, trade_date: str) -> Decimal:
    """Parse SZSE 1803_sczm report JSON and return canonical CNY turnover for 主板A股 + 创业板A股 only."""
    td = _validate_iso_date(trade_date)
    payload = _parse_json_bytes(body)
    if not isinstance(payload, list) or not payload or not isinstance(payload[0], dict):
        raise Invalid("unrecognized_szse_schema")

    report = payload[0]
    meta = report.get("metadata")
    rows = report.get("data")
    if not isinstance(meta, dict) or not isinstance(rows, list):
        raise Invalid("unrecognized_szse_schema")

    subname = str(meta.get("subname", "")).strip()
    if subname != td:
        raise Invalid(f"szse_trade_date_mismatch:{subname}!={td}")

    cols = meta.get("cols")
    cjje_raw = str(cols.get("cjje", "")) if isinstance(cols, dict) else ""
    cjje_clean = re.sub(r"<[^>]+>|\s+", "", cjje_raw)
    if not re.search(r"(?:^|[^万百千十])[(（]亿元[)）]", cjje_clean):
        raise Invalid(f"szse_unexpected_turnover_unit:{cjje_clean}")

    matched: dict[str, Decimal] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        raw_label = str(row.get("lbmc", ""))
        clean_label = re.sub(r"(?:&nbsp;|\s)+", "", raw_label)
        if clean_label not in ("主板A股", "创业板A股"):
            continue
        if clean_label in matched:
            raise Invalid(f"szse_duplicate_row:{clean_label}")
        amt_yi = _parse_positive_decimal(row.get("cjje"), f"szse_amt_{clean_label}")
        matched[clean_label] = amt_yi * _HUNDRED_MILLION

    if set(matched) != {"主板A股", "创业板A股"}:
        raise Invalid(f"szse_missing_a_share_rows:{sorted(matched)}")
    return matched["主板A股"] + matched["创业板A股"]


def _validate_sws_sectors(
    sectors: list[dict[str, Any]],
    *,
    taxonomy: V2Taxonomy,
    contract: V2Contract,
    label_prefix: str,
) -> list[dict[str, Any]]:
    valid_count = sum(
        1
        for item in sectors
        if item.get("close") is not None
        and item.get("pct_change") is not None
        and item.get("turnover") is not None
    )
    floor = Decimal(str(contract.formulas_meta["min_cross_section_coverage"]))
    cov = Decimal(valid_count) / Decimal(len(taxonomy.sectors))
    if cov < floor:
        raise Invalid(f"{label_prefix}_low_coverage:{valid_count}/{len(taxonomy.sectors)}")
    return sectors


def parse_sws_history_l1(
    body: bytes,
    *,
    trade_date: str,
    taxonomy: V2Taxonomy | None = None,
    contract: V2Contract | None = None,
) -> list[dict[str, Any]] | None:
    """Parse SWS /api/index_publish/history/ JSON; returns None only when results list is empty."""
    td = _validate_iso_date(trade_date)
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    con = contract if contract is not None else load_v2_contract()

    payload = _parse_json_bytes(body)
    if not isinstance(payload, dict) or str(payload.get("code", "")).strip() != "200":
        raise Invalid("unrecognized_sws_history_envelope")
    data = payload.get("data")
    if not isinstance(data, dict) or not isinstance(data.get("results"), list):
        raise Invalid("unrecognized_sws_history_results")

    results = data["results"]
    if not results:
        return None

    mapped: dict[str, dict[str, Any]] = {}
    for row in results:
        if not isinstance(row, dict):
            raise Invalid("invalid_sws_history_row")
        raw_date = str(row.get("bargaindate", ""))[:10]
        if raw_date != td:
            raise Invalid(f"sws_history_trade_date_mismatch:{raw_date}!={td}")
        raw_name = str(row.get("swindexname", "")).strip()
        sc = resolve_sector_code(raw_name, tax)
        if sc is None:
            raise Invalid(f"sws_history_unmapped_sector:{raw_name}")
        if sc in mapped:
            raise Invalid(f"sws_history_duplicate_sector:{sc}")

        close = _parse_positive_decimal(row.get("closeindex"), f"sws_close_{sc}")
        pct = _parse_optional_decimal(row.get("markup"))
        if pct is None:
            raise Invalid(f"sws_history_missing_pct:{sc}")
        turnover_yi = _parse_positive_decimal(row.get("bargainsum"), f"sws_turnover_{sc}")
        vol_yi = _parse_optional_decimal(row.get("bargainamount"))

        mapped[sc] = {
            "trade_date": td,
            "sector": sc,
            "close": decimal_to_str(close),
            "pct_change": decimal_to_str(pct),
            "turnover": decimal_to_str(turnover_yi),
            "turnover_unit": "亿元",
            "volume": decimal_to_str(vol_yi) if (vol_yi is not None and vol_yi >= _ZERO) else None,
            "volume_unit": "亿股" if (vol_yi is not None and vol_yi >= _ZERO) else None,
        }

    return _validate_sws_sectors(
        list(mapped.values()),
        taxonomy=tax,
        contract=con,
        label_prefix="sws_history",
    )


def verify_sws_current_post_close(sw_index_body: bytes, *, trade_date: str) -> dict[str, str]:
    """Verify SWS /api/index_publish/sw_index/ proves target trade_date reached post-close (>=15:00:00)."""
    td = _validate_iso_date(trade_date)
    compact_td = td.replace("-", "")
    payload = _parse_json_bytes(sw_index_body)
    if not isinstance(payload, dict) or str(payload.get("code", "")).strip() != "200":
        raise Invalid("unrecognized_sws_sw_index_envelope")
    rows = payload.get("data")
    if not isinstance(rows, list) or not rows:
        raise Invalid("empty_sws_sw_index_data")

    dates_found: set[str] = set()
    times_for_date: list[dt_time] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        r_date = str(row.get("trading_date", "")).replace("-", "").strip()
        r_time = str(row.get("trading_time", "")).strip()
        if r_date:
            dates_found.add(r_date)
            if r_date == compact_td and re.fullmatch(r"\d{2}:\d{2}:\d{2}", r_time):
                try:
                    parsed_t = datetime.strptime(r_time, "%H:%M:%S").time()
                except ValueError:
                    continue
                times_for_date.append(parsed_t)

    if dates_found != {compact_td} or not times_for_date:
        raise Invalid(f"sws_not_available_or_not_post_close:date_mismatch:{sorted(dates_found)}!={compact_td}")
    max_t = max(times_for_date)
    if max_t < dt_time(15, 0, 0):
        raise Invalid(f"sws_not_available_or_not_post_close:intraday_time:{max_t.strftime('%H:%M:%S')}")
    return {"trading_date": compact_td, "max_trading_time": max_t.strftime("%H:%M:%S")}


def parse_sws_current_l1(
    body: bytes,
    *,
    trade_date: str,
    taxonomy: V2Taxonomy | None = None,
    contract: V2Contract | None = None,
) -> list[dict[str, Any]]:
    """Parse SWS /api/index_publish/current/ (l5=百万元, l11=百万股) after post-close verification."""
    td = _validate_iso_date(trade_date)
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    con = contract if contract is not None else load_v2_contract()

    payload = _parse_json_bytes(body)
    if not isinstance(payload, dict) or str(payload.get("code", "")).strip() != "200":
        raise Invalid("unrecognized_sws_current_envelope")
    data = payload.get("data")
    if not isinstance(data, dict) or not isinstance(data.get("results"), list) or not data["results"]:
        raise Invalid("unrecognized_sws_current_results")

    mapped: dict[str, dict[str, Any]] = {}
    for row in data["results"]:
        if not isinstance(row, dict):
            raise Invalid("invalid_sws_current_row")
        raw_name = str(row.get("swindexname", "")).strip()
        sc = resolve_sector_code(raw_name, tax)
        if sc is None:
            raise Invalid(f"sws_current_unmapped_sector:{raw_name}")
        if sc in mapped:
            raise Invalid(f"sws_current_duplicate_sector:{sc}")

        close = _parse_positive_decimal(row.get("l8"), f"sws_current_close_{sc}")
        prev_close = _parse_positive_decimal(row.get("l3"), f"sws_current_prev_close_{sc}")
        pct = (((close / prev_close) - _ONE) * _HUNDRED).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)
        turnover_million = _parse_positive_decimal(row.get("l5"), f"sws_current_turnover_{sc}")
        turnover_cny = turnover_million * _MILLION
        vol_million = _parse_optional_decimal(row.get("l11"))
        vol_shares = (vol_million * _MILLION) if (vol_million is not None and vol_million >= _ZERO) else None

        mapped[sc] = {
            "trade_date": td,
            "sector": sc,
            "close": decimal_to_str(close),
            "pct_change": decimal_to_str(pct),
            "turnover": decimal_to_str(turnover_cny),
            "turnover_unit": "CNY",
            "volume": decimal_to_str(vol_shares) if vol_shares is not None else None,
            "volume_unit": "SHARES" if vol_shares is not None else None,
        }

    return _validate_sws_sectors(
        list(mapped.values()),
        taxonomy=tax,
        contract=con,
        label_prefix="sws_current",
    )


def parse_369_benchmarks(
    bodies_by_symbol: Mapping[str, bytes],
    *,
    sessions: tuple[str, str],
    as_of_utc: str,
) -> list[dict[str, Any]]:
    """Parse all 3 required 369 benchmarks via data369_daily and compute Decimal pct_change."""
    prev_day, trade_day = sessions
    _validate_iso_date(prev_day, "prev_trade_date")
    _validate_iso_date(trade_day, "trade_date")
    if prev_day >= trade_day:
        raise Invalid("invalid_benchmark_session_order")

    rows: list[dict[str, Any]] = []
    for sym in _ALL_BENCHMARKS:
        body = bodies_by_symbol.get(sym)
        if not isinstance(body, bytes):
            raise Invalid(f"missing_369_body:{sym}")
        diag, closes = data369_daily.parse_archive_window(body, sym, sessions, as_of_utc)
        if diag.status != "complete_window":
            raise Invalid(f"incomplete_369_window:{sym}:{diag.status}")
        prev_close = closes[prev_day]
        close = closes[trade_day]
        if prev_close <= _ZERO or close <= _ZERO:
            raise Invalid(f"nonpositive_369_close:{sym}")
        pct = (((close / prev_close) - _ONE) * _HUNDRED).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)
        rows.append(
            {
                "trade_date": trade_day,
                "symbol": sym,
                "close": decimal_to_str(close),
                "prev_close": decimal_to_str(prev_close),
                "pct_change": decimal_to_str(pct),
                "turnover": None,
                "turnover_unit": None,
                "volume": None,
                "volume_unit": None,
            }
        )
    return rows


def _sector_turnover_sum_cny(sectors: Sequence[Mapping[str, Any]]) -> Decimal:
    total = _ZERO
    for row in sectors:
        val_raw = row.get("turnover")
        unit_raw = row.get("turnover_unit")
        if val_raw is None or unit_raw not in AMOUNT_UNIT_FACTORS:
            raise Invalid(f"invalid_sector_turnover_unit:{unit_raw}")
        _, factor = AMOUNT_UNIT_FACTORS[str(unit_raw)]
        total += Decimal(str(val_raw)) * factor
    return total


def build_market_batch_payload(
    *,
    trade_date: str,
    run_id: str,
    received_at_utc: str,
    market_turnover_cny: Decimal,
    benchmarks: Sequence[Mapping[str, Any]],
    sectors: Sequence[Mapping[str, Any]],
    taxonomy: V2Taxonomy | None = None,
    contract: V2Contract | None = None,
) -> dict[str, Any]:
    """Assemble and contract-validate the canonical V2 daily market JSON payload."""
    td = _validate_iso_date(trade_date)
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    con = contract if contract is not None else load_v2_contract()
    if market_turnover_cny <= _ZERO:
        raise Invalid("nonpositive_market_turnover")

    sw_sum_cny = _sector_turnover_sum_cny(sectors)
    ratio = sw_sum_cny / market_turnover_cny
    if not (_MIN_CROSS_RATIO <= ratio <= _MAX_CROSS_RATIO):
        raise Invalid(
            f"cross_table_turnover_ratio_out_of_bounds:{ratio.quantize(Decimal('0.0001'))}"
        )

    payload = {
        "run_id": text(run_id, "run_id", 120),
        "source_id": COLLECT_SOURCE_ID,
        "source_license": COLLECT_SOURCE_LICENSE,
        "requested_date": td,
        "received_at": stamp(instant(received_at_utc)),
        "taxonomy_version": tax.taxonomy_version,
        "backfill_with_current_constituents": False,
        "market_summary": {
            "trade_date": td,
            "market_scope": "SSE_SZSE",
            "turnover": decimal_to_str(market_turnover_cny),
            "turnover_unit": "CNY",
            "volume": None,
            "volume_unit": None,
        },
        "benchmarks": [dict(b) for b in benchmarks],
        "sectors": [dict(s) for s in sectors],
    }
    raw_bytes = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
    parse_market_json(raw_bytes, taxonomy=tax, contract=con)
    return payload


def sanitize_news_wire_prefix(text_val: str) -> str:
    """Strip newsroom/outlet attribution shells, URLs, and bare domains while preserving event facts."""
    if type(text_val) is not str:
        return ""
    saved_benchmarks: list[str] = []

    def _keep_bm(m: re.Match[str]) -> str:
        idx = len(saved_benchmarks)
        saved_benchmarks.append(m.group(0))
        return f" __V2BM_{idx}__ "

    cleaned = _BENCHMARK_KEEP_RE.sub(_keep_bm, text_val)
    cleaned = _URL_STRIP_RE.sub(" ", cleaned)
    cleaned = _BARE_DOMAIN_STRIP_RE.sub(" ", cleaned)
    for idx, bm in enumerate(saved_benchmarks):
        cleaned = cleaned.replace(f"__V2BM_{idx}__", bm)

    cleaned = _FOOTNOTE_STRIP_RE.sub("", cleaned)
    cleaned = _LEAD_BRACKET_WIRE_RE.sub("", cleaned.strip())
    cleaned = _LEAD_PLAIN_WIRE_RE.sub("", cleaned.strip())
    cleaned = _PAREN_WIRE_RE.sub(" ", cleaned)
    cleaned = _DUAL_PAREN_ATTR_RE.sub(" ", cleaned)
    cleaned = _LABEL_ATTR_RE.sub(" ", cleaned)
    cleaned = _INLINE_WIRE_RE.sub(" ", cleaned)
    cleaned = _DUAL_ATTR_PREFIX_RE.sub("", cleaned)
    cleaned = _DUAL_OUTLET_SUFFIX_RE.sub(r"\1", cleaned)
    cleaned = re.sub(r"^[，,、；;：:\s]+", "", cleaned)
    cleaned = " ".join(cleaned.split()).strip()
    return cleaned if len(cleaned) >= 2 else ""


def _candidate_to_event_dict(cand: NormalizedEventCandidate) -> dict[str, Any] | None:
    clean_title = sanitize_news_wire_prefix(cand.title)
    clean_summary = sanitize_news_wire_prefix(cand.summary)
    if not clean_title:
        if not clean_summary:
            return None
        clean_title = clean_summary[:300]
    if not clean_summary:
        clean_summary = clean_title
    return {
        "source_id": cand.source_id,
        "source_license": cand.source_license,
        "locator": cand.locator,
        "title": clean_title,
        "summary": clean_summary,
        "source_timezone": cand.source_timezone,
        "published_at": cand.published_at,
        "received_at": cand.received_at,
        "impact_level": cand.impact_level,
        "impact_sectors": list(cand.impact_sectors),
        "run_id": cand.run_id,
    }


def _fetch_with_transport(
    request: dict[str, Any],
    *,
    transport: Callable[[dict[str, Any]], tuple[int, dict[str, str], bytes]] | None,
    secret_values: Sequence[str] = (),
) -> bytes:
    if transport is None:
        resp = _pinned_https_transport(
            request, _token=_LIVE_COLLECT_TOKEN, secret_values=secret_values
        )
    else:
        resp = transport(request)
    return _extract_200_body(resp, secret_values=secret_values)


def collect_news_candidates(
    *,
    run_id: str,
    allow_network: bool = False,
    transport: Callable[[dict[str, Any]], tuple[int, dict[str, str], bytes]] | None = None,
    taxonomy: V2Taxonomy | None = None,
    clock=None,
    min_news_sources: int = _DEFAULT_MIN_NEWS_SOURCES,
    secret_values: Sequence[str] = (),
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Fetch and sanitize the 3 verified Chinese high-timeliness news sources; never fake empty on failure."""
    if transport is None:
        if allow_network is not True:
            raise Invalid("network_opt_in_required")
        _check_collect_environment()
    elif not callable(transport) or transport is _pinned_https_transport:
        raise Invalid("live_transport_must_not_be_injected")

    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    parsers = {
        "sina_7x24_finance": parse_sina_7x24_finance,
        "eastmoney_fast_news": parse_eastmoney_fast_news,
        "wallstreetcn_lives": parse_wallstreetcn_lives,
    }

    events_out: list[dict[str, Any]] = []
    source_stats: dict[str, dict[str, Any]] = {}
    succeeded_sources = 0

    for sid in NEW_NEWS_SOURCES:
        parser_fn = parsers[sid]
        last_err: str | None = None
        parsed_ok = False
        for attempt_num in (1, 2):
            req = build_endpoint_request(sid, attempt_num=attempt_num)
            try:
                body = _fetch_with_transport(req, transport=transport, secret_values=secret_values)
                rec_iso = stamp((clock or utc_now)())
                res = parser_fn(body, received_at=rec_iso, run_id=f"{run_id}-{sid}", taxonomy=tax)
                if res.accepted_count == 0:
                    last_err = res.failure_code or res.status
                    continue
                sanitized_items: list[dict[str, Any]] = []
                for cand in res.candidates:
                    ev_dict = _candidate_to_event_dict(cand)
                    if ev_dict is not None:
                        sanitized_items.append(ev_dict)
                if not sanitized_items:
                    last_err = "all_items_empty_after_sanitize"
                    continue
                events_out.extend(sanitized_items)
                source_stats[sid] = {
                    "status": "OK",
                    "raw_item_count": res.raw_item_count,
                    "accepted_count": res.accepted_count,
                    "sanitized_kept_count": len(sanitized_items),
                }
                succeeded_sources += 1
                parsed_ok = True
                break
            except Exception as exc:
                last_err = str(exc)[:120] or exc.__class__.__name__
        if not parsed_ok:
            source_stats[sid] = {
                "status": "FAILED",
                "error": last_err or "unknown_news_error",
                "raw_item_count": 0,
                "accepted_count": 0,
                "sanitized_kept_count": 0,
            }

    if succeeded_sources < min_news_sources or not events_out:
        raise Invalid(
            f"news_collection_failed:succeeded={succeeded_sources}/{len(NEW_NEWS_SOURCES)}:"
            + ",".join(
                f"{sid}={st.get('error', st['status'])}"
                for sid, st in source_stats.items()
            )
        )
    return events_out, source_stats


def _extract_upstream_licenses_from_market_file(path: Path) -> tuple[str, ...]:
    """Recover upstream market licenses when reusing a collector-generated market JSON file (fail-closed on I/O error)."""
    try:
        raw_bytes = path.read_bytes()
    except OSError as exc:
        raise Invalid(f"market_input_unreadable:{path.name}") from exc
    trimmed = raw_bytes.lstrip()
    if trimmed.startswith(b"\xef\xbb\xbf"):
        trimmed = trimmed[3:].lstrip()
    if path.suffix.lower() in (".csv", ".tsv") and not trimmed.startswith(b"{"):
        return ()
    if path.suffix.lower() != ".json" and not trimmed.startswith(b"{"):
        return ()
    doc = _parse_json_bytes(raw_bytes)
    if not isinstance(doc, dict):
        return ()
    lic = str(doc.get("source_license", "")).strip()
    sid = str(doc.get("source_id", "")).strip()
    if lic == COLLECT_SOURCE_LICENSE or sid == COLLECT_SOURCE_ID:
        return UPSTREAM_MARKET_LICENSES
    return ()


def _resolve_prev_trade_date(
    trade_date: str,
    prev_trade_date: str | None,
    calendar: TradingCalendar | None,
) -> str:
    td = _validate_iso_date(trade_date)
    if calendar is not None:
        cal_prev, gap = calendar.last_trading_day_before(td)
        if prev_trade_date is not None:
            prev_td = _validate_iso_date(prev_trade_date, "prev_trade_date")
            if prev_td >= td:
                raise Invalid("prev_trade_date_must_precede_trade_date")
            if gap or cal_prev != prev_td:
                raise Invalid(f"prev_trade_date_not_adjacent:{prev_td}!=expected:{cal_prev}")
            return prev_td
        if gap or cal_prev is None:
            raise Invalid(f"calendar_missing_prev_trade_date:{td}")
        return cal_prev
    if prev_trade_date is None:
        raise Invalid("prev_trade_date_or_calendar_required")
    prev_td = _validate_iso_date(prev_trade_date, "prev_trade_date")
    if prev_td >= td:
        raise Invalid("prev_trade_date_must_precede_trade_date")
    return prev_td


def collect_daily_inputs(
    *,
    trade_date: str,
    data_dir: str | Path,
    prev_trade_date: str | None = None,
    as_of_utc: str | None = None,
    run_id: str | None = None,
    market_input_path: str | Path | None = None,
    allow_network: bool = False,
    authorize_outbound: bool = False,
    transport: Callable[[dict[str, Any]], tuple[int, dict[str, str], bytes]] | None = None,
    clock=None,
    min_news_sources: int = _DEFAULT_MIN_NEWS_SOURCES,
    contract: V2Contract | None = None,
    taxonomy: V2Taxonomy | None = None,
) -> dict[str, Any]:
    """Collect market (or verify local override) + 3 Chinese fast-news feeds and persist inputs."""
    live = transport is None
    if live:
        if allow_network is not True:
            raise Invalid("network_opt_in_required")
        _check_collect_environment()
    elif not callable(transport) or transport is _pinned_https_transport:
        raise Invalid("live_transport_must_not_be_injected")

    td = _validate_iso_date(trade_date)
    effective_as_of = as_of_utc or f"{td}T08:30:00Z"
    stamp(instant(effective_as_of))
    clean_run_id = text(run_id or f"v2-live-{td}", "run_id", 120)

    con = contract if contract is not None else load_v2_contract()
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    ws = ensure_v2_workspace(data_dir, authorize_outbound=authorize_outbound)
    cal = TradingCalendar.from_json(ws["calendar"])
    if not cal.is_trading_day(td):
        raise Invalid(f"non_trading_date:{td}")
    prev_td = _resolve_prev_trade_date(td, prev_trade_date, cal)

    need_369 = market_input_path is None
    secrets = resolve_runtime_secrets(require_369=live and need_369, require_deepseek=False)
    k369 = secrets.get("DATA369_API_KEY", "")
    secret_values = tuple(v for v in secrets.values() if v)

    market_payload_mem: dict[str, Any] | None = None
    market_override_path: Path | None = None
    market_route: str
    market_meta: dict[str, Any]
    upstream_market_licenses: tuple[str, ...] = ()
    if market_input_path is not None:
        checked_mkt = Path(market_input_path)
        if not checked_mkt.is_file():
            raise Invalid(f"market_input_not_found:{checked_mkt}")
        market_override_path = checked_mkt
        market_route = "local_market_input_override"
        upstream_market_licenses = _extract_upstream_licenses_from_market_file(checked_mkt)
        market_meta = {
            "path": str(checked_mkt),
            "upstream_licenses": list(upstream_market_licenses),
        }
    else:
        if not k369:
            k369 = os.environ.get("DATA369_API_KEY", "").strip()
        if not k369:
            raise Invalid("missing_data369_api_key")
        if k369 not in secret_values:
            secret_values = (*secret_values, k369)

        bench_bodies: dict[str, bytes] = {}
        for sym in _ALL_BENCHMARKS:
            req_369 = build_369_request(sym, (prev_td, td), effective_as_of, k369)
            bench_bodies[sym] = _fetch_with_transport(
                req_369, transport=transport, secret_values=secret_values
            )
        benchmarks = parse_369_benchmarks(
            bench_bodies, sessions=(prev_td, td), as_of_utc=effective_as_of
        )

        sse_body = _fetch_with_transport(
            build_sse_turnover_request(td), transport=transport, secret_values=secret_values
        )
        sse_cny = parse_sse_a_share_turnover(sse_body, trade_date=td)

        szse_body = _fetch_with_transport(
            build_szse_turnover_request(td), transport=transport, secret_values=secret_values
        )
        szse_cny = parse_szse_a_share_turnover(szse_body, trade_date=td)
        total_cny = sse_cny + szse_cny

        sws_hist_body = _fetch_with_transport(
            build_sws_history_request(td), transport=transport, secret_values=secret_values
        )
        sectors = parse_sws_history_l1(sws_hist_body, trade_date=td, taxonomy=tax, contract=con)
        if sectors is not None:
            market_route = "sws_history_l1"
            sws_post_meta = None
        else:
            sw_idx_body = _fetch_with_transport(
                build_sws_sw_index_request(), transport=transport, secret_values=secret_values
            )
            sws_post_meta = verify_sws_current_post_close(sw_idx_body, trade_date=td)
            sw_cur_body = _fetch_with_transport(
                build_sws_current_request(), transport=transport, secret_values=secret_values
            )
            sectors = parse_sws_current_l1(sw_cur_body, trade_date=td, taxonomy=tax, contract=con)
            market_route = "sws_current_post_close_l1"

        rec_iso = stamp((clock or utc_now)())
        market_payload_mem = build_market_batch_payload(
            trade_date=td,
            run_id=f"{clean_run_id}-mkt",
            received_at_utc=rec_iso,
            market_turnover_cny=total_cny,
            benchmarks=benchmarks,
            sectors=sectors,
            taxonomy=tax,
            contract=con,
        )
        for sec in secret_values:
            daily_live._guard_key(market_payload_mem, sec)
        upstream_market_licenses = UPSTREAM_MARKET_LICENSES
        market_meta = {
            "market_scope": "SSE_SZSE",
            "sector_count": len(sectors),
            "benchmark_count": len(benchmarks),
            "sws_post_close_meta": sws_post_meta,
            "upstream_licenses": list(upstream_market_licenses),
        }

    events_list, news_stats = collect_news_candidates(
        run_id=clean_run_id,
        allow_network=allow_network,
        transport=transport,
        taxonomy=tax,
        clock=clock,
        min_news_sources=min_news_sources,
        secret_values=secret_values,
    )
    for sec in secret_values:
        daily_live._guard_key(events_list, sec)

    # Persist both inputs together only after all market + news validations pass.
    if market_payload_mem is not None:
        written = _atomic_write_json_pair(
            [
                (ws["inputs_dir"] / f"market_{td}.json", market_payload_mem),
                (ws["inputs_dir"] / f"events_{td}.json", events_list),
            ]
        )
        market_out_path, events_out_path = written[0], written[1]
    else:
        assert market_override_path is not None
        market_out_path = market_override_path
        events_out_path = _atomic_write_json(ws["inputs_dir"] / f"events_{td}.json", events_list)

    return {
        "schema_version": 1,
        "trade_date": td,
        "prev_trade_date": prev_td,
        "as_of_utc": effective_as_of,
        "run_id": clean_run_id,
        "thresholds_sha256": v2_daily.current_thresholds_sha256(con),
        "workspace": {k: str(v) for k, v in ws.items()},
        "market_route": market_route,
        "market_meta": market_meta,
        "upstream_market_licenses": list(upstream_market_licenses),
        "market_input_path": str(market_out_path),
        "events_input_path": str(events_out_path),
        "events_count": len(events_list),
        "news_sources": news_stats,
    }


def collect_and_run_daily(
    *,
    trade_date: str,
    data_dir: str | Path,
    prev_trade_date: str | None = None,
    as_of_utc: str | None = None,
    run_id: str | None = None,
    market_input_path: str | Path | None = None,
    market_input_format: str = "auto",
    allow_network: bool = False,
    authorize_outbound: bool = False,
    collect_transport: Callable[[dict[str, Any]], tuple[int, dict[str, str], bytes]] | None = None,
    llm_transport: Callable[[dict[str, Any]], tuple[int, Any, bytes]] | None = None,
    model: str | None = None,
    clock=None,
    min_news_sources: int = _DEFAULT_MIN_NEWS_SOURCES,
    contract: V2Contract | None = None,
    taxonomy: V2Taxonomy | None = None,
) -> dict[str, Any]:
    """One-shot wrapper: ensure v2 workspace, collect inputs, map secrets, and run v2_daily."""
    live = collect_transport is None and llm_transport is None
    if live:
        if allow_network is not True:
            raise Invalid("network_opt_in_required")
        _check_collect_environment()
        resolve_runtime_secrets(require_369=market_input_path is None, require_deepseek=True)

    con = contract if contract is not None else load_v2_contract()
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    frozen_sha = v2_daily.current_thresholds_sha256(con)

    collected = collect_daily_inputs(
        trade_date=trade_date,
        data_dir=data_dir,
        prev_trade_date=prev_trade_date,
        as_of_utc=as_of_utc,
        run_id=run_id,
        market_input_path=market_input_path,
        allow_network=allow_network,
        authorize_outbound=authorize_outbound,
        transport=collect_transport,
        clock=clock,
        min_news_sources=min_news_sources,
        contract=con,
        taxonomy=tax,
    )

    ws = collected["workspace"]
    effective_policy = intersect_bundle_outbound_policy(
        ws["policy"],
        collected.get("upstream_market_licenses", ()),
    )
    mkt_fmt = "json" if market_input_path is None else market_input_format
    daily_res = v2_daily.run_daily_pipeline(
        market_db_path=ws["market_db"],
        event_db_path=ws["event_db"],
        calendar=ws["calendar"],
        policy=effective_policy,
        budget_db_path=ws["budget_db"],
        output_dir=ws["briefs_dir"],
        trade_date=collected["trade_date"],
        as_of_utc=collected["as_of_utc"],
        run_id=collected["run_id"],
        market_input_path=collected["market_input_path"],
        market_input_format=mkt_fmt,
        events_json_path=collected["events_input_path"],
        advance_lifecycle=True,
        transport=llm_transport,
        allow_network=allow_network if llm_transport is None else False,
        model=model,
        expected_thresholds_sha256=frozen_sha,
        clock=clock,
        contract=con,
        taxonomy=tax,
    )

    return {
        "schema_version": 1,
        "trade_date": collected["trade_date"],
        "prev_trade_date": collected["prev_trade_date"],
        "run_id": collected["run_id"],
        "thresholds_sha256": frozen_sha,
        "collection": collected,
        "daily_pipeline": daily_res,
    }


def plan_collection(
    *,
    trade_date: str,
    prev_trade_date: str | None = None,
    data_dir: str | Path | None = None,
) -> dict[str, Any]:
    """Return zero-network collection plan and threshold fingerprint."""
    td = _validate_iso_date(trade_date)
    if prev_trade_date is not None:
        _resolve_prev_trade_date(td, prev_trade_date, None)
    v2_dir = str(_external_dir_path(data_dir or default_v2_data_dir()))
    return {
        "schema_version": 1,
        "trade_date": td,
        "prev_trade_date": prev_trade_date,
        "data_dir": v2_dir,
        "thresholds_sha256": v2_daily.current_thresholds_sha256(),
        "allowed_hosts": sorted(ALLOWED_COLLECT_HOSTS),
        "benchmarks": list(_ALL_BENCHMARKS),
        "news_sources": list(NEW_NEWS_SOURCES),
        "requests_executed": 0,
    }


class _ArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        raise Invalid("invalid_arguments")


def _build_parser() -> argparse.ArgumentParser:
    parser = _ArgumentParser(
        prog="v2_collect_daily",
        description="V2 daily live collector and post-close runner.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    plan_p = sub.add_parser("plan", help="Print zero-network collection plan.")
    plan_p.add_argument("--trade-date", required=True)
    plan_p.add_argument("--prev-trade-date", default=None)
    plan_p.add_argument("--data-dir", default=None)
    plan_p.add_argument("--json", action="store_true", dest="as_json")

    for cmd in ("collect", "run"):
        p = sub.add_parser(cmd, help=f"{cmd.title()} daily V2 market and news inputs.")
        p.add_argument("--trade-date", required=True)
        p.add_argument("--prev-trade-date", default=None)
        p.add_argument("--data-dir", default=str(default_v2_data_dir()))
        p.add_argument("--as-of-utc", default=None)
        p.add_argument("--run-id", default=None)
        p.add_argument("--market-input", default=None)
        if cmd == "run":
            p.add_argument("--market-format", default="auto", choices=("auto", "json", "csv"))
            p.add_argument("--model", default=None)
        p.add_argument("--allow-network", action="store_true")
        p.add_argument("--json", action="store_true", dest="as_json")
    return parser


def _scrub_known_secrets(msg: str) -> str:
    cleaned = msg
    for var in ("DATA369_API_KEY", "DEEPSEEK_API_KEY", "deepseek api key", "GEMINI_API_KEY"):
        val = os.environ.get(var, "").strip()
        if val and val in cleaned:
            cleaned = cleaned.replace(val, "[REDACTED]")
    return cleaned


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    try:
        args = parser.parse_args(argv)
        if args.command == "plan":
            res = plan_collection(
                trade_date=args.trade_date,
                prev_trade_date=args.prev_trade_date,
                data_dir=args.data_dir,
            )
            if args.as_json:
                print(json.dumps(res, ensure_ascii=False, sort_keys=True))
            else:
                print(f"V2 采集计划｜交易日：{res['trade_date']}｜阈值：{res['thresholds_sha256'][:12]}")
            return 0

        if args.command == "collect":
            res = collect_daily_inputs(
                trade_date=args.trade_date,
                prev_trade_date=args.prev_trade_date,
                data_dir=args.data_dir,
                as_of_utc=args.as_of_utc,
                run_id=args.run_id,
                market_input_path=args.market_input,
                allow_network=args.allow_network,
            )
            if args.as_json:
                print(json.dumps(res, ensure_ascii=False, sort_keys=True))
            else:
                print(
                    f"V2 采集完成｜交易日：{res['trade_date']}｜行情路由：{res['market_route']}｜"
                    f"事件数：{res['events_count']}"
                )
            return 0

        if args.command == "run":
            res = collect_and_run_daily(
                trade_date=args.trade_date,
                prev_trade_date=args.prev_trade_date,
                data_dir=args.data_dir,
                as_of_utc=args.as_of_utc,
                run_id=args.run_id,
                market_input_path=args.market_input,
                market_input_format=args.market_format,
                allow_network=args.allow_network,
                model=args.model,
            )
            if args.as_json:
                print(json.dumps(res, ensure_ascii=False, sort_keys=True))
            else:
                dp = res["daily_pipeline"]
                pub = dp["publication"]
                print(
                    f"V2 一键实盘完成｜交易日：{res['trade_date']}｜run_id：{res['run_id']}｜"
                    f"模式：{dp['stage4_execution_mode']}｜发布：{pub['status']}｜正文：{pub['markdown_path']}"
                )
            return 0
    except Invalid as exc:
        print(json.dumps({"status": "ERROR", "error": _scrub_known_secrets(str(exc))}, ensure_ascii=False, sort_keys=True))
        return 1
    except Exception as exc:
        print(
            json.dumps(
                {"status": "ERROR", "error": f"unexpected_collector_error:{exc.__class__.__name__}"},
                ensure_ascii=False,
                sort_keys=True,
            )
        )
        return 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
