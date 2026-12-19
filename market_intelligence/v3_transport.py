"""Shared strict-TLS GET/POST transport, UTC normalization, secret guards, and atomic I/O for V3."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import html
import http.client
import json
import os
from pathlib import Path
import re
import socket
import ssl
import tempfile
import threading
import time
from typing import Any, Callable, Iterator, Mapping, Sequence
import unicodedata
from urllib.parse import unquote
import zlib

from . import daily_live
from .models import Invalid, canonical, instant, stamp, text
from .multi_source_fetch import _remaining, _resolve_public
from .sources import TransportError
from .store import external_path
from .v2_collect_daily import _V2CollectHTTPS, _build_strict_ssl_context, _check_collect_environment

MAX_V3_BODY_BYTES = 4 * 1024 * 1024
MAX_V3_JSON_DEPTH = 48
DEFAULT_V3_TIMEOUT_SECONDS = 25

# Strict V3 host allowlist: excludes SEC EDGAR (sec.gov) and CNINFO PDF host (static.cninfo.com.cn).
V3_ALLOWED_HOSTS = frozenset(
    {
        "api.tushare.pro",
        "api.369.top",
        "query.sse.com.cn",
        "www.szse.cn",
        "www.swsresearch.com",
        "www.cninfo.com.cn",
        "www.federalreserve.gov",
        "www.hkex.com.hk",
        "nvidianews.nvidia.com",
        "investor.nvidia.com",
        "www.bls.gov",
        "api.bls.gov",
        "zhibo.sina.com.cn",
        "np-weblist.eastmoney.com",
        "api-one-wscn.awtmt.com",
    }
)

FORBIDDEN_V3_HOSTS = frozenset(
    {
        "data.sec.gov",
        "www.sec.gov",
        "static.cninfo.com.cn",
    }
)

_ALL_CI_ENV_VARS = (
    "CI",
    "GITHUB_ACTIONS",
    "GITLAB_CI",
    "BUILDKITE",
    "CIRCLECI",
    "TRAVIS",
    "TF_BUILD",
    "JENKINS_URL",
)

_TRANSIENT_RETRY_CODES = frozenset(
    {
        "collect_timeout",
        "collect_connection_error",
        "collect_tls_error",
        "collect_dns_error",
        "dns_timeout",
        "http_status_429",
        "http_status_500",
        "http_status_502",
        "http_status_503",
        "http_status_504",
    }
)

_LIVE_V3_TOKEN = object()


def default_v3_data_dir() -> Path:
    """Return isolated local V3 external data directory without touching V1 or V2."""
    return Path.home() / ".local" / "share" / "a-share-market-intelligence" / "v3"


def external_v3_dir(data_dir: str | Path) -> Path:
    """Validate an external V3 storage directory (outside Git checkouts and V1/V2 roots)."""
    raw = Path(data_dir)
    if not raw.is_absolute():
        raise Invalid("absolute external store path required")
    if raw.exists() and not raw.is_dir():
        raise Invalid("v3_data_dir_must_be_directory")
    probe = external_path(raw / ".v3_dir_probe")
    root = probe.parent
    if any(
        part.lower().startswith(("p4firstdata", "p4livenews")) or part.lower() == "daily_briefs"
        for part in root.parts
    ):
        raise Invalid("protected_v1_path_forbidden")
    v1_v2_markers = (
        "daily_briefs",
        "gemini_brief_budget.sqlite3",
        "p4firstdata_indices.sqlite3",
        "v2_market.sqlite3",
        "v2_events.sqlite3",
        "v2_budget.sqlite3",
    )
    if any((root / marker).exists() for marker in v1_v2_markers):
        raise Invalid("v3_workspace_must_not_overlap_v1_or_v2")
    return root


def normalize_utc_key(value: str | datetime) -> str:
    """Convert any aware timestamp into fixed-width sortable UTC format YYYY-MM-DDTHH:MM:SS.ffffffZ."""
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise Invalid("aware_timestamp_required")
        dt = value.astimezone(timezone.utc)
    elif isinstance(value, str):
        dt = instant(value).astimezone(timezone.utc)
    else:
        raise Invalid("aware_timestamp_required")
    return (
        f"{dt.year:04d}-{dt.month:02d}-{dt.day:02d}T"
        f"{dt.hour:02d}:{dt.minute:02d}:{dt.second:02d}.{dt.microsecond:06d}Z"
    )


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


def _validate_ascii_secret(raw: str, error_code: str) -> str:
    cleaned = raw.strip()
    if not cleaned.isascii() or not all(32 < ord(ch) < 127 for ch in cleaned):
        raise Invalid(error_code)
    return cleaned


def resolve_v3_env_secrets(
    *,
    require_369: bool = False,
    require_tushare: bool = False,
    require_deepseek: bool = False,
) -> dict[str, str]:
    """Resolve optional/required runtime secrets into process env only; never log or persist secrets."""
    resolved: dict[str, str] = {}

    tushare_tok = os.environ.get("TUSHARE_TOKEN", "").strip()
    if not tushare_tok:
        reg_ts = _read_windows_user_env("TUSHARE_TOKEN")
        if reg_ts:
            tushare_tok = reg_ts.strip()
            if tushare_tok:
                os.environ["TUSHARE_TOKEN"] = tushare_tok
    if tushare_tok:
        resolved["TUSHARE_TOKEN"] = _validate_ascii_secret(tushare_tok, "invalid_tushare_token")
    elif require_tushare:
        raise Invalid("missing_tushare_token")

    k369 = os.environ.get("DATA369_API_KEY", "").strip()
    if not k369:
        reg_369 = _read_windows_user_env("DATA369_API_KEY")
        if reg_369:
            k369 = reg_369.strip()
            if k369:
                os.environ["DATA369_API_KEY"] = k369
    if k369:
        resolved["DATA369_API_KEY"] = _validate_ascii_secret(k369, "invalid_data369_api_key")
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
        resolved["DEEPSEEK_API_KEY"] = _validate_ascii_secret(ds_key, "invalid_deepseek_api_key")
    elif require_deepseek:
        raise Invalid("missing_deepseek_api_key")

    return resolved


_UNICODE_ESCAPE_RE = re.compile(r"\\u([0-9a-fA-F]{4})")
_UNICODE8_ESCAPE_RE = re.compile(r"\\U([0-9a-fA-F]{8})")
_HEX_ESCAPE_RE = re.compile(r"\\x([0-9a-fA-F]{2})")


def _unescape_text_variants(raw_str: str) -> str:
    if "\\" not in raw_str:
        return raw_str
    replaced = _UNICODE_ESCAPE_RE.sub(lambda m: chr(int(m.group(1), 16)), raw_str)

    def _sub_u8(match: re.Match[str]) -> str:
        cp = int(match.group(1), 16)
        return chr(cp) if 0 <= cp <= 0x10FFFF else match.group(0)

    replaced = _UNICODE8_ESCAPE_RE.sub(_sub_u8, replaced)
    replaced = _HEX_ESCAPE_RE.sub(lambda m: chr(int(m.group(1), 16)), replaced)
    if any(0xD800 <= ord(ch) <= 0xDFFF for ch in replaced):
        replaced = replaced.encode("utf-16", "surrogatepass").decode("utf-16", "ignore")
    return replaced.replace("\\/", "/").replace('\\"', '"')


def sanitize_utf8_text(val: Any, *, max_len: int = 256) -> str:
    """Coerce any value to valid UTF-8 text without lone surrogates and bounded length."""
    if val is None:
        return ""
    raw = str(val)
    clean = raw.encode("utf-8", errors="replace").decode("utf-8")
    return clean[:max_len]


def _collect_text_variants(obj: Any, out: list[str], _depth: int = 0) -> None:
    if _depth > 8:
        return
    if isinstance(obj, Mapping):
        for k, v in obj.items():
            _collect_text_variants(k, out, _depth + 1)
            _collect_text_variants(v, out, _depth + 1)
    elif isinstance(obj, (list, tuple, set)):
        for item in obj:
            _collect_text_variants(item, out, _depth + 1)
    elif isinstance(obj, str):
        seen_local: set[str] = {obj}
        frontier: list[str] = [obj]
        for _ in range(6):
            next_frontier: list[str] = []
            for s in frontier:
                cands = [unicodedata.normalize("NFKC", s)]
                if "\\\\" in s:
                    cands.append(s.replace("\\\\", "\\"))
                if "\\" in s:
                    cands.append(_unescape_text_variants(s))
                for c in list(cands):
                    if "\\\\" in c:
                        cands.append(c.replace("\\\\", "\\"))
                    if "\\" in c:
                        cands.append(_unescape_text_variants(c))
                    if "%" in c:
                        cands.append(unquote(c))
                    if "&" in c:
                        cands.append(html.unescape(c))
                for c in list(cands):
                    cands.append(unicodedata.normalize("NFKC", c))
                for c in cands:
                    if c not in seen_local:
                        seen_local.add(c)
                        out.append(c)
                        next_frontier.append(c)
            if not next_frontier:
                break
            frontier = next_frontier

        for cand_raw in list(seen_local):
            stripped = cand_raw.lstrip()
            if stripped.startswith(("{", "[")):
                try:
                    _collect_text_variants(json.loads(stripped), out, _depth + 1)
                except ValueError:
                    pass
    elif isinstance(obj, (bytes, bytearray)):
        text_val = bytes(obj).decode("utf-8", errors="ignore")
        if text_val:
            out.append(text_val)
            _collect_text_variants(text_val, out, _depth + 1)


def guard_secret_reflection(payload: Any, secret_values: Sequence[str]) -> None:
    """Reject literal, structured, NFKC-equivalent, or Unicode-escaped secret reflection in headers/bodies/diagnostics."""
    active_secrets: list[str] = []
    seen_s: set[str] = set()
    for s in secret_values:
        if type(s) is str and s:
            for cand in (s, unicodedata.normalize("NFKC", s)):
                if cand and cand not in seen_s:
                    seen_s.add(cand)
                    active_secrets.append(cand)
    if not active_secrets:
        return

    text_variants: list[str] = []
    parsed_obj: Any = None
    _collect_text_variants(payload, text_variants)
    if isinstance(payload, (bytes, bytearray)):
        text_val = bytes(payload).decode("utf-8", errors="ignore")
        if text_val.lstrip().startswith(("{", "[")):
            try:
                parsed_obj = json.loads(text_val)
            except ValueError:
                parsed_obj = None
    elif isinstance(payload, str):
        if payload.lstrip().startswith(("{", "[")):
            try:
                parsed_obj = json.loads(payload)
            except ValueError:
                parsed_obj = None

    for secret in active_secrets:
        daily_live._guard_key(payload, secret)
        if parsed_obj is not None:
            daily_live._guard_key(parsed_obj, secret)
        for variant in text_variants:
            daily_live._guard_key(variant, secret)


def assert_non_ci_network_allowed() -> None:
    """Enforce hard CI/env fail-closed checks before any live V3 network transport."""
    _check_collect_environment()
    for var in _ALL_CI_ENV_VARS:
        if os.environ.get(var, "").strip():
            raise Invalid("network_dispatch_forbidden_in_ci")


def _decode_v3_body(body: bytes, encoding: str) -> bytes:
    if type(body) is not bytes or len(body) > MAX_V3_BODY_BYTES:
        raise Invalid("invalid_or_oversize_collect_body")
    if encoding == "identity":
        return body
    if encoding not in ("gzip", "deflate"):
        raise Invalid(f"unsupported_collect_encoding:{encoding}")
    windows = (zlib.MAX_WBITS | 16,) if encoding == "gzip" else (zlib.MAX_WBITS, -zlib.MAX_WBITS)
    for window in windows:
        decoder = zlib.decompressobj(window)
        try:
            expanded = decoder.decompress(body, MAX_V3_BODY_BYTES + 1)
        except zlib.error:
            continue
        if len(expanded) > MAX_V3_BODY_BYTES:
            raise Invalid("oversize_decoded_collect_body")
        if not decoder.eof or decoder.unused_data or decoder.unconsumed_tail:
            raise Invalid("corrupt_compressed_collect_body")
        return expanded
    raise Invalid(f"invalid_compressed_collect_body:{encoding}")


def _read_bounded_v3_response(response: http.client.HTTPResponse, deadline: float) -> bytes:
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
        if len(digits) > len(str(MAX_V3_BODY_BYTES)) or int(digits) > MAX_V3_BODY_BYTES:
            raise TransportError("response_too_large")
        expected = int(digits)
    body = bytearray()
    while True:
        _remaining(deadline)
        chunk = response.read1(min(65_536, MAX_V3_BODY_BYTES + 1 - len(body)))
        if not chunk:
            break
        body.extend(chunk)
        if len(body) > MAX_V3_BODY_BYTES:
            raise TransportError("response_too_large")
    if expected is not None and expected != len(body):
        raise TransportError("invalid_http_response")
    return bytes(body)


def validate_v3_request_spec(request: Mapping[str, Any]) -> dict[str, Any]:
    """Validate host/method/port/redirect invariants for an outbound V3 data request."""
    if not isinstance(request, Mapping):
        raise Invalid("invalid_collect_request")
    host = request.get("host")
    method = request.get("method")
    port = request.get("port")
    redirect = request.get("redirect")
    path = request.get("path")
    body = request.get("body")

    if type(host) is not str or host in FORBIDDEN_V3_HOSTS or host not in V3_ALLOWED_HOSTS:
        raise Invalid("invalid_collect_request_host")
    if method not in ("GET", "POST"):
        raise Invalid("invalid_collect_request_method")
    if port != 443 or redirect is not False:
        raise Invalid("invalid_collect_request")
    if type(path) is not str or not path.startswith("/") or len(path) > 4096:
        raise Invalid("invalid_collect_request_path")
    path_seg = path.split("?", 1)[0].split("#", 1)[0]
    for _ in range(8):
        unq = unquote(path_seg)
        if unq == path_seg:
            break
        path_seg = unq
    if unquote(path_seg) != path_seg:
        raise Invalid("invalid_collect_request_path")
    clean_segs = [
        unicodedata.normalize("NFKC", seg.split(";", 1)[0]).strip()
        for seg in path_seg.split("/")
    ]
    norm_path = "/".join(clean_segs)
    if norm_path.lower().endswith(".pdf") or any(s.lower().endswith(".pdf") for s in clean_segs if s):
        raise Invalid("pdf_fetch_permanently_forbidden")
    if method == "GET" and body is not None:
        raise Invalid("get_request_cannot_carry_body")
    if body is not None and (type(body) is not bytes or len(body) > MAX_V3_BODY_BYTES):
        raise Invalid("invalid_collect_request_body")

    raw_headers = request.get("headers") or {}
    if not isinstance(raw_headers, Mapping):
        raise Invalid("invalid_collect_request_headers")
    headers = {str(k): str(v) for k, v in raw_headers.items()}
    if host != "api.369.top":
        headers = {k: v for k, v in headers.items() if k.lower() != "x-api-key"}
    headers = {k: v for k, v in headers.items() if k.lower() != "authorization"}

    return {
        "host": host,
        "method": method,
        "port": 443,
        "redirect": False,
        "path": path,
        "body": body,
        "headers": headers,
    }


def _guard_outgoing_v3_request(
    raw_request: Mapping[str, Any],
    spec: Mapping[str, Any],
    secret_values: Sequence[str],
    *,
    authorized_auth_secret: str | None = None,
) -> None:
    """Prevent accidental leakage of secrets in generic outgoing headers, paths, or POST bodies."""
    host = spec["host"]
    body = spec.get("body")
    parsed_tushare_body: dict[str, Any] | None = None
    if host == "api.tushare.pro" and (spec.get("method") == "POST" or body is not None):
        if body is None or not body:
            raise Invalid("invalid_tushare_request_json")
        try:
            parsed_body = parse_json_bytes_strict(body, parse_decimal=False)
        except Invalid as exc:
            code = exc.args[0] if exc.args else ""
            if code.startswith(("duplicate_json_key", "nonfinite_json_constant", "excessive_json_depth", "malformed_json_brackets")):
                raise
            raise Invalid("invalid_tushare_request_json") from None
        if not isinstance(parsed_body, dict):
            raise Invalid("invalid_tushare_request_json")
        parsed_tushare_body = parsed_body

    active = [s for s in secret_values if type(s) is str and s]
    if not active:
        return
    guard_secret_reflection(spec["path"], active)

    raw_headers = raw_request.get("headers") or {}
    headers_to_check = list(raw_headers.items()) + list((spec.get("headers") or {}).items())
    for hk, hv in headers_to_check:
        guard_secret_reflection(hk, active)
        if host == "api.369.top" and str(hk).lower() == "x-api-key":
            if authorized_auth_secret is not None and str(hv) == authorized_auth_secret:
                other = [s for s in active if s != authorized_auth_secret]
                if other:
                    guard_secret_reflection(hv, other)
                continue
        guard_secret_reflection(hv, active)

    if body is not None:
        if parsed_tushare_body is not None:
            body_no_tok = {k: v for k, v in parsed_tushare_body.items() if k != "token"}
            guard_secret_reflection(body_no_tok, active)
            if "token" in parsed_tushare_body:
                tok_val = parsed_tushare_body["token"]
                if authorized_auth_secret is not None and tok_val == authorized_auth_secret:
                    other = [s for s in active if s != authorized_auth_secret]
                    if other:
                        guard_secret_reflection(tok_val, other)
                else:
                    guard_secret_reflection(tok_val, active)
            return
        guard_secret_reflection(body, active)


def v3_https_transport(
    request: Mapping[str, Any],
    *,
    _token: object = None,
    secret_values: Sequence[str] = (),
    authorized_auth_secret: str | None = None,
    timeout_seconds: float = DEFAULT_V3_TIMEOUT_SECONDS,
) -> tuple[int, dict[str, str], bytes]:
    """Strict-TLS public-IP-pinned HTTPS transport supporting GET and POST for V3."""
    if _token is not _LIVE_V3_TOKEN:
        raise Invalid("direct_live_transport_forbidden")
    assert_non_ci_network_allowed()
    spec = validate_v3_request_spec(request)
    _guard_outgoing_v3_request(
        request,
        spec,
        secret_values,
        authorized_auth_secret=authorized_auth_secret,
    )
    host = spec["host"]
    timeout = max(1.0, float(timeout_seconds))
    deadline = time.monotonic() + timeout
    conn: _V2CollectHTTPS | None = None
    timer = None
    try:
        ssl_ctx = _build_strict_ssl_context(host)
        address = _resolve_public(host, deadline)[0]
        conn = _V2CollectHTTPS(host, address, deadline, ssl_ctx)
        conn.debuglevel = 0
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
        conn.request(spec["method"], spec["path"], body=spec["body"], headers=spec["headers"])
        with conn.getresponse() as resp:
            raw_pairs = resp.getheaders()
            if any(k.lower() == "content-type" and "application/pdf" in v.lower() for k, v in raw_pairs):
                raise Invalid("pdf_response_forbidden")
            resp_headers: dict[str, str] = {}
            for k, v in raw_pairs:
                if k.lower() == "content-type" and any(ek.lower() == "content-type" for ek in resp_headers):
                    existing_k = next(ek for ek in resp_headers if ek.lower() == "content-type")
                    resp_headers[existing_k] = f"{resp_headers[existing_k]}, {v}"
                else:
                    resp_headers[k] = v
            raw = _read_bounded_v3_response(resp, deadline) if resp.status == 200 else b""
            _remaining(deadline)
            guard_secret_reflection(raw_pairs, secret_values)
            guard_secret_reflection(raw, secret_values)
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
        if conn is not None:
            conn.close()


def extract_200_v3_body(
    response: tuple[int, dict[str, str], bytes],
    *,
    secret_values: Sequence[str] = (),
) -> bytes:
    """Validate status=200, forbid redirects, decode compression, and check secret reflection."""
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
    ctypes = [v.strip().lower() for k, v in headers.items() if k.lower() == "content-type"]
    if any("application/pdf" in ct for ct in ctypes):
        raise Invalid("pdf_response_forbidden")
    decoded = _decode_v3_body(body, encs[0] if encs else "identity")
    idx = 0
    n_dec = len(decoded)
    while idx < n_dec:
        if decoded[idx] in (0x20, 0x09, 0x0A, 0x0D, 0x0B, 0x0C):
            idx += 1
        elif decoded[idx : idx + 3] == b"\xef\xbb\xbf":
            idx += 3
        else:
            break
    if decoded[idx : idx + 5].upper() == b"%PDF-":
        raise Invalid("pdf_body_forbidden")
    guard_secret_reflection(headers, secret_values)
    guard_secret_reflection(decoded, secret_values)
    return decoded


def dispatch_v3_request(
    request: Mapping[str, Any],
    *,
    allow_network: bool = False,
    transport: Callable[[dict[str, Any]], tuple[int, dict[str, str], bytes]] | None = None,
    secret_values: Sequence[str] = (),
    authorized_auth_secret: str | None = None,
    timeout_seconds: float = DEFAULT_V3_TIMEOUT_SECONDS,
) -> bytes:
    """Dispatch a single validated GET/POST request through live or injected mock transport."""
    if type(allow_network) is not bool:
        raise Invalid("allow_network_must_be_bool")
    spec = validate_v3_request_spec(request)
    _guard_outgoing_v3_request(
        request,
        spec,
        secret_values,
        authorized_auth_secret=authorized_auth_secret,
    )
    if transport is None:
        if allow_network is not True:
            raise Invalid("network_opt_in_required")
        assert_non_ci_network_allowed()
        resp = v3_https_transport(
            request,
            _token=_LIVE_V3_TOKEN,
            secret_values=secret_values,
            authorized_auth_secret=authorized_auth_secret,
            timeout_seconds=timeout_seconds,
        )
    else:
        if not callable(transport) or transport is v3_https_transport:
            raise Invalid("live_transport_must_not_be_injected")
        req_copy = dict(request)
        req_copy.update(
            {
                "host": spec["host"],
                "method": spec["method"],
                "port": 443,
                "redirect": False,
                "path": spec["path"],
                "body": spec["body"],
                "headers": spec["headers"],
            }
        )
        resp = transport(req_copy)
    return extract_200_v3_body(resp, secret_values=secret_values)


def fetch_with_retry(
    request: Mapping[str, Any],
    *,
    allow_network: bool = False,
    transport: Callable[[dict[str, Any]], tuple[int, dict[str, str], bytes]] | None = None,
    secret_values: Sequence[str] = (),
    authorized_auth_secret: str | None = None,
    max_attempts: int = 3,
    base_delay_seconds: float = 0.5,
    sleep_fn: Callable[[float], None] = time.sleep,
    retry_codes: frozenset[str] = _TRANSIENT_RETRY_CODES,
    timeout_seconds: float = DEFAULT_V3_TIMEOUT_SECONDS,
) -> tuple[bytes, int]:
    """Fetch with bounded exponential backoff retries; returns (decoded_bytes, attempts_used)."""
    if type(allow_network) is not bool:
        raise Invalid("allow_network_must_be_bool")
    if type(max_attempts) is not int or not 1 <= max_attempts <= 6:
        raise Invalid("invalid_retry_attempts")
    last_exc: Invalid | None = None
    for idx in range(max_attempts):
        try:
            body = dispatch_v3_request(
                request,
                allow_network=allow_network,
                transport=transport,
                secret_values=secret_values,
                authorized_auth_secret=authorized_auth_secret,
                timeout_seconds=timeout_seconds,
            )
            return body, idx + 1
        except Invalid as exc:
            last_exc = exc
            code = exc.args[0] if exc.args else ""
            should_retry = (
                idx + 1 < max_attempts
                and any(code == rc or code.startswith(rc + ":") for rc in retry_codes)
            )
            if not should_retry:
                raise
            delay = float(base_delay_seconds) * (2**idx)
            if delay > 0:
                sleep_fn(delay)
    assert last_exc is not None
    raise last_exc


_SAFE_PUBLIC_JSON_KEYS = frozenset({"api_name", "token", "params", "fields"})


def _unique_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in pairs:
        if k in out:
            if k in _SAFE_PUBLIC_JSON_KEYS:
                raise Invalid(f"duplicate_json_key:{k}")
            raise Invalid("duplicate_json_key")
        out[k] = v
    return out


def _reject_nonfinite(token: str) -> Any:
    raise Invalid(f"nonfinite_json_constant:{token}")


def _check_json_depth(raw_text: str, *, max_depth: int = MAX_V3_JSON_DEPTH) -> None:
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
            if depth > max_depth:
                raise Invalid("excessive_json_depth")
        elif ch in "]}":
            depth -= 1
            if depth < 0:
                raise Invalid("malformed_json_brackets")


def parse_json_bytes_strict(body: bytes, *, parse_decimal: bool = False) -> Any:
    """Strictly parse bounded UTF-8 JSON rejecting HTML shells, BOM, duplicate keys, NaN/Inf, deep nesting."""
    if type(body) is not bytes or not 0 < len(body) <= MAX_V3_BODY_BYTES:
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
    kwargs: dict[str, Any] = {
        "object_pairs_hook": _unique_pairs,
        "parse_constant": _reject_nonfinite,
    }
    if parse_decimal:
        kwargs["parse_float"] = Decimal
    try:
        return json.loads(raw_text, **kwargs)
    except Invalid:
        raise
    except ValueError as exc:
        raise Invalid("malformed_collect_json") from exc


def atomic_write_bytes(path: str | Path, raw: bytes) -> Path:
    """Atomically write bytes to an external file with SHA-256 verification and fsync."""
    checked = external_path(path)
    checked.parent.mkdir(parents=True, exist_ok=True)
    expected_sha = hashlib.sha256(raw).hexdigest()
    fd, tmp_name = tempfile.mkstemp(prefix=".v3_", suffix=".tmp", dir=str(checked.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, checked)
        if hashlib.sha256(checked.read_bytes()).hexdigest() != expected_sha:
            raise Invalid("v3_atomic_write_hash_mismatch")
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise
    return checked


def atomic_write_json(path: str | Path, payload: Any) -> Path:
    """Serialize deterministic JSON (no NaN) and write atomically."""
    raw = (
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False) + "\n"
    ).encode("utf-8")
    return atomic_write_bytes(path, raw)


@contextmanager
def advisory_file_lock(lock_path: str | Path, *, timeout_seconds: float = 5.0) -> Iterator[None]:
    """Cross-platform exclusive lockfile guard for concurrent sidecar/ledger updates."""
    target = external_path(lock_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    deadline = time.monotonic() + max(0.1, float(timeout_seconds))
    while True:
        try:
            fd = os.open(target, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            try:
                os.write(fd, f"{os.getpid()}\n".encode("ascii"))
            finally:
                os.close(fd)
            break
        except (FileExistsError, PermissionError):
            if time.monotonic() >= deadline:
                raise Invalid(f"file_lock_timeout:{target.name}") from None
            time.sleep(0.02)
    try:
        yield
    finally:
        target.unlink(missing_ok=True)
