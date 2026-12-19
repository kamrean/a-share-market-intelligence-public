"""Strategy 1 dual-source daily collector (Tushare Pro primary + isolated AkShare / V2 public / local fallback)."""

from __future__ import annotations

import argparse
from datetime import date, datetime, time as dt_time
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import json
import os
from pathlib import Path
import re
import subprocess
import time
from typing import Any, Callable, Mapping, Sequence

from .models import Invalid, instant, stamp, text, utc_now
from .v2_collect_daily import (
    _ALL_BENCHMARKS,
    _DEFAULT_MIN_NEWS_SOURCES,
    _MAX_CROSS_RATIO,
    _MIN_CROSS_RATIO,
    build_369_request,
    build_sse_turnover_request,
    build_sws_current_request,
    build_sws_history_request,
    build_sws_sw_index_request,
    build_szse_turnover_request,
    parse_369_benchmarks,
    parse_sse_a_share_turnover,
    parse_sws_current_l1,
    parse_sws_history_l1,
    parse_szse_a_share_turnover,
    verify_sws_current_post_close,
)
from .v2_contracts import V2Contract, V2Taxonomy, load_v2_contract, load_v2_taxonomy, resolve_sector_code
from .v2_event_ingest import SHANGHAI_TZ
from .v2_market_ingest import AMOUNT_UNIT_FACTORS, VOLUME_UNIT_FACTORS, decimal_to_str
from .v3_calendar import load_v3_calendar, prev_trading_day
from .v3_contracts import load_v3_extension_contract
from .v3_market_store import ALLOWED_ORIGIN_KINDS, ALLOWED_RECORD_KINDS, V3MarketStore, _opt_decimal_str
from .v3_transport import (
    assert_non_ci_network_allowed,
    default_v3_data_dir,
    dispatch_v3_request,
    external_v3_dir,
    fetch_with_retry,
    guard_secret_reflection,
    normalize_utc_key,
    parse_json_bytes_strict,
    resolve_v3_env_secrets,
)

TUSHARE_HOST = "api.tushare.pro"
TUSHARE_PATH = "/"
DEFAULT_AKSHARE_TIMEOUT_SECONDS = 120

_ZERO = Decimal("0")
_ONE = Decimal("1")
_HUNDRED = Decimal("100")
_THOUSAND = Decimal("1000")
_TEN_THOUSAND = Decimal("10000")
_MILLION = Decimal("1000000")
_HUNDRED_MILLION = Decimal("100000000")

# Strict safe allowlist for AkShare isolated subprocess child environment (NEVER passes secrets/CI vars).
_SAFE_CHILD_ENV_KEYS = (
    "SYSTEMROOT",
    "WINDIR",
    "COMSPEC",
    "PATHEXT",
    "PATH",
    "TEMP",
    "TMP",
    "HOME",
    "USERPROFILE",
    "LOCALAPPDATA",
    "APPDATA",
    "LANG",
    "LC_ALL",
)

# Inline script executed strictly inside isolated a-share-akshare-venv; writes bounded JSON marker line to stdout.
_AKSHARE_JSON_PREFIX = "__V3_AKSHARE_JSON__="
_AKSHARE_HELPER_SCRIPT = r"""
import json, os, sys
from datetime import datetime, timedelta, timezone

req = json.loads(sys.stdin.read())
domain = req.get("domain")
trade_date = req.get("trade_date", "")
td_compact = trade_date.replace("-", "")
sh_today = datetime.now(timezone(timedelta(hours=8))).date().isoformat()
result = {"domain": domain, "trade_date": trade_date, "status": "unsupported", "rows": [], "errors": []}

try:
    import akshare as ak
except Exception as exc:
    result["status"] = "import_error"
    result["error"] = f"{type(exc).__name__}: {exc}"
    print("__V3_AKSHARE_JSON__=" + json.dumps(result, ensure_ascii=False))
    sys.exit(0)

def _records(df):
    if df is None:
        return []
    return df.where(df.notnull(), None).to_dict(orient="records")

try:
    if domain == "benchmark_ohlc":
        rows = []
        specs = (
            ("000001.SH", "000001", "sh000001"),
            ("399001.SZ", "399001", "sz399001"),
            ("399006.SZ", "399006", "sz399006"),
        )
        for sym, code6, ak_sym in specs:
            recs = []
            for fn_name in ("index_zh_a_hist", "index_zh_daily_tx", "stock_zh_index_daily_tx"):
                fn = getattr(ak, fn_name, None)
                if fn is None:
                    continue
                try:
                    if fn_name == "index_zh_a_hist":
                        df = fn(symbol=code6, period="daily", start_date=td_compact, end_date=td_compact)
                    else:
                        df = fn(symbol=ak_sym)
                    if df is not None and not df.empty:
                        recs = _records(df)[-15:]
                        if any(
                            trade_date
                            in {
                                str(rv or "").strip()[:10]
                                for rk, rv in r.items()
                                if str(rk).strip().lower() in ("date", "日期", "交易日期", "trade_date")
                                and rv is not None
                                and str(rv).strip()
                            }
                            for r in recs
                        ):
                            break
                except Exception as exc:
                    result["errors"].append(f"{fn_name}:{sym}:{type(exc).__name__}")
                    continue
            for r in recs:
                date_vals = {
                    str(rk): str(rv or "").strip()[:10]
                    for rk, rv in r.items()
                    if str(rk).strip().lower() in ("date", "日期", "交易日期", "trade_date")
                    and rv is not None
                    and str(rv).strip()
                }
                if trade_date in date_vals.values():
                    row_obj = {
                        "symbol": sym,
                        "open": r.get("open") if r.get("open") is not None else r.get("开盘"),
                        "high": r.get("high") if r.get("high") is not None else r.get("最高"),
                        "low": r.get("low") if r.get("low") is not None else r.get("最低"),
                        "close": r.get("close") if r.get("close") is not None else r.get("收盘"),
                        "amount": r.get("amount") if r.get("amount") is not None else r.get("成交额"),
                        "volume": r.get("volume") if r.get("volume") is not None else r.get("成交量"),
                    }
                    for dk, dv in date_vals.items():
                        row_obj[dk] = dv
                    if not any(k.lower() == "trade_date" for k in date_vals) and len(set(date_vals.values())) == 1:
                        row_obj["trade_date"] = trade_date
                    rows.append(row_obj)
                    break
        result["status"] = "ok" if rows else "empty"
        result["rows"] = rows
    elif domain == "sw_l1_daily_valuation":
        rows = []
        fn_hist = getattr(ak, "index_analysis_daily_sw", None)
        if fn_hist is not None:
            try:
                df = fn_hist(symbol="一级行业", start_date=td_compact, end_date=td_compact)
                if df is not None and not df.empty:
                    rows = _records(df)
            except Exception as exc:
                result["errors"].append(f"index_analysis_daily_sw:{type(exc).__name__}")
        if not rows and trade_date == sh_today:
            for fn_name in ("index_first_info_sw", "sw_index_first_info"):
                fn = getattr(ak, fn_name, None)
                if fn is None:
                    continue
                try:
                    df = fn()
                    if df is not None and not df.empty:
                        rows = _records(df)
                        break
                except Exception as exc:
                    result["errors"].append(f"{fn_name}:{type(exc).__name__}")
                    continue
        result["status"] = "ok" if rows else "empty"
        result["rows"] = rows
    elif domain == "flow":
        flow_rows = []
        for exch, fn_name in (("SSE", "stock_margin_sse"), ("SZSE", "stock_margin_szse")):
            fn = getattr(ak, fn_name, None)
            if fn is None:
                continue
            try:
                df = fn(start_date=td_compact, end_date=td_compact) if exch == "SSE" else fn(date=td_compact)
                recs = _records(df)
                if recs:
                    flow_rows.append({"exchange": exch, "trade_date": trade_date, "rows": recs})
            except Exception as exc:
                result["errors"].append(f"{fn_name}:{type(exc).__name__}")
                continue
        result["status"] = "ok" if flow_rows else "empty"
        result["rows"] = flow_rows
    elif domain == "macro":
        macro_rows = []
        for series_name, fn_names in (
            ("cn_lpr", ("interest_rate_lpr_em", "macro_china_lpr")),
            ("cn_shibor", ("interest_rate_shibor_js", "macro_china_shibor_all")),
        ):
            for fn_name in fn_names:
                fn = getattr(ak, fn_name, None)
                if fn is None:
                    continue
                try:
                    df = fn()
                    recs = _records(df)
                    if recs:
                        macro_rows.append({"series": series_name, "rows": recs[-10:]})
                        break
                except Exception as exc:
                    result["errors"].append(f"{fn_name}:{type(exc).__name__}")
                    continue
        result["status"] = "ok" if macro_rows else "empty"
        result["rows"] = macro_rows
    else:
        result["status"] = "unsupported_domain"
except Exception as exc:
    result["status"] = "error"
    result["error"] = f"{type(exc).__name__}: {exc}"

print("__V3_AKSHARE_JSON__=" + json.dumps(result, ensure_ascii=False, default=str))
"""


def default_akshare_python() -> Path:
    """Return isolated AkShare helper venv interpreter outside workspace and locked CI venv."""
    env_override = os.environ.get("V3_AKSHARE_PYTHON", "").strip()
    if env_override:
        return Path(env_override)
    local_app = os.environ.get("LOCALAPPDATA")
    base = Path(local_app) if local_app else (Path.home() / "AppData" / "Local")
    return base / "a-share-akshare-venv" / "Scripts" / "python.exe"


def _parse_iso_date(val: Any, label: str = "trade_date") -> str:
    if type(val) is not str or len(val) != 10:
        raise Invalid(f"invalid_{label}")
    try:
        parsed = date.fromisoformat(val)
    except ValueError as exc:
        raise Invalid(f"invalid_{label}") from exc
    if parsed.isoformat() != val:
        raise Invalid(f"invalid_{label}")
    return val


def _opt_dec(val: Any) -> Decimal | None:
    if val is None or isinstance(val, bool):
        return None
    cleaned = str(val).replace(",", "").strip()
    if not cleaned or cleaned in ("-", "--", "NaN", "nan", "None"):
        return None
    try:
        d = val if isinstance(val, Decimal) else Decimal(cleaned)
    except (InvalidOperation, ValueError):
        return None
    return d if d.is_finite() else None


def _req_pos_dec(val: Any, label: str) -> Decimal:
    d = _opt_dec(val)
    if d is None or d <= _ZERO:
        raise Invalid(f"missing_or_nonpositive_{label}")
    return d


def build_tushare_request(
    api_name: str,
    *,
    token: str,
    params: Mapping[str, Any],
    fields: Sequence[str] = (),
) -> dict[str, Any]:
    """Build a strict-TLS POST request for Tushare Pro HTTP API."""
    clean_api = text(api_name, "api_name", 64).strip()
    clean_tok = text(token, "tushare_token", 256).strip()
    payload = {
        "api_name": clean_api,
        "token": clean_tok,
        "params": dict(params),
    }
    if fields:
        payload["fields"] = ",".join(str(f).strip() for f in fields)
    return {
        "endpoint_id": f"tushare_{clean_api}",
        "source_id": f"tushare_{clean_api}",
        "method": "POST",
        "host": TUSHARE_HOST,
        "port": 443,
        "path": TUSHARE_PATH,
        "redirect": False,
        "body": json.dumps(payload, ensure_ascii=False, allow_nan=False).encode("utf-8"),
        "headers": {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Accept-Encoding": "gzip",
        },
    }


def parse_tushare_table(
    body: bytes,
    *,
    required_fields: Sequence[str] = (),
) -> list[dict[str, Any]]:
    """Decode Tushare Pro envelope, verify field schema upfront, and return list of row dicts."""
    payload = parse_json_bytes_strict(body, parse_decimal=True)
    if not isinstance(payload, dict):
        raise Invalid("unrecognized_tushare_envelope")
    code = payload.get("code")
    if code != 0:
        if type(code) is not int:
            raise Invalid("tushare_api_error_invalid_code")
        msg = str(payload.get("msg", "")).strip()
        if code in (40101, 40203) or "权限" in msg or "token" in msg.lower():
            raise Invalid(f"tushare_permission_or_token_error:{code}")
        raise Invalid(f"tushare_api_error:{code}")

    data = payload.get("data")
    if not isinstance(data, dict):
        raise Invalid("unrecognized_tushare_data")
    fields = data.get("fields")
    items = data.get("items")
    if not isinstance(fields, list) or not isinstance(items, list):
        raise Invalid("unrecognized_tushare_table_shape")
    clean_fields = [str(f) for f in fields]
    if len(clean_fields) != len(set(clean_fields)):
        raise Invalid("tushare_duplicate_fields")
    missing = [req for req in required_fields if req not in clean_fields]
    if missing:
        raise Invalid(f"tushare_missing_expected_fields:{','.join(missing)}")

    rows: list[dict[str, Any]] = []
    for item in items:
        if not isinstance(item, list) or len(item) != len(clean_fields):
            raise Invalid("tushare_row_column_mismatch")
        rows.append(dict(zip(clean_fields, item)))
    return rows


def parse_tushare_benchmarks(
    body: bytes,
    *,
    trade_date: str,
    expected_symbols: Sequence[str] = _ALL_BENCHMARKS,
) -> list[dict[str, Any]]:
    """Parse Tushare `index_daily` rows (amount in 千元, vol in 手) into canonical benchmark rows."""
    td = _parse_iso_date(trade_date)
    compact_td = td.replace("-", "")
    exp_set = set(expected_symbols)
    raw_rows = parse_tushare_table(
        body,
        required_fields=("ts_code", "trade_date", "open", "high", "low", "close", "pct_chg"),
    )
    by_sym: dict[str, dict[str, Any]] = {}
    for row in raw_rows:
        sym = str(row.get("ts_code", "")).strip()
        r_date = str(row.get("trade_date", "")).replace("-", "").strip()
        if r_date != compact_td or sym not in exp_set:
            continue
        close = _req_pos_dec(row.get("close"), f"ts_close_{sym}")
        o = _opt_dec(row.get("open"))
        h = _opt_dec(row.get("high"))
        l = _opt_dec(row.get("low"))
        pre = _opt_dec(row.get("pre_close"))
        pct = _opt_dec(row.get("pct_chg"))
        if pct is None and pre and pre > _ZERO:
            pct = (((close / pre) - _ONE) * _HUNDRED).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)
        if pct is None:
            raise Invalid(f"missing_benchmark_pct:{sym}")
        amt_k = _opt_dec(row.get("amount"))
        vol_lots = _opt_dec(row.get("vol"))
        by_sym[sym] = {
            "symbol": sym,
            "open": decimal_to_str(o) if o and o > _ZERO else None,
            "high": decimal_to_str(h) if h and h > _ZERO else None,
            "low": decimal_to_str(l) if l and l > _ZERO else None,
            "close": decimal_to_str(close),
            "prev_close": decimal_to_str(pre) if pre and pre > _ZERO else None,
            "pct_change": decimal_to_str(pct),
            "turnover_cny": decimal_to_str(amt_k * _THOUSAND) if amt_k is not None and amt_k >= _ZERO else None,
            "volume_shares": decimal_to_str(vol_lots * _HUNDRED) if vol_lots is not None and vol_lots >= _ZERO else None,
            "ohlc_status": "obtained" if (o and h and l and o > _ZERO and h >= l > _ZERO) else "missing_ohlc",
        }
    if set(by_sym) != exp_set:
        raise Invalid(f"tushare_incomplete_benchmarks:{sorted(by_sym)}")
    return [by_sym[s] for s in sorted(by_sym)]


def parse_tushare_sw_l1_sectors(
    body: bytes,
    *,
    trade_date: str,
    taxonomy: V2Taxonomy | None = None,
) -> list[dict[str, Any]]:
    """Parse Tushare `sw_daily` rows (amount in 万元, vol in 万股, includes OHLC & PE/PB)."""
    td = _parse_iso_date(trade_date)
    compact_td = td.replace("-", "")
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    raw_rows = parse_tushare_table(
        body,
        required_fields=("ts_code", "trade_date", "name", "close", "pct_change"),
    )
    mapped: dict[str, dict[str, Any]] = {}
    for row in raw_rows:
        if str(row.get("trade_date", "")).replace("-", "").strip() != compact_td:
            continue
        name = str(row.get("name", "")).strip()
        sc = resolve_sector_code(name, tax)
        if sc is None:
            continue
        if sc in mapped:
            raise Invalid(f"tushare_duplicate_sw_sector:{sc}")
        close = _opt_dec(row.get("close"))
        pct = _opt_dec(row.get("pct_change"))
        o = _opt_dec(row.get("open"))
        h = _opt_dec(row.get("high"))
        l = _opt_dec(row.get("low"))
        amt_10k = _opt_dec(row.get("amount"))
        vol_10k = _opt_dec(row.get("vol"))
        pe = _opt_dec(row.get("pe"))
        pb = _opt_dec(row.get("pb"))
        is_valid = close is not None and close > _ZERO and pct is not None and amt_10k is not None and amt_10k > _ZERO
        mapped[sc] = {
            "sector_code": sc,
            "open": decimal_to_str(o) if o and o > _ZERO else None,
            "high": decimal_to_str(h) if h and h > _ZERO else None,
            "low": decimal_to_str(l) if l and l > _ZERO else None,
            "close": decimal_to_str(close) if close and close > _ZERO else None,
            "prev_close": None,
            "pct_change": decimal_to_str(pct) if pct is not None else None,
            "turnover_cny": decimal_to_str(amt_10k * _TEN_THOUSAND) if amt_10k is not None and amt_10k >= _ZERO else None,
            "volume_shares": decimal_to_str(vol_10k * _TEN_THOUSAND) if vol_10k is not None and vol_10k >= _ZERO else None,
            "pe_ttm": decimal_to_str(pe) if pe is not None else None,
            "pb": decimal_to_str(pb) if pb is not None else None,
            "ohlc_status": "obtained" if (o and h and l and close) else "missing_ohlc",
            "valuation_status": "obtained" if (pe is not None or pb is not None) else "insufficient_valuation_history",
            "is_valid_for_coverage": is_valid,
            "missing_reason_code": None if is_valid else "tushare_incomplete_sector_fields",
        }
    return [mapped[k] for k in sorted(mapped)]


def sanitize_akshare_child_env(base_env: Mapping[str, str] | None = None) -> dict[str, str]:
    """Construct clean subprocess environment stripping all API keys, secrets, and CI flags."""
    src = base_env if base_env is not None else os.environ
    cleaned = {
        k: str(src[k])
        for k in _SAFE_CHILD_ENV_KEYS
        if k in src and src[k]
    }
    cleaned["PYTHONUTF8"] = "1"
    cleaned["PYTHONIOENCODING"] = "utf-8"
    return cleaned


def run_akshare_subprocess(
    *,
    domain: str,
    trade_date: str,
    allow_network: bool = False,
    akshare_python: str | Path | None = None,
    timeout_seconds: int = DEFAULT_AKSHARE_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    """Execute isolated AkShare subprocess with secret-free env; never fails hard if venv missing."""
    if type(allow_network) is not bool:
        raise Invalid("allow_network_must_be_bool")
    if allow_network is not True:
        raise Invalid("network_opt_in_required")
    assert_non_ci_network_allowed()
    exe = Path(akshare_python) if akshare_python is not None else default_akshare_python()
    if not exe.is_file():
        return {"status": "unavailable", "reason": "akshare_venv_not_found", "rows": []}
    req_json = json.dumps({"domain": domain, "trade_date": trade_date}, ensure_ascii=False)
    try:
        proc = subprocess.run(
            [str(exe), "-B", "-c", _AKSHARE_HELPER_SCRIPT],
            input=req_json,
            capture_output=True,
            text=True,
            encoding="utf-8",
            env=sanitize_akshare_child_env(),
            timeout=max(5, int(timeout_seconds)),
        )
    except subprocess.TimeoutExpired:
        return {"status": "error", "reason": "akshare_timeout", "rows": []}
    except OSError:
        return {"status": "error", "reason": "akshare_os_error", "rows": []}
    if proc.returncode != 0:
        return {"status": "error", "reason": f"akshare_exit_{proc.returncode}", "rows": []}
    json_line = ""
    for line in reversed(proc.stdout.splitlines()):
        stripped = line.strip()
        if stripped.startswith(_AKSHARE_JSON_PREFIX):
            json_line = stripped[len(_AKSHARE_JSON_PREFIX) :]
            break
    if not json_line:
        json_line = proc.stdout.strip().splitlines()[-1] if proc.stdout.strip() else "{}"
    try:
        parsed = json.loads(json_line)
    except ValueError:
        return {"status": "error", "reason": "invalid_akshare_json", "rows": []}
    if not isinstance(parsed, dict):
        return {"status": "error", "reason": "invalid_akshare_root", "rows": []}
    return parsed


def _extract_single_row_iso_date(
    row: Mapping[str, Any],
    candidate_keys: Sequence[str],
    error_code: str,
) -> str | None:
    keys_lower = frozenset(k.lower() for k in candidate_keys)
    found: set[str] = set()
    for raw_k, raw_v in row.items():
        if str(raw_k).strip().lower() not in keys_lower:
            continue
        if raw_v is not None and str(raw_v).strip():
            found.add(str(raw_v).strip()[:10])
    if len(found) > 1:
        raise Invalid(f"{error_code}:{sorted(found)}")
    return next(iter(found)) if found else None


def parse_akshare_sw_l1_payload(
    payload: Mapping[str, Any],
    *,
    trade_date: str,
    taxonomy: V2Taxonomy | None = None,
) -> list[dict[str, Any]]:
    """Normalize AkShare `index_analysis_daily_sw` / `index_first_info_sw` SW L1 valuation/daily rows."""
    td = _parse_iso_date(trade_date)
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    if payload.get("status") != "ok" or not isinstance(payload.get("rows"), list):
        return []
    mapped: dict[str, dict[str, Any]] = {}
    for row in payload["rows"]:
        if not isinstance(row, Mapping):
            continue
        raw_pub_date = _extract_single_row_iso_date(
            row,
            ("发布日期", "交易日期", "日期", "trade_date", "date"),
            "akshare_sw_l1_conflicting_dates",
        )
        if raw_pub_date is None or raw_pub_date != td:
            continue
        raw_name = str(
            row.get("指数名称")
            or row.get("行业名称")
            or row.get("swindexname")
            or row.get("name")
            or ""
        ).strip()
        sc = resolve_sector_code(raw_name, tax)
        if sc is None:
            continue
        pe = _opt_dec(
            row.get("TTM(滚动)市盈率")
            or row.get("市盈率")
            or row.get("pe_ttm")
            or row.get("pe")
        )
        pb = _opt_dec(row.get("市净率") or row.get("pb"))
        if pe is None and pb is None:
            continue
        c_val = _opt_dec(row.get("收盘指数") or row.get("close"))
        pct_val = _opt_dec(row.get("涨跌幅") or row.get("pct_change"))
        mapped[sc] = {
            "sector_code": sc,
            "open": None,
            "high": None,
            "low": None,
            "close": decimal_to_str(c_val) if c_val is not None and c_val > _ZERO else None,
            "prev_close": None,
            "pct_change": decimal_to_str(pct_val) if pct_val is not None else None,
            "turnover_cny": None,
            "volume_shares": None,
            "pe_ttm": decimal_to_str(pe) if pe is not None else None,
            "pb": decimal_to_str(pb) if pb is not None else None,
            "ohlc_status": "missing_ohlc",
            "valuation_status": "obtained",
            "is_valid_for_coverage": False,
            "missing_reason_code": None,
        }
    return [mapped[k] for k in sorted(mapped)]


_MARGIN_DATE_KEYS = ("信用交易日期", "交易日期", "日期", "trade_date", "date")
_MARGIN_DATE_KEYS_LOWER = frozenset(k.lower() for k in _MARGIN_DATE_KEYS)


def _extract_row_compact_dates(row: Mapping[str, Any]) -> set[str]:
    found: set[str] = set()
    for raw_k, val in row.items():
        if str(raw_k).strip().lower() not in _MARGIN_DATE_KEYS_LOWER:
            continue
        if val is not None and str(val).strip():
            digits = re.sub(r"\D", "", str(val).strip())
            found.add(digits[:8] if len(digits) >= 8 else str(val).strip())
    if len(found) > 1:
        raise Invalid(f"margin_row_conflicting_trade_dates:{sorted(found)}")
    return found


def parse_akshare_margin_flow_payload(
    payload: Mapping[str, Any],
    *,
    trade_date: str,
) -> list[dict[str, Any]]:
    """Normalize AkShare `stock_margin_sse` (CNY) + `stock_margin_szse` (亿元 -> CNY) rows strictly matching trade_date."""
    td = _parse_iso_date(trade_date)
    compact_td = td.replace("-", "")
    if payload.get("status") != "ok" or not isinstance(payload.get("rows"), list):
        return []

    sse_row: Mapping[str, Any] | None = None
    szse_row: Mapping[str, Any] | None = None
    for entry in payload["rows"]:
        if not isinstance(entry, Mapping):
            continue
        exch = str(entry.get("exchange", "")).strip().upper()
        recs = entry.get("rows")
        if not isinstance(recs, list) or not recs:
            continue
        if exch == "SSE":
            if entry.get("trade_date") is not None and str(entry.get("trade_date")).strip()[:10] != td:
                continue
            matched_sse: list[Mapping[str, Any]] = []
            for r in recs:
                if not isinstance(r, Mapping):
                    continue
                row_ex = r.get("交易所") or r.get("exchange")
                if row_ex is not None and str(row_ex).strip().upper() not in ("", "SSE", "SH", "上交所", "上海证券交易所"):
                    raise Invalid("margin_flow_exchange_mismatch")
                rds = _extract_row_compact_dates(r)
                if compact_td in rds:
                    matched_sse.append(r)
            if len(matched_sse) > 1:
                raise Invalid("ambiguous_sse_margin_rows")
            if len(matched_sse) == 1:
                sse_row = matched_sse[0]
        elif exch == "SZSE":
            raw_entry_td = entry.get("trade_date")
            if raw_entry_td is None:
                raise Invalid("szse_margin_entry_trade_date_missing")
            if str(raw_entry_td).strip()[:10] != td:
                continue
            matched_szse: list[Mapping[str, Any]] = []
            for r in recs:
                if not isinstance(r, Mapping):
                    continue
                row_ex = r.get("交易所") or r.get("exchange")
                if row_ex is not None and str(row_ex).strip().upper() not in ("", "SZSE", "SZ", "深交所", "深圳证券交易所"):
                    raise Invalid("margin_flow_exchange_mismatch")
                rds = _extract_row_compact_dates(r)
                if rds:
                    rd = next(iter(rds))
                    if rd != compact_td:
                        raise Invalid(f"szse_margin_row_trade_date_mismatch:{rd}:{compact_td}")
                matched_szse.append(r)
            if len(matched_szse) > 1:
                raise Invalid("ambiguous_szse_margin_rows")
            if len(matched_szse) == 1:
                szse_row = matched_szse[0]

    flows: list[dict[str, Any]] = []
    sse_bal = _opt_dec(sse_row.get("融资余额")) if sse_row is not None else None
    sse_buy = _opt_dec(sse_row.get("融资买入额")) if sse_row is not None else None
    if sse_bal is not None:
        flows.append(
            {
                "flow_kind": "sse_margin_balance",
                "disclosure_tag": "exchange_official",
                "value_cny": decimal_to_str(sse_bal),
                "raw_unit": "CNY",
                "status": "obtained",
            }
        )
    if sse_buy is not None:
        flows.append(
            {
                "flow_kind": "sse_margin_buy",
                "disclosure_tag": "exchange_official",
                "value_cny": decimal_to_str(sse_buy),
                "raw_unit": "CNY",
                "status": "obtained",
            }
        )

    sz_bal_yi = _opt_dec(szse_row.get("融资余额")) if szse_row is not None else None
    sz_buy_yi = _opt_dec(szse_row.get("融资买入额")) if szse_row is not None else None
    sz_bal = sz_bal_yi * _HUNDRED_MILLION if sz_bal_yi is not None else None
    sz_buy = sz_buy_yi * _HUNDRED_MILLION if sz_buy_yi is not None else None
    if sz_bal is not None:
        flows.append(
            {
                "flow_kind": "szse_margin_balance",
                "disclosure_tag": "exchange_official",
                "value_cny": decimal_to_str(sz_bal),
                "raw_unit": "亿元",
                "status": "obtained",
            }
        )
    if sz_buy is not None:
        flows.append(
            {
                "flow_kind": "szse_margin_buy",
                "disclosure_tag": "exchange_official",
                "value_cny": decimal_to_str(sz_buy),
                "raw_unit": "亿元",
                "status": "obtained",
            }
        )

    if sse_bal is not None and sz_bal is not None:
        flows.append(
            {
                "flow_kind": "market_margin_balance",
                "disclosure_tag": "exchange_official",
                "value_cny": decimal_to_str(sse_bal + sz_bal),
                "raw_unit": "CNY",
                "status": "obtained",
            }
        )
    if sse_buy is not None and sz_buy is not None:
        flows.append(
            {
                "flow_kind": "market_margin_buy",
                "disclosure_tag": "exchange_official",
                "value_cny": decimal_to_str(sse_buy + sz_buy),
                "raw_unit": "CNY",
                "status": "obtained",
            }
        )
    return flows


def parse_akshare_macro_payload(
    payload: Mapping[str, Any],
    *,
    trade_date: str,
) -> list[dict[str, Any]]:
    """Normalize AkShare LPR and SHIBOR macro rows with conservative release cutoffs (obs_date <= trade_date)."""
    td = _parse_iso_date(trade_date)
    if payload.get("status") != "ok" or not isinstance(payload.get("rows"), list):
        return []
    out: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for block in payload["rows"]:
        if not isinstance(block, Mapping):
            continue
        series = str(block.get("series", "")).strip()
        recs = block.get("rows")
        if not isinstance(recs, list):
            continue
        for r in recs:
            if not isinstance(r, Mapping):
                continue
            d_raw = str(r.get("日期", "")).strip()[:10]
            try:
                obs_date = _parse_iso_date(d_raw, "macro_obs_date")
            except Invalid:
                continue
            if obs_date > td:
                continue
            rel_at = f"{obs_date}T03:30:00Z"  # 11:30+08:00 official CN announcement window
            if series == "cn_lpr":
                pairs = (("CN_LPR_1Y", r.get("1年期LPR")), ("CN_LPR_5Y", r.get("5年期以上LPR")))
            elif series == "cn_shibor":
                pairs = (
                    ("CN_SHIBOR_ON", r.get("O/N-定价")),
                    ("CN_SHIBOR_1W", r.get("1W-定价")),
                    ("CN_SHIBOR_3M", r.get("3M-定价")),
                )
            else:
                pairs = ()
            for sid, raw_val in pairs:
                dec = _opt_dec(raw_val)
                if dec is None or (sid, obs_date) in seen:
                    continue
                seen.add((sid, obs_date))
                out.append(
                    {
                        "series_id": sid,
                        "region": "CN",
                        "period_key": obs_date,
                        "observation_date": obs_date,
                        "value": decimal_to_str(dec),
                        "unit": "pct",
                        "released_at": rel_at,
                        "source_id": f"akshare_{series}",
                        "source_license": "akshare_public_adapter",
                    }
                )
    return out


def parse_akshare_benchmark_ohlc_payload(
    payload: Mapping[str, Any],
    *,
    trade_date: str,
) -> list[dict[str, Any]]:
    """Normalize AkShare benchmark OHLC payload for the requested trade_date."""
    td = _parse_iso_date(trade_date)
    if payload.get("status") != "ok" or not isinstance(payload.get("rows"), list):
        return []
    out: dict[str, dict[str, Any]] = {}
    for row in payload["rows"]:
        if not isinstance(row, Mapping):
            continue
        sym = str(row.get("symbol", "")).strip()
        r_date = _extract_single_row_iso_date(
            row,
            ("日期", "交易日期", "trade_date", "date"),
            "akshare_benchmark_ohlc_conflicting_dates",
        )
        if sym not in _ALL_BENCHMARKS or r_date != td:
            continue
        close = _opt_dec(row.get("close"))
        o = _opt_dec(row.get("open"))
        h = _opt_dec(row.get("high"))
        l = _opt_dec(row.get("low"))
        if close is None or close <= _ZERO or o is None or h is None or l is None:
            continue
        amt = _opt_dec(row.get("amount"))
        vol = _opt_dec(row.get("volume"))
        out[sym] = {
            "symbol": sym,
            "open": decimal_to_str(o),
            "high": decimal_to_str(h),
            "low": decimal_to_str(l),
            "close": decimal_to_str(close),
            "prev_close": None,
            "pct_change": None,
            "turnover_cny": decimal_to_str(amt) if amt is not None and amt >= _ZERO else None,
            "volume_shares": decimal_to_str(vol) if vol is not None and vol >= _ZERO else None,
            "ohlc_status": "obtained",
        }
    return [out[k] for k in sorted(out)]


def _extract_optional_sws_extras(raw_body: bytes, *, is_history: bool, taxonomy: V2Taxonomy) -> dict[str, dict[str, Any]]:
    """Best-effort extract optional OHLC/PE/PB fields from SWS JSON without failing when omitted."""
    extras: dict[str, dict[str, Any]] = {}
    try:
        payload = parse_json_bytes_strict(raw_body, parse_decimal=True)
        rows = payload["data"]["results"]
    except Exception:
        return extras
    if not isinstance(rows, list):
        return extras
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        raw_name = str(row.get("swindexname", "")).strip()
        sc = resolve_sector_code(raw_name, taxonomy)
        if sc is None:
            continue
        if is_history:
            o = _opt_dec(row.get("openindex"))
            h = _opt_dec(row.get("maxindex"))
            l = _opt_dec(row.get("minindex"))
        else:
            o = _opt_dec(row.get("l1") or row.get("openindex"))
            h = _opt_dec(row.get("l6") or row.get("maxindex"))
            l = _opt_dec(row.get("l7") or row.get("minindex"))
        pe = _opt_dec(row.get("pe"))
        pb = _opt_dec(row.get("pb"))
        extras[sc] = {
            "open": decimal_to_str(o) if o and o > _ZERO else None,
            "high": decimal_to_str(h) if h and h > _ZERO else None,
            "low": decimal_to_str(l) if l and l > _ZERO else None,
            "pe_ttm": decimal_to_str(pe) if pe is not None and pe > _ZERO else None,
            "pb": decimal_to_str(pb) if pb is not None and pb > _ZERO else None,
        }
    return extras


def collect_v2_public_core_bundle(
    *,
    trade_date: str,
    prev_date: str,
    as_of_utc: str,
    api_key_369: str,
    secret_values: Sequence[str] = (),
    allow_network: bool = False,
    transport: Callable[[dict[str, Any]], tuple[int, dict[str, str], bytes]] | None = None,
    taxonomy: V2Taxonomy | None = None,
    contract: V2Contract | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
    sws_post_close_retries: int = 2,
    sws_retry_delay_seconds: float = 2.0,
) -> dict[str, Any]:
    """Fetch 369 benchmarks + SSE/SZSE turnover + SWS L1 sectors with SZSE backoff and SWS 14:57 retry."""
    if type(allow_network) is not bool:
        raise Invalid("allow_network_must_be_bool")
    td = _parse_iso_date(trade_date)
    prev_td = _parse_iso_date(prev_date, "prev_trade_date")
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    con = contract if contract is not None else load_v2_contract()
    all_secrets = tuple(dict.fromkeys(s for s in (api_key_369, *secret_values) if type(s) is str and s))
    diagnostics: dict[str, Any] = {"retries": {}}

    # 1. Benchmarks from api.369.top
    bodies_369: dict[str, bytes] = {}
    for sym in _ALL_BENCHMARKS:
        req = build_369_request(sym, (prev_td, td), as_of_utc, api_key_369)
        body, attempts = fetch_with_retry(
            req,
            allow_network=allow_network,
            transport=transport,
            secret_values=all_secrets,
            authorized_auth_secret=api_key_369,
            max_attempts=3,
            sleep_fn=sleep_fn,
        )
        bodies_369[sym] = body
        diagnostics["retries"][f"369_{sym}"] = attempts
    benches = parse_369_benchmarks(bodies_369, sessions=(prev_td, td), as_of_utc=as_of_utc)
    v3_benches = [
        {
            "symbol": b["symbol"],
            "open": None,
            "high": None,
            "low": None,
            "close": b["close"],
            "prev_close": b["prev_close"],
            "pct_change": b["pct_change"],
            "turnover_cny": b["turnover"],
            "volume_shares": b["volume"],
            "ohlc_status": "missing_ohlc",
        }
        for b in benches
    ]

    # 2. SSE + SZSE full market turnover (with SZSE exponential backoff retry!)
    sse_body, sse_att = fetch_with_retry(
        build_sse_turnover_request(td),
        allow_network=allow_network,
        transport=transport,
        secret_values=all_secrets,
        max_attempts=3,
        sleep_fn=sleep_fn,
    )
    diagnostics["retries"]["sse_overview"] = sse_att
    sse_cny = parse_sse_a_share_turnover(sse_body, trade_date=td)

    szse_body, szse_att = fetch_with_retry(
        build_szse_turnover_request(td),
        allow_network=allow_network,
        transport=transport,
        secret_values=all_secrets,
        max_attempts=3,
        base_delay_seconds=0.5,
        sleep_fn=sleep_fn,
    )
    diagnostics["retries"]["szse_overview"] = szse_att
    szse_cny = parse_szse_a_share_turnover(szse_body, trade_date=td)
    market_turnover_cny = sse_cny + szse_cny

    # 3. SWS 31 L1 sectors (history first -> delayed sw_index post-close verify + current fallback)
    sws_hist_body, sws_hist_att = fetch_with_retry(
        build_sws_history_request(td),
        allow_network=allow_network,
        transport=transport,
        secret_values=all_secrets,
        max_attempts=3,
        sleep_fn=sleep_fn,
    )
    diagnostics["retries"]["sws_history"] = sws_hist_att
    sectors_raw = parse_sws_history_l1(sws_hist_body, trade_date=td, taxonomy=tax, contract=con)
    sws_raw_body = sws_hist_body
    sws_mode = "history"
    if sectors_raw is None:
        sws_mode = "current"
        verified = False
        last_err: Invalid | None = None
        attempts_used = 0
        for idx in range(max(1, int(sws_post_close_retries))):
            attempts_used = idx + 1
            idx_body, _ = fetch_with_retry(
                build_sws_sw_index_request(),
                allow_network=allow_network,
                transport=transport,
                secret_values=all_secrets,
                max_attempts=2,
                sleep_fn=sleep_fn,
            )
            try:
                meta = verify_sws_current_post_close(idx_body, trade_date=td)
                diagnostics["sws_sw_index_meta"] = meta
                verified = True
                break
            except Invalid as exc:
                last_err = exc
                if idx + 1 < int(sws_post_close_retries) and sws_retry_delay_seconds > 0:
                    sleep_fn(sws_retry_delay_seconds)
        diagnostics["retries"]["sws_post_close_verify"] = attempts_used
        if not verified:
            raise last_err if last_err is not None else Invalid("sws_not_available_or_not_post_close")
        cur_body, cur_att = fetch_with_retry(
            build_sws_current_request(),
            allow_network=allow_network,
            transport=transport,
            secret_values=all_secrets,
            max_attempts=2,
            sleep_fn=sleep_fn,
        )
        diagnostics["retries"]["sws_current"] = cur_att
        sectors_raw = parse_sws_current_l1(cur_body, trade_date=td, taxonomy=tax, contract=con)
        sws_raw_body = cur_body

    # Cross-table turnover sanity guard
    sw_sum_cny = Decimal("0")
    normalized_sectors: list[dict[str, Any]] = []
    extras_by_sc = _extract_optional_sws_extras(sws_raw_body, is_history=(sws_mode == "history"), taxonomy=tax)

    for item in sectors_raw:
        unit = str(item.get("turnover_unit", "CNY"))
        _, factor = AMOUNT_UNIT_FACTORS[unit]
        t_cny = Decimal(str(item["turnover"])) * factor
        sw_sum_cny += t_cny

        v_shares = None
        if item.get("volume") is not None and item.get("volume_unit") in VOLUME_UNIT_FACTORS:
            _, v_fac = VOLUME_UNIT_FACTORS[str(item["volume_unit"])]
            v_shares = Decimal(str(item["volume"])) * v_fac

        sc = item["sector"]
        ex = extras_by_sc.get(sc, {})
        has_ohlc = bool(ex.get("open") and ex.get("high") and ex.get("low") and item.get("close"))
        has_val = ex.get("pe_ttm") is not None or ex.get("pb") is not None
        normalized_sectors.append(
            {
                "sector_code": sc,
                "open": ex.get("open"),
                "high": ex.get("high"),
                "low": ex.get("low"),
                "close": item["close"],
                "prev_close": None,
                "pct_change": item["pct_change"],
                "turnover_cny": decimal_to_str(t_cny),
                "volume_shares": decimal_to_str(v_shares) if v_shares is not None else None,
                "pe_ttm": ex.get("pe_ttm"),
                "pb": ex.get("pb"),
                "ohlc_status": "obtained" if has_ohlc else "missing_ohlc",
                "valuation_status": "obtained" if has_val else "insufficient_valuation_history",
                "is_valid_for_coverage": True,
                "missing_reason_code": None,
            }
        )

    ratio = sw_sum_cny / market_turnover_cny
    if not (_MIN_CROSS_RATIO <= ratio <= _MAX_CROSS_RATIO):
        raise Invalid(f"cross_table_turnover_ratio_out_of_bounds:{ratio.quantize(Decimal('0.0001'))}")

    diagnostics["sws_mode"] = sws_mode
    diagnostics["cross_table_turnover_ratio"] = str(ratio.quantize(Decimal("0.0001")))
    return {
        "provider_id": "v2_public_sws_sse_szse_369",
        "source_id": "v3_public_market_bundle",
        "source_license": "v2_public_market_bundle",
        "market_summary": {
            "market_scope": "SSE_SZSE",
            "total_turnover_cny": decimal_to_str(market_turnover_cny),
            "raw_turnover_unit": "CNY",
            "total_volume_shares": None,
            "raw_volume_unit": None,
            "turnover_status": "obtained",
            "volume_status": "missing",
        },
        "benchmarks": v3_benches,
        "sectors": normalized_sectors,
        "diagnostics": diagnostics,
    }


def load_local_market_table(
    path: str | Path,
    *,
    expected_trade_date: str | None = None,
    expected_origin_kind: str | None = None,
    expected_record_kind: str | None = None,
    taxonomy: V2Taxonomy | None = None,
) -> dict[str, Any]:
    """Load and validate a local V3 JSON daily table fallback payload with complete schema pre-checks."""
    p = Path(path)
    if not p.is_file():
        raise Invalid(f"local_daily_table_not_found:{p}")
    raw = p.read_bytes()
    data = parse_json_bytes_strict(raw, parse_decimal=False)
    if not isinstance(data, dict):
        raise Invalid("local_daily_table_must_be_object")
    if data.get("backfill_with_current_constituents", False) is not False:
        raise Invalid("forbid_current_constituent_backfill")
    if data.get("record_kind") is not None:
        raw_root_rk = data["record_kind"]
        if type(raw_root_rk) is not str or raw_root_rk != raw_root_rk.strip() or raw_root_rk not in ALLOWED_RECORD_KINDS:
            raise Invalid(f"local_daily_table_record_kind_mismatch:{raw_root_rk}:{expected_record_kind}")
        if expected_record_kind is not None and raw_root_rk != expected_record_kind:
            raise Invalid(f"local_daily_table_record_kind_mismatch:{raw_root_rk}:{expected_record_kind}")
    if data.get("origin_kind") is not None:
        raw_root_ok = data["origin_kind"]
        if type(raw_root_ok) is not str or raw_root_ok != raw_root_ok.strip() or raw_root_ok not in ALLOWED_ORIGIN_KINDS:
            raise Invalid(f"local_daily_table_origin_kind_mismatch:{raw_root_ok}:{expected_origin_kind}")
        if expected_origin_kind is not None and raw_root_ok != expected_origin_kind:
            raise Invalid(f"local_daily_table_origin_kind_mismatch:{raw_root_ok}:{expected_origin_kind}")
    doc_rk = data.get("record_kind") if data.get("record_kind") is not None else expected_record_kind
    doc_ok = data.get("origin_kind") if data.get("origin_kind") is not None else expected_origin_kind
    doc_rec_utc: str | None = None
    if data.get("received_at") is not None:
        doc_rec_utc = normalize_utc_key(text(data["received_at"], "received_at", 64).strip())

    def _validate_local_row_meta(sec_name: str, row_obj: Mapping[str, Any]) -> None:
        if row_obj.get("record_kind") is not None:
            r_rk = row_obj["record_kind"]
            if type(r_rk) is not str or r_rk != r_rk.strip() or (doc_rk is not None and r_rk != doc_rk):
                raise Invalid(f"local_daily_table_row_record_kind_mismatch:{sec_name}")
        if row_obj.get("origin_kind") is not None:
            r_ok = row_obj["origin_kind"]
            if type(r_ok) is not str or r_ok != r_ok.strip() or (doc_ok is not None and r_ok != doc_ok):
                raise Invalid(f"local_daily_table_row_origin_kind_mismatch:{sec_name}")
        if row_obj.get("received_at") is not None:
            row_rec = normalize_utc_key(text(row_obj["received_at"], f"{sec_name}_received_at", 64).strip())
            if doc_rec_utc is not None and row_rec > doc_rec_utc:
                raise Invalid(f"local_daily_table_row_received_at_after_batch:{sec_name}")

    exp_td = _parse_iso_date(expected_trade_date) if expected_trade_date is not None else None
    if exp_td is not None:
        root_td = data.get("trade_date")
        if root_td is None or _parse_iso_date(root_td, "local_table_trade_date") != exp_td:
            raise Invalid(f"local_daily_table_trade_date_mismatch:{root_td}:{exp_td}")
    summary = data.get("market_summary")
    if summary is not None and not isinstance(summary, Mapping):
        raise Invalid("invalid_local_market_summary")
    if isinstance(summary, Mapping):
        _validate_local_row_meta("market_summary", summary)
        if exp_td is not None and summary.get("trade_date") is not None:
            if _parse_iso_date(summary.get("trade_date"), "market_summary_trade_date") != exp_td:
                raise Invalid("local_daily_table_row_trade_date_mismatch")
        _ = text(summary.get("market_scope", "SSE_SZSE"), "market_scope", 32)
        _ = _opt_decimal_str(summary.get("total_turnover_cny"), "total_turnover_cny")
        if summary.get("raw_turnover_unit") is not None and type(summary.get("raw_turnover_unit")) is not str:
            raise Invalid("invalid_raw_turnover_unit_must_be_str")
        _ = _opt_decimal_str(summary.get("total_volume_shares"), "total_volume_shares")
        if summary.get("raw_volume_unit") is not None and type(summary.get("raw_volume_unit")) is not str:
            raise Invalid("invalid_raw_volume_unit_must_be_str")
    for section in ("benchmarks", "sectors", "constituents", "flows", "macro_observations"):
        rows = data.get(section)
        if rows is not None:
            if not isinstance(rows, list):
                raise Invalid(f"local_daily_table_{section}_must_be_list")
            for row in rows:
                if not isinstance(row, Mapping):
                    raise Invalid(f"invalid_local_{section}_row")
                _validate_local_row_meta(section, row)
                if section != "macro_observations" and exp_td is not None and row.get("trade_date") is not None:
                    if _parse_iso_date(row.get("trade_date"), f"{section}_trade_date") != exp_td:
                        raise Invalid("local_daily_table_row_trade_date_mismatch")

    # Pre-validate optional sections upfront so ANY error fails BEFORE persisting core_daily.
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    valid_sectors = {s.sector_code for s in tax.sectors}
    ext = load_v3_extension_contract()
    history_floor = str(ext.data_sources["taxonomy_history_effective_from"])
    if "sectors" in data and data["sectors"] is not None:
        for s_row in data["sectors"]:
            if s_row.get("is_valid_for_coverage") is not None and type(s_row.get("is_valid_for_coverage")) is not bool:
                raise Invalid("invalid_is_valid_for_coverage_must_be_bool")
            if s_row.get("missing_reason_code") is not None and type(s_row.get("missing_reason_code")) is not str:
                raise Invalid("invalid_sector_missing_reason_code_must_be_str")
    if "constituents" in data and data["constituents"] is not None:
        if not isinstance(data["constituents"], list):
            raise Invalid("local_daily_table_constituents_must_be_list")
        seen_const: set[tuple[str, str]] = set()
        for c_row in data["constituents"]:
            if not isinstance(c_row, Mapping):
                raise Invalid("invalid_local_constituent_row")
            sc = text(c_row.get("sector_code"), "sector_code", 64).strip()
            if sc not in valid_sectors:
                raise Invalid(f"unknown_constituent_sector:{sc}")
            ts_code = text(c_row.get("ts_code"), "ts_code", 24).strip()
            if not ts_code:
                raise Invalid("missing_constituent_ts_code")
            if (sc, ts_code) in seen_const:
                raise Invalid(f"duplicate_constituent_key:{sc}:{ts_code}")
            seen_const.add((sc, ts_code))
            eff_from_raw = c_row.get("effective_from")
            if type(eff_from_raw) is not str or len(eff_from_raw) != 10:
                raise Invalid("invalid_effective_from")
            eff_from_dt = date.fromisoformat(eff_from_raw)
            if eff_from_dt.isoformat() != eff_from_raw or eff_from_raw < history_floor:
                raise Invalid(f"constituent_before_taxonomy_history_floor:{eff_from_raw}")
            if c_row.get("effective_to") is not None:
                eff_to_raw = c_row["effective_to"]
                if type(eff_to_raw) is not str or len(eff_to_raw) != 10:
                    raise Invalid("invalid_effective_to")
                eff_to_dt = date.fromisoformat(eff_to_raw)
                if eff_to_dt.isoformat() != eff_to_raw or eff_to_raw < eff_from_raw:
                    raise Invalid("constituent_effective_to_before_from")
            _ = text(c_row.get("stock_name", ts_code), "stock_name", 64).strip()
            _ = _opt_decimal_str(c_row.get("close"), "stock_close")
            _ = _opt_decimal_str(c_row.get("prev_close"), "stock_prev_close")
            _ = _opt_decimal_str(c_row.get("pct_change"), "stock_pct_change")
            _ = _opt_decimal_str(c_row.get("turnover_cny"), "stock_turnover_cny")
            _ = _opt_decimal_str(c_row.get("float_mv_cny"), "stock_float_mv_cny")
            if c_row.get("is_st") is not None and type(c_row.get("is_st")) is not bool:
                raise Invalid("invalid_constituent_is_st")
            if c_row.get("is_suspended") is not None and type(c_row.get("is_suspended")) is not bool:
                raise Invalid("invalid_constituent_is_suspended")

    if "flows" in data and data["flows"] is not None:
        if not isinstance(data["flows"], list):
            raise Invalid("local_daily_table_flows_must_be_list")
        seen_flows: set[str] = set()
        for f_row in data["flows"]:
            if not isinstance(f_row, Mapping):
                raise Invalid("invalid_local_flow_row")
            fk = text(f_row.get("flow_kind"), "flow_kind", 64).strip()
            if fk in seen_flows:
                raise Invalid(f"duplicate_flow_kind:{fk}")
            seen_flows.add(fk)
            dtag = str(f_row.get("disclosure_tag", "missing")).strip()
            if dtag not in ("exchange_official", "proxy_estimate", "missing"):
                raise Invalid(f"invalid_flow_disclosure_tag:{dtag}")
            val_str = _opt_decimal_str(f_row.get("value_cny"), "flow_value_cny")
            val_present = val_str is not None
            raw_st = f_row.get("status")
            if raw_st is not None:
                if type(raw_st) is not str:
                    raise Invalid("invalid_flow_status_must_be_str")
                st = raw_st.strip()
            else:
                st = "missing" if dtag == "missing" else ("obtained" if val_present else "missing")
            if st not in ("obtained", "missing"):
                raise Invalid(f"invalid_flow_status:{st}")
            if dtag == "missing" and (val_present or st != "missing"):
                raise Invalid("missing_flow_tag_must_not_carry_value_or_obtained_status")
            if st != "missing" and not val_present:
                raise Invalid("obtained_flow_must_carry_value")
            if st == "missing" and val_present:
                raise Invalid("missing_flow_must_not_carry_numeric_zero")
            raw_unit = f_row.get("raw_unit")
            if raw_unit is not None:
                if type(raw_unit) is not str:
                    raise Invalid("invalid_flow_raw_unit_must_be_str")
                _ = text(raw_unit, "flow_raw_unit", 32)
            mrc = f_row.get("missing_reason_code")
            if mrc is not None:
                if type(mrc) is not str:
                    raise Invalid("invalid_flow_missing_reason_code_must_be_str")
                _ = text(mrc, "flow_missing_reason_code", 64)
    if "macro_observations" in data and data["macro_observations"] is not None:
        if not isinstance(data["macro_observations"], list):
            raise Invalid("local_daily_table_macro_observations_must_be_list")
        doc_license = text(data.get("source_license") or "personal_local_table", "source_license", 120).strip()
        seen_macro_rows: dict[tuple[str, str, str, str], tuple[tuple[str, str, str, str, str], int]] = {}
        dedup_macro_rows: list[Mapping[str, Any]] = []
        for m_row in data["macro_observations"]:
            if not isinstance(m_row, Mapping):
                raise Invalid("invalid_local_macro_observation")
            _validate_local_row_meta("macro_observations", m_row)
            sid = text(m_row.get("series_id"), "series_id", 64).strip()
            pkey = text(m_row.get("period_key"), "period_key", 32).strip()
            obs_d = _parse_iso_date(m_row.get("observation_date"), "observation_date")
            rel_utc = normalize_utc_key(text(m_row.get("released_at"), "released_at", 64).strip())
            val_s = _opt_decimal_str(m_row.get("value"), "macro_value")
            if val_s is None:
                raise Invalid("missing_local_macro_value")
            raw_reg = m_row.get("region", "CN")
            if type(raw_reg) is not str:
                raise Invalid("invalid_local_macro_region_must_be_str")
            reg_s = text(raw_reg, "region", 16).strip()
            raw_unit = m_row.get("unit", "pct")
            if type(raw_unit) is not str:
                raise Invalid("invalid_local_macro_unit_must_be_str")
            unit_s = text(raw_unit, "unit", 32).strip()
            raw_msrc = m_row.get("source_id", "local_macro_table")
            if type(raw_msrc) is not str:
                raise Invalid("invalid_local_macro_source_id_must_be_str")
            m_src = text(raw_msrc, "source_id", 80).strip()
            raw_mlic = m_row.get("source_license", doc_license)
            if type(raw_mlic) is not str:
                raise Invalid("invalid_local_macro_source_license_must_be_str")
            m_lic = text(raw_mlic, "source_license", 120).strip()
            mk = (sid, pkey, rel_utc, m_src)
            sig = (val_s, reg_s, unit_s, obs_d, m_lic)
            if mk in seen_macro_rows:
                seen_sig, keep_idx = seen_macro_rows[mk]
                if seen_sig != sig:
                    raise Invalid(f"conflicting_macro_observation:{sid}:{pkey}")
                inc_rec_raw = m_row.get("received_at")
                if inc_rec_raw is not None:
                    kept_row = dedup_macro_rows[keep_idx]
                    kept_rec_raw = kept_row.get("received_at")
                    if kept_rec_raw is None or normalize_utc_key(str(inc_rec_raw)) > normalize_utc_key(str(kept_rec_raw)):
                        kept_copy = dict(kept_row)
                        kept_copy["received_at"] = inc_rec_raw
                        dedup_macro_rows[keep_idx] = kept_copy
                continue
            seen_macro_rows[mk] = (sig, len(dedup_macro_rows))
            dedup_macro_rows.append(m_row)
        data["macro_observations"] = dedup_macro_rows
    return data


def collect_market_day(
    *,
    trade_date: str,
    store: V3MarketStore,
    as_of_utc: str | None = None,
    run_id: str | None = None,
    record_kind: str = "formal",
    origin_kind: str = "live_capture",
    allow_network: bool = False,
    transport: Callable[[dict[str, Any]], tuple[int, dict[str, str], bytes]] | None = None,
    tushare_token: str | None = None,
    api_key_369: str | None = None,
    akshare_python: str | Path | None = None,
    akshare_runner: Callable[[str, str], dict[str, Any]] | None = None,
    local_table_path: str | Path | None = None,
    calendar_path: str | Path | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
    clock: Callable[[], datetime] | None = None,
) -> dict[str, Any]:
    """Execute Strategy 1 dual-source collection with ordered fallback and domain persistence."""
    if type(allow_network) is not bool:
        raise Invalid("allow_network_must_be_bool")
    td = _parse_iso_date(trade_date)
    if type(record_kind) is not str or record_kind != record_kind.strip() or record_kind not in ALLOWED_RECORD_KINDS:
        raise Invalid(f"invalid_record_kind:{record_kind}")
    if type(origin_kind) is not str or origin_kind != origin_kind.strip() or origin_kind not in ALLOWED_ORIGIN_KINDS:
        raise Invalid(f"invalid_origin_kind:{origin_kind}")
    cal = load_v3_calendar(calendar_path)
    if not cal.is_trading_day(td):
        raise Invalid(f"non_trading_day:{td}")
    active_clock = clock or store.clock
    cutoff_utc = normalize_utc_key(as_of_utc) if as_of_utc else None
    pre_clock_now: datetime | None = None
    if origin_kind == "live_capture" and record_kind == "formal":
        pre_clock_now = active_clock()
        pre_sh = pre_clock_now.astimezone(SHANGHAI_TZ)
        pre_day = pre_sh.date().isoformat()
        if td > pre_day:
            raise Invalid(f"live_capture_future_trade_date_forbidden:{td}:{pre_day}")
        if td < pre_day:
            raise Invalid(f"live_capture_past_trade_date_must_use_backfill:{td}:{pre_day}")
        if pre_sh.time() < dt_time(15, 0, 0):
            raise Invalid(f"live_capture_before_market_close_forbidden:{pre_sh.time().isoformat()}")
    req_as_of_iso = cutoff_utc or stamp(pre_clock_now if pre_clock_now is not None else active_clock())
    base_run_id = text(run_id or f"v3-mkt-{td}-{record_kind}", "run_id", 100).strip()

    ext = load_v3_extension_contract()
    if transport is None and allow_network is not True and local_table_path is None:
        raise Invalid("network_opt_in_required")

    if transport is None and allow_network is True:
        assert_non_ci_network_allowed()
        secrets = resolve_v3_env_secrets(require_369=False, require_tushare=False, require_deepseek=False)
        ts_token = (tushare_token if tushare_token is not None else secrets.get("TUSHARE_TOKEN", "")).strip()
        k369 = (api_key_369 if api_key_369 is not None else secrets.get("DATA369_API_KEY", "")).strip()
        guard_secrets = [*secrets.values(), ts_token, k369]
    elif transport is not None:
        # Offline injected transport must NEVER read environment tokens as outbound auth credentials.
        ts_token = (tushare_token or "").strip()
        k369 = (api_key_369 or "").strip()
        guard_secrets = [
            ts_token,
            k369,
            *(
                os.environ.get(k, "").strip()
                for k in ("TUSHARE_TOKEN", "DATA369_API_KEY", "DEEPSEEK_API_KEY", "deepseek api key", "GEMINI_API_KEY")
            ),
        ]
    else:
        ts_token = ""
        k369 = ""
        guard_secrets = []
    secret_values = tuple(dict.fromkeys(s for s in guard_secrets if s))

    domain_outcomes: dict[str, Any] = {}
    written_batches: list[dict[str, Any]] = []

    # 1. Core market + benchmarks + 31 sectors (Tushare Pro -> V2 public -> local table)
    core_payload: dict[str, Any] | None = None
    tushare_core_status = "skipped_no_token"
    if ts_token:
        try:
            compact_td = td.replace("-", "")
            idx_rows_raw: list[dict[str, Any]] = []
            for sym in _ALL_BENCHMARKS:
                req = build_tushare_request(
                    "index_daily",
                    token=ts_token,
                    params={"ts_code": sym, "start_date": compact_td, "end_date": compact_td},
                )
                body = dispatch_v3_request(
                    req,
                    allow_network=allow_network,
                    transport=transport,
                    secret_values=secret_values,
                    authorized_auth_secret=ts_token,
                )
                idx_rows_raw.extend(parse_tushare_benchmarks(body, trade_date=td, expected_symbols=(sym,)))
            sw_req = build_tushare_request(
                "sw_daily",
                token=ts_token,
                params={"trade_date": compact_td},
            )
            sw_body = dispatch_v3_request(
                sw_req,
                allow_network=allow_network,
                transport=transport,
                secret_values=secret_values,
                authorized_auth_secret=ts_token,
            )
            sw_sectors = parse_tushare_sw_l1_sectors(sw_body, trade_date=td, taxonomy=store.taxonomy)
            valid_cnt = sum(1 for s in sw_sectors if s["is_valid_for_coverage"])
            floor = Decimal(str(load_v2_contract().formulas_meta["min_cross_section_coverage"]))
            if Decimal(valid_cnt) / Decimal(len(store.taxonomy.sectors)) >= floor:
                tushare_core_status = "obtained"
                sw_sum = sum(
                    (Decimal(s["turnover_cny"]) for s in sw_sectors if s["turnover_cny"] is not None),
                    Decimal("0"),
                )
                core_payload = {
                    "provider_id": "tushare_pro",
                    "source_id": "tushare_pro_core",
                    "source_license": "tushare_pro_personal",
                    "market_summary": {
                        "market_scope": "A_SHARE_ALL",
                        "total_turnover_cny": decimal_to_str(sw_sum),
                        "raw_turnover_unit": "CNY",
                        "total_volume_shares": None,
                        "raw_volume_unit": None,
                        "turnover_status": "proxy_from_sw_sum",
                        "volume_status": "missing",
                    },
                    "benchmarks": idx_rows_raw,
                    "sectors": sw_sectors,
                    "diagnostics": {"tushare_core_status": "obtained"},
                }
            else:
                tushare_core_status = f"low_coverage:{valid_cnt}"
        except Invalid as exc:
            err_code = exc.args[0] if exc.args else "tushare_failed"
            guard_secret_reflection(err_code, secret_values)
            if err_code == "secret_reflected":
                raise
            tushare_core_status = f"fallback:{err_code}"

    domain_outcomes["tushare_pro"] = {"status": tushare_core_status}

    if core_payload is None and k369:
        try:
            prev_td = prev_trading_day(cal, td)
            core_payload = collect_v2_public_core_bundle(
                trade_date=td,
                prev_date=prev_td,
                as_of_utc=req_as_of_iso,
                api_key_369=k369,
                secret_values=secret_values,
                allow_network=allow_network,
                transport=transport,
                taxonomy=store.taxonomy,
                sleep_fn=sleep_fn,
            )
            domain_outcomes["v2_public_core"] = {
                "status": "obtained",
                "diagnostics": core_payload["diagnostics"],
            }
        except Invalid as exc:
            err_code = exc.args[0] if exc.args else "v2_public_failed"
            guard_secret_reflection(err_code, secret_values)
            if err_code == "secret_reflected":
                raise
            domain_outcomes["v2_public_core"] = {
                "status": "failed",
                "reason": err_code,
            }
    elif core_payload is None:
        domain_outcomes["v2_public_core"] = {"status": "skipped_no_369_key"}

    local_data: dict[str, Any] | None = None
    local_license = "personal_local_table"
    local_used_for_core = False
    if local_table_path is not None:
        local_data = load_local_market_table(
            local_table_path,
            expected_trade_date=td,
            expected_origin_kind=origin_kind,
            expected_record_kind=record_kind,
            taxonomy=store.taxonomy,
        )
        local_license = text(
            local_data.get("source_license") or "personal_local_table",
            "source_license",
            120,
        ).strip()
        if core_payload is None and "sectors" in local_data and "benchmarks" in local_data:
            local_used_for_core = True
            core_payload = {
                "provider_id": "local_daily_table",
                "source_id": str(local_data.get("source_id", "local_daily_table_import")),
                "source_license": local_license,
                "market_summary": local_data.get("market_summary"),
                "benchmarks": list(local_data.get("benchmarks") or ()),
                "sectors": list(local_data.get("sectors") or ()),
                "diagnostics": {"fallback": "local_daily_table"},
            }
            domain_outcomes["local_daily_table"] = {"status": "obtained"}

    guard_secret_reflection(domain_outcomes, secret_values)
    if core_payload is None:
        raise Invalid(f"all_core_market_sources_failed:{json.dumps(domain_outcomes, ensure_ascii=False)}")

    # Defense 2 / P0-04 / P0-07: runtime clock received_at <= as_of_utc, plus post-close live check.
    def _capture_now() -> str:
        rec_ts = stamp(active_clock())
        if cutoff_utc is not None and normalize_utc_key(rec_ts) > cutoff_utc:
            raise Invalid("capture_received_after_as_of_utc")
        return rec_ts

    received_at = _capture_now()
    rec_utc_key = normalize_utc_key(received_at)
    local_received_at = received_at
    if local_data is not None:
        if local_data.get("received_at") is not None:
            local_received_at = str(local_data["received_at"])
            local_rec_utc = normalize_utc_key(local_received_at)
            if local_rec_utc > rec_utc_key:
                raise Invalid("local_daily_table_received_after_clock")
            if origin_kind == "live_capture" and record_kind == "formal":
                local_sh = instant(local_rec_utc).astimezone(SHANGHAI_TZ)
                if local_sh.date().isoformat() != td:
                    raise Invalid(f"local_daily_table_received_date_mismatch:{local_sh.date().isoformat()}:{td}")
                if local_sh.time() < dt_time(15, 0, 0):
                    raise Invalid(f"local_daily_table_before_market_close_forbidden:{local_sh.time().isoformat()}")
        eff_local_rec_utc = normalize_utc_key(local_received_at)
        ms_loc = local_data.get("market_summary")
        if isinstance(ms_loc, Mapping) and ms_loc.get("received_at") is not None:
            ms_loc_utc = normalize_utc_key(str(ms_loc["received_at"]))
            if ms_loc_utc > eff_local_rec_utc:
                raise Invalid("local_daily_table_row_received_at_after_batch:market_summary")
            if origin_kind == "live_capture" and record_kind == "formal":
                ms_loc_sh = instant(ms_loc_utc).astimezone(SHANGHAI_TZ)
                if ms_loc_sh.date().isoformat() != td or ms_loc_sh.time() < dt_time(15, 0, 0):
                    raise Invalid("local_daily_table_row_before_market_close_or_date_mismatch:market_summary")
        for sec_name in ("benchmarks", "sectors", "constituents", "flows", "macro_observations"):
            for row_obj in local_data.get(sec_name) or ():
                if isinstance(row_obj, Mapping) and row_obj.get("received_at") is not None:
                    row_loc_utc = normalize_utc_key(str(row_obj["received_at"]))
                    if row_loc_utc > eff_local_rec_utc:
                        raise Invalid(f"local_daily_table_row_received_at_after_batch:{sec_name}")
                    if sec_name != "macro_observations" and origin_kind == "live_capture" and record_kind == "formal":
                        r_loc_sh = instant(row_loc_utc).astimezone(SHANGHAI_TZ)
                        r_loc_day = r_loc_sh.date().isoformat()
                        if sec_name == "flows":
                            if r_loc_day < td or (r_loc_day == td and r_loc_sh.time() < dt_time(15, 0, 0)):
                                raise Invalid(f"local_daily_table_row_before_market_close_or_date_mismatch:{sec_name}")
                        else:
                            if r_loc_day != td or r_loc_sh.time() < dt_time(15, 0, 0):
                                raise Invalid(f"local_daily_table_row_before_market_close_or_date_mismatch:{sec_name}")

    if origin_kind == "live_capture" and record_kind == "formal":
        rec_sh = instant(received_at).astimezone(SHANGHAI_TZ)
        sh_day = rec_sh.date().isoformat()
        if td > sh_day:
            raise Invalid(f"live_capture_future_trade_date_forbidden:{td}:{sh_day}")
        if td < sh_day:
            raise Invalid(f"live_capture_past_trade_date_must_use_backfill:{td}:{sh_day}")
        if rec_sh.time() < dt_time(15, 0, 0):
            raise Invalid(f"live_capture_before_market_close_forbidden:{rec_sh.time().isoformat()}")

    pending_batches: list[dict[str, Any]] = []
    core_received_at = local_received_at if local_used_for_core else received_at
    lineage_obj = {
        "strategy": ext.data_sources["strategy"],
        "tushare_status": tushare_core_status,
        "diagnostics": core_payload.get("diagnostics", {}),
    }
    guard_secret_reflection(lineage_obj, secret_values)

    pending_batches.append(
        {
            "run_id": f"{base_run_id}:core_daily",
            "record_kind": record_kind,
            "origin_kind": origin_kind,
            "domain": "core_daily",
            "provider_id": core_payload["provider_id"],
            "source_id": core_payload["source_id"],
            "source_license": core_payload["source_license"],
            "trade_date": td,
            "requested_date": td,
            "received_at": core_received_at,
            "lineage": lineage_obj,
            "market_summary": core_payload.get("market_summary"),
            "benchmarks": core_payload.get("benchmarks", []),
            "sectors": core_payload.get("sectors", []),
        }
    )

    # 2. Supplementary OHLC / Valuation / Flow / Constituents via AkShare isolated (or local table)
    def _ak_call(dom: str) -> dict[str, Any]:
        if akshare_runner is not None:
            try:
                return akshare_runner(dom, td)
            except Invalid:
                raise
            except Exception as exc:
                return {"status": "error", "reason": f"akshare_runner_error:{type(exc).__name__}", "rows": []}
        if allow_network is True:
            return run_akshare_subprocess(domain=dom, trade_date=td, allow_network=True, akshare_python=akshare_python)
        return {"status": "skipped_offline", "rows": []}

    # Benchmark OHLC supplement when core_payload lacked OHLC
    if any(b.get("ohlc_status") != "obtained" for b in core_payload.get("benchmarks", [])):
        ak_ohlc = _ak_call("benchmark_ohlc")
        ohlc_benches = parse_akshare_benchmark_ohlc_payload(ak_ohlc, trade_date=td)
        if ohlc_benches:
            ohlc_rec = _capture_now()
            pending_batches.append(
                {
                    "run_id": f"{base_run_id}:ohlc_extended",
                    "record_kind": record_kind,
                    "origin_kind": origin_kind,
                    "domain": "ohlc_extended",
                    "provider_id": "akshare_isolated",
                    "source_id": "akshare_index_ohlc",
                    "source_license": "akshare_public_adapter",
                    "trade_date": td,
                    "requested_date": td,
                    "received_at": ohlc_rec,
                    "lineage": {"akshare_status": ak_ohlc.get("status")},
                    "benchmarks": ohlc_benches,
                }
            )
            domain_outcomes["akshare_benchmark_ohlc"] = {"status": "obtained", "count": len(ohlc_benches)}
        else:
            domain_outcomes["akshare_benchmark_ohlc"] = {
                "status": ak_ohlc.get("status", "empty"),
                "reason": ak_ohlc.get("reason") or ak_ohlc.get("error"),
            }

    # SW L1 Valuation supplement via AkShare
    if not any(s.get("valuation_status") == "obtained" for s in core_payload.get("sectors", [])):
        ak_val = _ak_call("sw_l1_daily_valuation")
        val_sectors = parse_akshare_sw_l1_sectors_wrapper(ak_val, td, store.taxonomy)
        if val_sectors:
            val_rec = _capture_now()
            pending_batches.append(
                {
                    "run_id": f"{base_run_id}:valuation",
                    "record_kind": record_kind,
                    "origin_kind": origin_kind,
                    "domain": "valuation",
                    "provider_id": "akshare_isolated",
                    "source_id": "akshare_sw_l1_valuation",
                    "source_license": "akshare_public_adapter",
                    "trade_date": td,
                    "requested_date": td,
                    "received_at": val_rec,
                    "lineage": {"akshare_status": ak_val.get("status")},
                    "sectors": val_sectors,
                }
            )
            domain_outcomes["akshare_valuation"] = {"status": "obtained", "count": len(val_sectors)}
        else:
            domain_outcomes["akshare_valuation"] = {
                "status": ak_val.get("status", "empty"),
                "reason": ak_val.get("reason") or ak_val.get("error"),
            }

    # Flow supplement via AkShare isolated margin adapters
    ak_flow = _ak_call("flow")
    flow_rows = parse_akshare_margin_flow_payload(ak_flow, trade_date=td)
    if flow_rows:
        flow_rec = _capture_now()
        pending_batches.append(
            {
                "run_id": f"{base_run_id}:flow",
                "record_kind": record_kind,
                "origin_kind": origin_kind,
                "domain": "flow",
                "provider_id": "akshare_isolated",
                "source_id": "akshare_margin_flow",
                "source_license": "akshare_public_adapter",
                "trade_date": td,
                "requested_date": td,
                "received_at": flow_rec,
                "lineage": {"akshare_status": ak_flow.get("status")},
                "flows": flow_rows,
            }
        )
        domain_outcomes["akshare_flow"] = {"status": "obtained", "count": len(flow_rows)}
    else:
        domain_outcomes["akshare_flow"] = {
            "status": ak_flow.get("status", "empty"),
            "reason": ak_flow.get("reason") or ak_flow.get("error"),
        }

    # Domestic macro (LPR/SHIBOR) supplement via AkShare isolated adapters
    ak_macro = _ak_call("macro")
    macro_rows = parse_akshare_macro_payload(ak_macro, trade_date=td)
    if macro_rows:
        macro_rec = _capture_now()
        pending_batches.append(
            {
                "run_id": f"{base_run_id}:macro",
                "record_kind": record_kind,
                "origin_kind": origin_kind,
                "domain": "macro",
                "provider_id": "akshare_isolated",
                "source_id": "akshare_cn_rates",
                "source_license": "akshare_public_adapter",
                "trade_date": td,
                "requested_date": td,
                "received_at": macro_rec,
                "lineage": {"akshare_status": ak_macro.get("status")},
                "macro_observations": macro_rows,
            }
        )
        domain_outcomes["akshare_macro"] = {"status": "obtained", "count": len(macro_rows)}
    else:
        domain_outcomes["akshare_macro"] = {
            "status": ak_macro.get("status", "empty"),
            "reason": ak_macro.get("reason") or ak_macro.get("error"),
        }

    # Optional flow / constituents / macro from local_data if supplied
    if local_data is not None:
        if local_data.get("constituents"):
            pending_batches.append(
                {
                    "run_id": f"{base_run_id}:local_constituents",
                    "record_kind": record_kind,
                    "origin_kind": origin_kind,
                    "domain": "constituents",
                    "provider_id": "local_daily_table",
                    "source_id": "local_constituents_table",
                    "source_license": local_license,
                    "trade_date": td,
                    "requested_date": td,
                    "received_at": local_received_at,
                    "backfill_with_current_constituents": False,
                    "constituents": list(local_data["constituents"]),
                }
            )
        if local_data.get("flows"):
            pending_batches.append(
                {
                    "run_id": f"{base_run_id}:local_flow",
                    "record_kind": record_kind,
                    "origin_kind": origin_kind,
                    "domain": "flow",
                    "provider_id": "local_daily_table",
                    "source_id": "local_flow_table",
                    "source_license": local_license,
                    "trade_date": td,
                    "requested_date": td,
                    "received_at": local_received_at,
                    "flows": list(local_data["flows"]),
                }
            )
        if local_data.get("macro_observations"):
            local_macro = list(local_data["macro_observations"])
            pending_batches.append(
                {
                    "run_id": f"{base_run_id}:local_macro",
                    "record_kind": record_kind,
                    "origin_kind": origin_kind,
                    "domain": "macro",
                    "provider_id": "local_daily_table",
                    "source_id": "local_macro_table",
                    "source_license": local_license,
                    "trade_date": td,
                    "requested_date": td,
                    "received_at": local_received_at,
                    "macro_observations": local_macro,
                }
            )
            domain_outcomes["local_macro"] = {"status": "obtained", "count": len(local_macro)}

    written_batches = store.ingest_domain_batches_atomic(pending_batches)

    return {
        "status": "OK",
        "trade_date": td,
        "received_at": received_at,
        "received_at_utc": normalize_utc_key(received_at),
        "record_kind": record_kind,
        "origin_kind": origin_kind,
        "domain_outcomes": domain_outcomes,
        "batches": written_batches,
        "storage": store.storage_stats(),
    }


def parse_akshare_sw_l1_sectors_wrapper(
    payload: Mapping[str, Any],
    trade_date: str,
    taxonomy: V2Taxonomy,
) -> list[dict[str, Any]]:
    return parse_akshare_sw_l1_payload(payload, trade_date=trade_date, taxonomy=taxonomy)


def _cli(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="V3 Stage 1 market daily collector")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_col = sub.add_parser("collect", help="Collect V3 post-close market snapshot")
    p_col.add_argument("--trade-date", required=True)
    p_col.add_argument("--data-dir", default=str(default_v3_data_dir()))
    p_col.add_argument("--record-kind", default="formal", choices=sorted(ALLOWED_RECORD_KINDS))
    p_col.add_argument("--as-of-utc", default=None)
    p_col.add_argument("--run-id", default=None)
    p_col.add_argument("--allow-network", action="store_true")
    p_col.add_argument("--akshare-python", default=None)
    p_col.add_argument("--local-table", default=None)
    p_col.add_argument("--calendar", default=None)

    args = parser.parse_args(argv)
    if args.cmd == "collect":
        if args.allow_network:
            assert_non_ci_network_allowed()
        root = external_v3_dir(args.data_dir)
        cal_path = Path(args.calendar) if args.calendar else (root / "calendar.json" if (root / "calendar.json").exists() else None)
        with V3MarketStore(root / "v3_market.sqlite3") as mstore:
            out = collect_market_day(
                trade_date=args.trade_date,
                store=mstore,
                as_of_utc=args.as_of_utc,
                run_id=args.run_id,
                record_kind=args.record_kind,
                allow_network=args.allow_network,
                akshare_python=args.akshare_python,
                local_table_path=args.local_table,
                calendar_path=cal_path,
            )
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return 0
    return 1


def main(argv: Sequence[str] | None = None) -> int:
    return _cli(argv)


if __name__ == "__main__":
    raise SystemExit(main())
