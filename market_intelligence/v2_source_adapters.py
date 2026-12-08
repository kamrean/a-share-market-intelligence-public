"""Fixed request strategies and offline-testable parsers for V2 Stage 1/2 candidate sources."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import html
import json
import re
from types import MappingProxyType
from typing import Any
from urllib.parse import urlsplit

from .models import UTC, Invalid, instant, stamp, text
from .v2_contracts import (
    V2Contract,
    V2Taxonomy,
    load_v2_contract,
    load_v2_taxonomy,
    resolve_sector_code,
)
from .v2_event_ingest import NormalizedEventCandidate, SHANGHAI_TZ, _build_candidate
from .v2_market_ingest import ParsedMarketBatch, _build_validated_batch, decimal_to_str

MAX_BODY_BYTES = 2_097_152
MAX_JSON_DEPTH = 48
USER_AGENT = "AShareMarketIntelligenceResearch 275369146+kamrean@users.noreply.github.com"

MARKET_CANDIDATE_SOURCES = ("swsresearch_sw_l1", "eastmoney_market_board")
NEW_NEWS_SOURCES = ("sina_7x24_finance", "eastmoney_fast_news", "wallstreetcn_lives")

ALLOWED_V2_HOSTS = frozenset({
    "www.swsresearch.com",
    "push2.eastmoney.com",
    "zhibo.sina.com.cn",
    "np-weblist.eastmoney.com",
    "api-one-wscn.awtmt.com",
})

ENDPOINT_DEFINITIONS: MappingProxyType[str, dict[str, Any]] = MappingProxyType({
    "swsresearch_sw_l1": {
        "source_id": "swsresearch_sw_l1",
        "kind": "market",
        "host": "www.swsresearch.com",
        "path": "/institute-sw/api/index_publish/current/?page=1&page_size=50&indextype=%E4%B8%80%E7%BA%A7%E8%A1%8C%E4%B8%9A",
        "referer": "https://www.swsresearch.com/institute_sw/index/swindex",
    },
    "eastmoney_benchmarks": {
        "source_id": "eastmoney_market_board",
        "kind": "market",
        "host": "push2.eastmoney.com",
        "path": "/api/qt/ulist.np/get?fltt=2&invt=2&fields=f12,f14,f2,f3,f5,f6,f18&secids=1.000001,0.399001,0.399006",
        "referer": "https://quote.eastmoney.com/center/hszs.html",
    },
    "eastmoney_boards": {
        "source_id": "eastmoney_market_board",
        "kind": "market",
        "host": "push2.eastmoney.com",
        "path": "/api/qt/clist/get?pn=1&pz=100&po=1&np=1&fltt=2&invt=2&fid=f3&fs=m:90+t:2&fields=f12,f14,f2,f3,f5,f6",
        "referer": "https://quote.eastmoney.com/center/boardlist.html",
    },
    "sina_7x24_finance": {
        "source_id": "sina_7x24_finance",
        "kind": "news",
        "host": "zhibo.sina.com.cn",
        "path": "/api/zhibo/feed?page=1&page_size=20&zhibo_id=152&tag_id=0&dire=f&dpc=1",
        "referer": "https://finance.sina.com.cn/7x24/",
    },
    "eastmoney_fast_news": {
        "source_id": "eastmoney_fast_news",
        "kind": "news",
        "host": "np-weblist.eastmoney.com",
        "path": "/comm/web/getFastNewsList?client=web&biz=web_724&fastColumn=102&sortEnd=&pageSize=20&req_trace=v2probe",
        "referer": "https://kuaixun.eastmoney.com/",
    },
    "wallstreetcn_lives": {
        "source_id": "wallstreetcn_lives",
        "kind": "news",
        "host": "api-one-wscn.awtmt.com",
        "path": "/apiv1/content/lives?channel=a-stock-channel&client=pc&limit=20&first_page=true&accept=live",
        "referer": "https://wallstreetcn.com/live/a-stock",
    },
})

_SWS_UNIT_FACTORS: MappingProxyType[str, tuple[str, Decimal]] = MappingProxyType({
    "CNY": ("CNY", Decimal("1")),
    "元": ("CNY", Decimal("1")),
    "CNY_10K": ("CNY_10K", Decimal("10000")),
    "万元": ("CNY_10K", Decimal("10000")),
    "CNY_1M": ("CNY_1M", Decimal("1000000")),
    "百万元": ("CNY_1M", Decimal("1000000")),
    "CNY_100M": ("CNY_100M", Decimal("100000000")),
    "亿元": ("CNY_100M", Decimal("100000000")),
})

_SCRIPT_STYLE_RE = re.compile(r"(?is)<(script|style)\b[^>]*>.*?</\1>")
_HTML_TAG_RE = re.compile(r"(?s)<[^>]+>")
_EM_BENCHMARK_MAP = {
    "000001": "000001.SH",
    "399001": "399001.SZ",
    "399006": "399006.SZ",
}


@dataclass(frozen=True)
class MarketSourceParseResult:
    """Normalized structural inspection result for one candidate market adapter."""

    source_id: str
    status: str
    qualified_for_v2: bool
    trade_date: str | None
    has_benchmark_closes: bool
    benchmark_count: int
    has_full_market_turnover: bool
    total_raw_sectors: int
    mapped_unique_sw_sectors: int
    unmapped_sectors_count: int
    duplicate_sw_collisions: int
    has_sector_turnover: bool
    has_explicit_unit: bool
    failure_code: str | None
    batch: ParsedMarketBatch | None = None


@dataclass(frozen=True)
class NewsSourceParseResult:
    """Normalized parsing summary for one Chinese high-timeliness news adapter."""

    source_id: str
    status: str
    raw_item_count: int
    accepted_count: int
    rejected_count: int
    timing_precision_counts: MappingProxyType[str, int]
    failure_code: str | None
    candidates: tuple[NormalizedEventCandidate, ...] = ()


def build_endpoint_request(endpoint_id: str, attempt_num: int = 1) -> dict[str, Any]:
    """Build a bounded GET request specification for an allowed V2 endpoint."""
    if endpoint_id not in ENDPOINT_DEFINITIONS:
        raise Invalid(f"unknown_v2_endpoint:{endpoint_id}")
    if attempt_num not in (1, 2):
        raise Invalid(f"invalid_attempt_number:{attempt_num}")
    defn = ENDPOINT_DEFINITIONS[endpoint_id]
    host = defn["host"]
    if host not in ALLOWED_V2_HOSTS:
        raise Invalid(f"disallowed_host:{host}")
    encoding = "gzip" if attempt_num == 1 else "identity"
    return {
        "endpoint_id": endpoint_id,
        "source_id": defn["source_id"],
        "method": "GET",
        "host": host,
        "port": 443,
        "path": defn["path"],
        "redirect": False,
        "body": None,
        "headers": {
            "User-Agent": USER_AGENT,
            "Accept": "application/json, text/plain, */*",
            "Accept-Encoding": encoding,
            "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
            "Referer": defn["referer"],
        },
    }


def strip_untrusted_text(raw: Any, limit: int = 512) -> str:
    """Strip scripts/HTML tags, unescape safely twice, and remove control chars."""
    if type(raw) is not str:
        raise Invalid("untrusted_text_must_be_string")
    cleaned = _SCRIPT_STYLE_RE.sub(" ", raw)
    cleaned = _HTML_TAG_RE.sub(" ", cleaned)
    cleaned = html.unescape(cleaned)
    cleaned = _SCRIPT_STYLE_RE.sub(" ", cleaned)
    cleaned = _HTML_TAG_RE.sub(" ", cleaned)
    cleaned = "".join(" " if (ord(c) < 32 or 127 <= ord(c) <= 159) else c for c in cleaned)
    cleaned = " ".join(cleaned.split()).strip()
    if not cleaned:
        raise Invalid("empty_cleaned_text")
    return cleaned[:limit].strip()


def _unique_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in pairs:
        if k in out:
            raise Invalid(f"duplicate_json_key:{k}")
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
    if type(body) is not bytes or not 0 < len(body) <= MAX_BODY_BYTES:
        raise Invalid("invalid_or_oversize_body")
    try:
        raw_text = body.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise Invalid("invalid_utf8_body") from exc
    if "\x00" in raw_text:
        raise Invalid("null_byte_in_body")
    if raw_text.startswith("\ufeff"):
        raw_text = raw_text[1:]
    if raw_text.lstrip().startswith("<"):
        raise Invalid("unexpected_html_body")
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
        raise Invalid("malformed_json_body") from exc


def _parse_optional_decimal(val: Any) -> Decimal | None:
    if val is None or isinstance(val, bool):
        return None
    if type(val) is str and (not val.strip() or val.strip() == "-"):
        return None
    try:
        dec = val if isinstance(val, Decimal) else Decimal(str(val).strip())
    except (InvalidOperation, ValueError):
        return None
    return dec if dec.is_finite() else None


def _extract_iso_date_prefix(val: Any) -> str | None:
    if type(val) is not str:
        return None
    m = re.match(r"^\s*(\d{4}-\d{2}-\d{2})", val)
    if not m:
        return None
    iso = m.group(1)
    try:
        datetime.strptime(iso, "%Y-%m-%d")
    except ValueError:
        return None
    return iso


def _extract_rows_container(payload: Any) -> list[dict[str, Any]] | None:
    if isinstance(payload, dict):
        data = payload.get("data")
        if isinstance(data, dict):
            for key in ("results", "list", "diff", "items", "records"):
                cand = data.get(key)
                if isinstance(cand, list) and all(isinstance(x, dict) for x in cand):
                    return cand
                if isinstance(cand, dict) and all(isinstance(x, dict) for x in cand.values()):
                    return list(cand.values())
        elif isinstance(data, list) and all(isinstance(x, dict) for x in data):
            return data
        for key in ("results", "list", "rows"):
            cand = payload.get(key)
            if isinstance(cand, list) and all(isinstance(x, dict) for x in cand):
                return cand
    return None


def parse_swsresearch_sw_l1(
    body: bytes,
    *,
    received_at: str,
    requested_date: str,
    run_id: str,
    source_license: str = "swsresearch_public_web",
    taxonomy: V2Taxonomy | None = None,
    contract: V2Contract | None = None,
) -> MarketSourceParseResult:
    """Strictly parse candidate SWS Research Level-1 industry data; never coerce missing unit or date."""
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    con = contract if contract is not None else load_v2_contract()
    payload = _parse_json_bytes(body)
    rows = _extract_rows_container(payload)
    if not rows:
        return MarketSourceParseResult(
            source_id="swsresearch_sw_l1",
            status="UNRECOGNIZED_SCHEMA",
            qualified_for_v2=False,
            trade_date=None,
            has_benchmark_closes=False,
            benchmark_count=0,
            has_full_market_turnover=False,
            total_raw_sectors=0,
            mapped_unique_sw_sectors=0,
            unmapped_sectors_count=0,
            duplicate_sw_collisions=0,
            has_sector_turnover=False,
            has_explicit_unit=False,
            failure_code="UNRECOGNIZED_SCHEMA",
        )

    dates_found: set[str] = set()
    mapped: dict[str, dict[str, Any]] = {}
    unmapped = 0
    collisions = 0
    turnover_present = 0
    missing_unit_count = 0

    for row in rows:
        raw_name = None
        for k in ("swindexname", "indexName", "sector_name", "name"):
            if type(row.get(k)) is str and row[k].strip():
                raw_name = row[k].strip()
                break
        if raw_name is None:
            unmapped += 1
            continue
        code = resolve_sector_code(raw_name, tax)
        if code is None:
            unmapped += 1
            continue
        if code in mapped:
            collisions += 1
            continue

        row_date = None
        for k in ("bargaindate", "tradeDate", "trade_date", "date"):
            row_date = _extract_iso_date_prefix(row.get(k))
            if row_date is not None:
                break
        if row_date is not None:
            dates_found.add(row_date)

        close = _parse_optional_decimal(
            row.get("l8") if "l8" in row else (row.get("close") if "close" in row else row.get("last"))
        )
        pct = _parse_optional_decimal(
            row.get("l7") if "l7" in row else (row.get("pctChange") if "pctChange" in row else row.get("pct_change"))
        )
        amt = _parse_optional_decimal(
            row.get("l5") if "l5" in row else (row.get("amount") if "amount" in row else row.get("turnover"))
        )
        raw_unit = row.get("amount_unit") or row.get("turnover_unit") or row.get("unit")
        if amt is not None and amt > 0:
            turnover_present += 1
        unit_factor = _SWS_UNIT_FACTORS.get(str(raw_unit).strip()) if type(raw_unit) is str else None
        if amt is not None and unit_factor is None:
            missing_unit_count += 1

        mapped[code] = {
            "sector_code": code,
            "sector": raw_name,
            "trade_date": row_date,
            "close": decimal_to_str(close) if close is not None else None,
            "pct_change": decimal_to_str(pct) if pct is not None else None,
            "turnover_cny": (
                decimal_to_str(amt * unit_factor[1]) if (amt is not None and unit_factor is not None) else None
            ),
        }

    if len(dates_found) != 1:
        return MarketSourceParseResult(
            source_id="swsresearch_sw_l1",
            status="MISSING_TRADE_DATE",
            qualified_for_v2=False,
            trade_date=None,
            has_benchmark_closes=False,
            benchmark_count=0,
            has_full_market_turnover=False,
            total_raw_sectors=len(rows),
            mapped_unique_sw_sectors=len(mapped),
            unmapped_sectors_count=unmapped,
            duplicate_sw_collisions=collisions,
            has_sector_turnover=turnover_present > 0,
            has_explicit_unit=missing_unit_count == 0 and turnover_present > 0,
            failure_code="MISSING_TRADE_DATE",
        )

    trade_date = next(iter(dates_found))
    if turnover_present == 0:
        return MarketSourceParseResult(
            source_id="swsresearch_sw_l1",
            status="MISSING_TURNOVER",
            qualified_for_v2=False,
            trade_date=trade_date,
            has_benchmark_closes=False,
            benchmark_count=0,
            has_full_market_turnover=False,
            total_raw_sectors=len(rows),
            mapped_unique_sw_sectors=len(mapped),
            unmapped_sectors_count=unmapped,
            duplicate_sw_collisions=collisions,
            has_sector_turnover=False,
            has_explicit_unit=False,
            failure_code="MISSING_TURNOVER",
        )

    if missing_unit_count > 0:
        return MarketSourceParseResult(
            source_id="swsresearch_sw_l1",
            status="MISSING_UNIT_SPEC",
            qualified_for_v2=False,
            trade_date=trade_date,
            has_benchmark_closes=False,
            benchmark_count=0,
            has_full_market_turnover=False,
            total_raw_sectors=len(rows),
            mapped_unique_sw_sectors=len(mapped),
            unmapped_sectors_count=unmapped,
            duplicate_sw_collisions=collisions,
            has_sector_turnover=True,
            has_explicit_unit=False,
            failure_code="MISSING_UNIT_SPEC",
        )

    sectors_for_batch = []
    valid_count = 0
    for item in mapped.values():
        if item["pct_change"] is not None and item["turnover_cny"] is not None and item["trade_date"] == trade_date:
            valid_count += 1
        sectors_for_batch.append({
            "trade_date": item["trade_date"] or trade_date,
            "sector": item["sector_code"],
            "close": item["close"],
            "pct_change": item["pct_change"],
            "turnover": item["turnover_cny"],
            "turnover_unit": "CNY" if item["turnover_cny"] is not None else None,
            "volume": None,
            "volume_unit": None,
        })

    floor = Decimal(str(con.formulas_meta["min_cross_section_coverage"]))
    cov_ratio = Decimal(valid_count) / Decimal(len(tax.sectors))
    if cov_ratio < floor:
        return MarketSourceParseResult(
            source_id="swsresearch_sw_l1",
            status="LOW_SW_COVERAGE",
            qualified_for_v2=False,
            trade_date=trade_date,
            has_benchmark_closes=False,
            benchmark_count=0,
            has_full_market_turnover=False,
            total_raw_sectors=len(rows),
            mapped_unique_sw_sectors=len(mapped),
            unmapped_sectors_count=unmapped,
            duplicate_sw_collisions=collisions,
            has_sector_turnover=True,
            has_explicit_unit=True,
            failure_code="LOW_SW_COVERAGE",
        )

    batch = _build_validated_batch(
        run_id=run_id,
        source_id="swsresearch_sw_l1",
        source_license=source_license,
        input_format="json",
        requested_date=requested_date,
        received_at=received_at,
        taxonomy_version=tax.taxonomy_version,
        backfill_with_current_constituents=False,
        market_summary_raw=None,
        benchmarks_raw=[],
        sectors_raw=sectors_for_batch,
        taxonomy=tax,
        contract=con,
    )
    return MarketSourceParseResult(
        source_id="swsresearch_sw_l1",
        status="QUALIFIED_SW_L1",
        qualified_for_v2=True,
        trade_date=trade_date,
        has_benchmark_closes=False,
        benchmark_count=0,
        has_full_market_turnover=False,
        total_raw_sectors=len(rows),
        mapped_unique_sw_sectors=len(mapped),
        unmapped_sectors_count=unmapped,
        duplicate_sw_collisions=collisions,
        has_sector_turnover=True,
        has_explicit_unit=True,
        failure_code=None,
        batch=batch,
    )


def parse_eastmoney_market_board(
    bench_body: bytes,
    board_body: bytes,
    *,
    taxonomy: V2Taxonomy | None = None,
) -> MarketSourceParseResult:
    """Inspect Eastmoney benchmark snapshot + board list; reject taxonomy mismatch cleanly."""
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    bench_payload = _parse_json_bytes(bench_body)
    board_payload = _parse_json_bytes(board_body)

    bench_rows = _extract_rows_container(bench_payload) or []
    board_rows = _extract_rows_container(board_payload) or []

    bench_hits: set[str] = set()
    bench_turnover_hits = 0
    for row in bench_rows:
        raw_code = str(row.get("f12", "")).strip()
        sym = _EM_BENCHMARK_MAP.get(raw_code)
        if sym is None:
            continue
        close_val = _parse_optional_decimal(row.get("f2"))
        pct_val = _parse_optional_decimal(row.get("f3"))
        if close_val is not None and close_val > 0 and pct_val is not None:
            bench_hits.add(sym)
        amt_val = _parse_optional_decimal(row.get("f6"))
        if amt_val is not None and amt_val > 0:
            bench_turnover_hits += 1

    mapped: set[str] = set()
    unmapped = 0
    collisions = 0
    board_turnover_hits = 0
    for row in board_rows:
        name = row.get("f14")
        if type(name) is not str or not name.strip():
            unmapped += 1
            continue
        amt = _parse_optional_decimal(row.get("f6"))
        if amt is not None and amt > 0:
            board_turnover_hits += 1
        code = resolve_sector_code(name.strip(), tax)
        if code is None:
            unmapped += 1
        elif code in mapped:
            collisions += 1
        else:
            mapped.add(code)

    if not board_rows:
        status = "UNRECOGNIZED_SCHEMA"
        failure_code = "EMPTY_OR_UNRECOGNIZED_BOARD_LIST"
    elif unmapped > 0 or collisions > 0:
        # Eastmoney board names follow EM proprietary industry taxonomy rather than SW L1 snapshot.
        status = "TAXONOMY_MISMATCH"
        failure_code = "NON_SW_L1_BOARD_TAXONOMY"
    else:
        # Even if names mapped 1-to-1, EM quote endpoint lacks explicit trade_date and unit fields.
        status = "MISSING_TRADE_DATE"
        failure_code = "MISSING_TRADE_DATE_AND_UNIT"

    return MarketSourceParseResult(
        source_id="eastmoney_market_board",
        status=status,
        qualified_for_v2=False,
        trade_date=None,
        has_benchmark_closes=len(bench_hits) == len(tax.required_benchmarks),
        benchmark_count=len(bench_hits),
        has_full_market_turnover=False,
        total_raw_sectors=len(board_rows),
        mapped_unique_sw_sectors=len(mapped),
        unmapped_sectors_count=unmapped,
        duplicate_sw_collisions=collisions,
        has_sector_turnover=board_turnover_hits > 0 or bench_turnover_hits > 0,
        has_explicit_unit=False,
        failure_code=failure_code,
        batch=None,
    )


def _shanghai_datetime_to_utc_iso(raw_dt: Any) -> str:
    if type(raw_dt) is not str or not raw_dt.strip():
        raise Invalid("missing_publish_datetime")
    cleaned = raw_dt.strip()
    try:
        if "T" in cleaned and ("+" in cleaned or cleaned.endswith("Z")):
            return stamp(instant(cleaned))
        dt = datetime.strptime(cleaned[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=SHANGHAI_TZ)
        return stamp(dt)
    except ValueError as exc:
        raise Invalid(f"invalid_publish_datetime:{cleaned}") from exc


def _safe_https_or_fallback(raw_url: Any, fallback_url: str) -> str:
    if type(raw_url) is str and raw_url.strip():
        candidate = raw_url.strip()
        try:
            parsed = urlsplit(candidate)
            if parsed.scheme == "https" and parsed.hostname and not parsed.username and not parsed.password:
                return candidate[:2048]
        except ValueError:
            pass
    return fallback_url


def _finalize_news_candidates(
    source_id: str,
    raw_count: int,
    candidates: list[NormalizedEventCandidate],
    rejected: int,
    *,
    schema_error: str | None = None,
) -> NewsSourceParseResult:
    counts = {"exact_day": 0, "date_range": 0, "deadline": 0, "unresolved": 0}
    for cand in candidates:
        counts[cand.date_precision] = counts.get(cand.date_precision, 0) + 1
    if schema_error:
        status = schema_error
    elif candidates:
        status = "PARSED"
    elif raw_count == 0:
        status = "EMPTY_FEED"
    else:
        status = "ALL_REJECTED"
    return NewsSourceParseResult(
        source_id=source_id,
        status=status,
        raw_item_count=raw_count,
        accepted_count=len(candidates),
        rejected_count=rejected,
        timing_precision_counts=MappingProxyType(counts),
        failure_code=schema_error,
        candidates=tuple(candidates),
    )


def parse_sina_7x24_finance(
    body: bytes,
    *,
    received_at: str,
    run_id: str,
    source_license: str = "sina_finance_public_feed",
    taxonomy: V2Taxonomy | None = None,
) -> NewsSourceParseResult:
    """Parse Sina Finance 7x24 feed JSON with strict XSS/tag stripping and received_at boundary."""
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    rec_iso = stamp(instant(received_at))
    payload = _parse_json_bytes(body)
    try:
        items = payload["result"]["data"]["feed"]["list"]
    except (KeyError, TypeError):
        return _finalize_news_candidates("sina_7x24_finance", 0, [], 0, schema_error="UNRECOGNIZED_SCHEMA")
    if not isinstance(items, list):
        return _finalize_news_candidates("sina_7x24_finance", 0, [], 0, schema_error="UNRECOGNIZED_SCHEMA")

    candidates: list[NormalizedEventCandidate] = []
    rejected = 0
    for row in items:
        if not isinstance(row, dict):
            rejected += 1
            continue
        try:
            item_id = re.sub(r"[^A-Za-z0-9_-]", "", str(row.get("id", ""))) or "item"
            pub_iso = _shanghai_datetime_to_utc_iso(row.get("create_time") or row.get("update_time"))
            title = strip_untrusted_text(row.get("rich_text") or row.get("title") or "", limit=300)
            locator = _safe_https_or_fallback(
                row.get("docurl"),
                f"https://zhibo.sina.com.cn/api/zhibo/feed?zhibo_id=152&id={item_id}",
            )
            cand = _build_candidate(
                {
                    "source_id": "sina_7x24_finance",
                    "source_license": source_license,
                    "locator": locator,
                    "title": title,
                    "summary": title,
                    "source_timezone": "Asia/Shanghai",
                    "published_at": pub_iso,
                    "received_at": rec_iso,
                    "impact_level": "unknown",
                },
                default_run_id=run_id,
                taxonomy=tax,
            )
            candidates.append(cand)
        except Invalid:
            rejected += 1
    return _finalize_news_candidates("sina_7x24_finance", len(items), candidates, rejected)


def parse_eastmoney_fast_news(
    body: bytes,
    *,
    received_at: str,
    run_id: str,
    source_license: str = "eastmoney_fastnews_public_feed",
    taxonomy: V2Taxonomy | None = None,
) -> NewsSourceParseResult:
    """Parse Eastmoney 7x24 fast news JSON."""
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    rec_iso = stamp(instant(received_at))
    payload = _parse_json_bytes(body)
    data = payload.get("data") if isinstance(payload, dict) else None
    items = None
    if isinstance(data, dict):
        items = data.get("fastNewsList") if isinstance(data.get("fastNewsList"), list) else data.get("list")
    if not isinstance(items, list):
        return _finalize_news_candidates("eastmoney_fast_news", 0, [], 0, schema_error="UNRECOGNIZED_SCHEMA")

    candidates: list[NormalizedEventCandidate] = []
    rejected = 0
    for row in items:
        if not isinstance(row, dict):
            rejected += 1
            continue
        try:
            code = re.sub(r"[^A-Za-z0-9_-]", "", str(row.get("code", ""))) or "item"
            pub_iso = _shanghai_datetime_to_utc_iso(row.get("showTime"))
            raw_title = row.get("title") or row.get("summary") or ""
            raw_summary = row.get("summary") or raw_title
            title = strip_untrusted_text(raw_title, limit=300)
            summary = strip_untrusted_text(raw_summary, limit=1000)
            locator = _safe_https_or_fallback(
                row.get("url"),
                f"https://np-weblist.eastmoney.com/fastnews/{code}",
            )
            cand = _build_candidate(
                {
                    "source_id": "eastmoney_fast_news",
                    "source_license": source_license,
                    "locator": locator,
                    "title": title,
                    "summary": summary,
                    "source_timezone": "Asia/Shanghai",
                    "published_at": pub_iso,
                    "received_at": rec_iso,
                    "impact_level": "unknown",
                },
                default_run_id=run_id,
                taxonomy=tax,
            )
            candidates.append(cand)
        except Invalid:
            rejected += 1
    return _finalize_news_candidates("eastmoney_fast_news", len(items), candidates, rejected)


def parse_wallstreetcn_lives(
    body: bytes,
    *,
    received_at: str,
    run_id: str,
    source_license: str = "wallstreetcn_public_feed",
    taxonomy: V2Taxonomy | None = None,
) -> NewsSourceParseResult:
    """Parse WallstreetCN A-share lives JSON with Unix timestamp conversion and XSS cleaning."""
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    rec_iso = stamp(instant(received_at))
    payload = _parse_json_bytes(body)
    data = payload.get("data") if isinstance(payload, dict) else None
    items = data.get("items") if isinstance(data, dict) else None
    if not isinstance(items, list):
        return _finalize_news_candidates("wallstreetcn_lives", 0, [], 0, schema_error="UNRECOGNIZED_SCHEMA")

    candidates: list[NormalizedEventCandidate] = []
    rejected = 0
    for row in items:
        if not isinstance(row, dict):
            rejected += 1
            continue
        try:
            item_id = re.sub(r"[^A-Za-z0-9_-]", "", str(row.get("id", ""))) or "item"
            ts = row.get("display_time")
            if type(ts) is not int or not 1_000_000_000 <= ts <= 4_102_444_800:
                raise Invalid("invalid_unix_timestamp")
            pub_iso = stamp(datetime.fromtimestamp(ts, tz=UTC))
            raw_content = row.get("content_text") or row.get("content") or row.get("title") or ""
            raw_title = row.get("title") or raw_content
            title = strip_untrusted_text(raw_title, limit=300)
            summary = strip_untrusted_text(raw_content, limit=1000)
            locator = _safe_https_or_fallback(
                row.get("uri"),
                f"https://api-one-wscn.awtmt.com/lives/{item_id}",
            )
            cand = _build_candidate(
                {
                    "source_id": "wallstreetcn_lives",
                    "source_license": source_license,
                    "locator": locator,
                    "title": title,
                    "summary": summary,
                    "source_timezone": "Asia/Shanghai",
                    "published_at": pub_iso,
                    "received_at": rec_iso,
                    "impact_level": "unknown",
                },
                default_run_id=run_id,
                taxonomy=tax,
            )
            candidates.append(cand)
        except Invalid:
            rejected += 1
    return _finalize_news_candidates("wallstreetcn_lives", len(items), candidates, rejected)
