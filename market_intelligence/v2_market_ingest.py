"""Offline daily market and sector batch parser and validator for V2 Stage 1.

Numerical convention:
- `pct_change` is represented in percentage-point units (e.g. `"2.45"` means +2.45%).
- `turnover_cny` is normalized strictly to canonical CNY; `volume_shares` is normalized
  strictly to canonical SHARES. Volume never substitutes for missing turnover.
"""

from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation
import hashlib
import io
import json
from pathlib import Path
from types import MappingProxyType
from typing import Any

from .models import Invalid, canonical, instant, stamp, text
from .v2_contracts import (
    V2Contract,
    V2Taxonomy,
    load_v2_contract,
    load_v2_taxonomy,
    resolve_sector_code,
)

MAX_IMPORT_BYTES = 4 * 1024 * 1024
MAX_JSON_DEPTH = 32

VALID_MARKET_SCOPES = frozenset({"A_SHARE_ALL", "SSE_SZSE_BSE", "SSE_SZSE"})
CSV_COLUMNS = [
    "record_type",
    "code_or_name",
    "trade_date",
    "close",
    "prev_close",
    "pct_change",
    "turnover",
    "turnover_unit",
    "volume",
    "volume_unit",
    "market_scope",
]

AMOUNT_UNIT_FACTORS: MappingProxyType[str, tuple[str, Decimal]] = MappingProxyType({
    "CNY": ("CNY", Decimal("1")),
    "元": ("CNY", Decimal("1")),
    "CNY_10K": ("CNY_10K", Decimal("10000")),
    "万元": ("CNY_10K", Decimal("10000")),
    "CNY_100M": ("CNY_100M", Decimal("100000000")),
    "亿元": ("CNY_100M", Decimal("100000000")),
})

VOLUME_UNIT_FACTORS: MappingProxyType[str, tuple[str, Decimal]] = MappingProxyType({
    "SHARES": ("SHARES", Decimal("1")),
    "股": ("SHARES", Decimal("1")),
    "LOTS": ("LOTS", Decimal("100")),
    "手": ("LOTS", Decimal("100")),
    "SHARES_10K": ("SHARES_10K", Decimal("10000")),
    "万股": ("SHARES_10K", Decimal("10000")),
    "SHARES_100M": ("SHARES_100M", Decimal("100000000")),
    "亿股": ("SHARES_100M", Decimal("100000000")),
})


@dataclass(frozen=True)
class MarketSummaryRow:
    """Normalized full-market summary record for one trading date."""

    trade_date: str
    market_scope: str
    total_turnover_cny: Decimal | None
    raw_turnover_unit: str | None
    total_volume_shares: Decimal | None
    raw_volume_unit: str | None
    turnover_status: str
    volume_status: str


@dataclass(frozen=True)
class BenchmarkRow:
    """Normalized benchmark daily bar (supports null turnover/volume)."""

    trade_date: str
    symbol: str
    close: Decimal
    prev_close: Decimal | None
    pct_change: Decimal
    turnover_cny: Decimal | None
    raw_turnover_unit: str | None
    volume_shares: Decimal | None
    raw_volume_unit: str | None


@dataclass(frozen=True)
class SectorRow:
    """Normalized taxonomy-bound sector daily observation."""

    trade_date: str
    taxonomy_version: str
    sector_code: str
    raw_label: str
    close: Decimal | None
    pct_change: Decimal | None
    turnover_cny: Decimal | None
    raw_turnover_unit: str | None
    volume_shares: Decimal | None
    raw_volume_unit: str | None
    is_valid_for_coverage: bool


@dataclass(frozen=True)
class ParsedMarketBatch:
    """Validated, canonicalized daily market & sector snapshot ready for storage."""

    run_id: str
    source_id: str
    source_license: str
    input_format: str
    requested_date: str
    trade_date: str
    received_at: str
    taxonomy_version: str
    market_summary: MarketSummaryRow | None
    benchmarks: tuple[BenchmarkRow, ...]
    sectors: tuple[SectorRow, ...]
    valid_sector_count: int
    expected_sector_count: int
    coverage_ratio: Decimal
    missing_sectors: tuple[str, ...]
    meets_coverage_floor: bool
    batch_digest: str


def decimal_to_str(value: Decimal | None) -> str | None:
    """Format a finite Decimal deterministically without scientific notation."""
    if value is None:
        return None
    normalized = value.normalize()
    if normalized == 0:
        return "0"
    rendered = format(normalized, "f")
    if "." in rendered:
        rendered = rendered.rstrip("0").rstrip(".")
    return rendered


def _parse_iso_date(value: Any, label: str = "trade_date") -> str:
    if type(value) is not str or len(value) != 10:
        raise Invalid(f"invalid_{label}")
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise Invalid(f"invalid_{label}") from exc
    if parsed.isoformat() != value:
        raise Invalid(f"invalid_{label}")
    return value


def _clean_optional_str(value: Any) -> str | None:
    if value is None:
        return None
    if type(value) is not str:
        raise Invalid("expected string field")
    stripped = value.strip()
    return stripped if stripped else None


def _parse_decimal(value: Any, field_name: str, *, allow_none: bool = False) -> Decimal | None:
    if value is None or (type(value) is str and not value.strip()):
        if allow_none:
            return None
        raise Invalid(f"missing_{field_name}")
    if isinstance(value, bool):
        raise Invalid(f"invalid_{field_name}")
    try:
        dec = value if isinstance(value, Decimal) else Decimal(str(value).strip())
    except (InvalidOperation, ValueError) as exc:
        raise Invalid(f"invalid_{field_name}") from exc
    if not dec.is_finite():
        raise Invalid(f"nonfinite_{field_name}")
    return dec


def _parse_turnover(raw_val: Any, raw_unit: Any) -> tuple[Decimal | None, str | None]:
    unit_str = _clean_optional_str(raw_unit)
    val = _parse_decimal(raw_val, "turnover", allow_none=True)

    if unit_str is not None:
        if unit_str in VOLUME_UNIT_FACTORS:
            raise Invalid("unit_kind_mismatch_volume_as_amount")
        if unit_str not in AMOUNT_UNIT_FACTORS:
            raise Invalid("missing_or_invalid_turnover_unit")

    if val is None:
        return None, None
    if unit_str is None:
        raise Invalid("missing_or_invalid_turnover_unit")
    if val < 0:
        raise Invalid("negative_turnover")

    canon_unit, factor = AMOUNT_UNIT_FACTORS[unit_str]
    return val * factor, canon_unit


def _parse_volume(raw_val: Any, raw_unit: Any) -> tuple[Decimal | None, str | None]:
    unit_str = _clean_optional_str(raw_unit)
    val = _parse_decimal(raw_val, "volume", allow_none=True)

    if unit_str is not None:
        if unit_str in AMOUNT_UNIT_FACTORS:
            raise Invalid("unit_kind_mismatch_volume_as_amount")
        if unit_str not in VOLUME_UNIT_FACTORS:
            raise Invalid("missing_or_invalid_volume_unit")

    if val is None:
        return None, None
    if unit_str is None:
        raise Invalid("missing_or_invalid_volume_unit")
    if val < 0:
        raise Invalid("negative_volume")

    canon_unit, factor = VOLUME_UNIT_FACTORS[unit_str]
    return val * factor, canon_unit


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


def _decode_utf8(raw_bytes_or_text: bytes | str) -> str:
    if isinstance(raw_bytes_or_text, bytes):
        if len(raw_bytes_or_text) > MAX_IMPORT_BYTES:
            raise Invalid("import_payload_too_large")
        try:
            raw_text = raw_bytes_or_text.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise Invalid("invalid_utf8_payload") from exc
    elif isinstance(raw_bytes_or_text, str):
        encoded_len = len(raw_bytes_or_text.encode("utf-8"))
        if encoded_len > MAX_IMPORT_BYTES:
            raise Invalid("import_payload_too_large")
        raw_text = raw_bytes_or_text
    else:
        raise Invalid("invalid_payload_type")
    if raw_text.startswith("\ufeff"):
        raw_text = raw_text[1:]
    if not raw_text.strip():
        raise Invalid("empty_market_payload")
    return raw_text


def _build_validated_batch(
    *,
    run_id: str,
    source_id: str,
    source_license: str,
    input_format: str,
    requested_date: str,
    received_at: str,
    taxonomy_version: str,
    backfill_with_current_constituents: bool,
    market_summary_raw: dict[str, Any] | None,
    benchmarks_raw: list[dict[str, Any]],
    sectors_raw: list[dict[str, Any]],
    taxonomy: V2Taxonomy | None,
    contract: V2Contract | None,
) -> ParsedMarketBatch:
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    con = contract if contract is not None else load_v2_contract()

    text(run_id, "run_id", 120)
    text(source_id, "source_id", 80)
    text(source_license, "source_license", 120)
    req_date = _parse_iso_date(requested_date, "requested_date")
    rec_ts = stamp(instant(received_at))
    tax_ver = text(taxonomy_version, "taxonomy_version", 80).strip()
    if backfill_with_current_constituents:
        raise Invalid("cross_version_backfill_forbidden")
    if tax_ver != tax.taxonomy_version:
        raise Invalid("cross_version_backfill_forbidden")

    observed_dates: set[str] = set()

    market_summary: MarketSummaryRow | None = None
    if market_summary_raw is not None:
        m_date = _parse_iso_date(market_summary_raw.get("trade_date"), "trade_date")
        observed_dates.add(m_date)
        scope = _clean_optional_str(market_summary_raw.get("market_scope"))
        if scope is None or scope not in VALID_MARKET_SCOPES:
            raise Invalid("invalid_market_scope")
        tot_turn, turn_unit = _parse_turnover(
            market_summary_raw.get("turnover"),
            market_summary_raw.get("turnover_unit"),
        )
        tot_vol, vol_unit = _parse_volume(
            market_summary_raw.get("volume"),
            market_summary_raw.get("volume_unit"),
        )
        market_summary = MarketSummaryRow(
            trade_date=m_date,
            market_scope=scope,
            total_turnover_cny=tot_turn,
            raw_turnover_unit=turn_unit,
            total_volume_shares=tot_vol,
            raw_volume_unit=vol_unit,
            turnover_status="OK" if tot_turn is not None else "MISSING",
            volume_status="OK" if tot_vol is not None else "MISSING",
        )

    allowed_benchmarks = set(tax.required_benchmarks)
    seen_benchmarks: set[str] = set()
    benchmarks: list[BenchmarkRow] = []
    for row in benchmarks_raw:
        b_date = _parse_iso_date(row.get("trade_date"), "trade_date")
        observed_dates.add(b_date)
        symbol = _clean_optional_str(row.get("symbol"))
        if symbol is None or symbol not in allowed_benchmarks:
            raise Invalid("forbidden_or_unknown_benchmark")
        if symbol in seen_benchmarks:
            raise Invalid(f"duplicate_benchmark:{symbol}")
        seen_benchmarks.add(symbol)
        close = _parse_decimal(row.get("close"), "benchmark_close")
        if close is None or close <= 0:
            raise Invalid("benchmark_close_must_be_positive")
        prev_close = _parse_decimal(row.get("prev_close"), "benchmark_prev_close", allow_none=True)
        if prev_close is not None and prev_close <= 0:
            raise Invalid("benchmark_prev_close_must_be_positive")
        pct_change = _parse_decimal(row.get("pct_change"), "benchmark_pct_change")
        assert pct_change is not None
        b_turn, b_turn_unit = _parse_turnover(row.get("turnover"), row.get("turnover_unit"))
        b_vol, b_vol_unit = _parse_volume(row.get("volume"), row.get("volume_unit"))
        benchmarks.append(
            BenchmarkRow(
                trade_date=b_date,
                symbol=symbol,
                close=close,
                prev_close=prev_close,
                pct_change=pct_change,
                turnover_cny=b_turn,
                raw_turnover_unit=b_turn_unit,
                volume_shares=b_vol,
                raw_volume_unit=b_vol_unit,
            )
        )

    seen_sectors: set[str] = set()
    sectors: list[SectorRow] = []
    valid_sectors: set[str] = set()
    for row in sectors_raw:
        s_date = _parse_iso_date(row.get("trade_date"), "trade_date")
        observed_dates.add(s_date)
        raw_label = _clean_optional_str(row.get("sector"))
        if raw_label is None:
            raise Invalid("unmapped_sector")
        sector_code = resolve_sector_code(raw_label, tax)
        if sector_code is None:
            raise Invalid(f"unmapped_sector:{raw_label}")
        if sector_code in seen_sectors:
            raise Invalid("duplicate_sector_in_batch")
        seen_sectors.add(sector_code)

        s_close = _parse_decimal(row.get("close"), "sector_close", allow_none=True)
        if s_close is not None and s_close <= 0:
            raise Invalid("sector_close_must_be_positive")
        s_pct = _parse_decimal(row.get("pct_change"), "sector_pct_change", allow_none=True)
        s_turn, s_turn_unit = _parse_turnover(row.get("turnover"), row.get("turnover_unit"))
        s_vol, s_vol_unit = _parse_volume(row.get("volume"), row.get("volume_unit"))
        is_valid = (
            s_pct is not None
            and s_turn is not None
            and s_turn > 0
        )
        if is_valid:
            valid_sectors.add(sector_code)

        sectors.append(
            SectorRow(
                trade_date=s_date,
                taxonomy_version=tax.taxonomy_version,
                sector_code=sector_code,
                raw_label=raw_label,
                close=s_close,
                pct_change=s_pct,
                turnover_cny=s_turn,
                raw_turnover_unit=s_turn_unit,
                volume_shares=s_vol,
                raw_volume_unit=s_vol_unit,
                is_valid_for_coverage=is_valid,
            )
        )

    if not observed_dates:
        raise Invalid("empty_market_records")
    if len(observed_dates) != 1:
        raise Invalid("mixed_trade_dates_in_batch")
    batch_trade_date = next(iter(observed_dates))

    expected_count = len(tax.sectors)
    valid_count = len(valid_sectors)
    coverage_ratio = Decimal(valid_count) / Decimal(expected_count)
    floor = Decimal(str(con.formulas_meta["min_cross_section_coverage"]))
    meets_floor = coverage_ratio >= floor

    all_codes = sorted(entry.sector_code for entry in tax.sectors)
    missing_sectors = tuple(code for code in all_codes if code not in valid_sectors)

    sorted_benchmarks = tuple(sorted(benchmarks, key=lambda b: b.symbol))
    sorted_sectors = tuple(sorted(sectors, key=lambda s: s.sector_code))

    digest_payload = {
        "trade_date": batch_trade_date,
        "taxonomy_version": tax.taxonomy_version,
        "market_summary": (
            None
            if market_summary is None
            else {
                "market_scope": market_summary.market_scope,
                "total_turnover_cny": decimal_to_str(market_summary.total_turnover_cny),
                "total_volume_shares": decimal_to_str(market_summary.total_volume_shares),
            }
        ),
        "benchmarks": [
            {
                "symbol": b.symbol,
                "close": decimal_to_str(b.close),
                "prev_close": decimal_to_str(b.prev_close),
                "pct_change": decimal_to_str(b.pct_change),
                "turnover_cny": decimal_to_str(b.turnover_cny),
                "volume_shares": decimal_to_str(b.volume_shares),
            }
            for b in sorted_benchmarks
        ],
        "sectors": [
            {
                "sector_code": s.sector_code,
                "close": decimal_to_str(s.close),
                "pct_change": decimal_to_str(s.pct_change),
                "turnover_cny": decimal_to_str(s.turnover_cny),
                "volume_shares": decimal_to_str(s.volume_shares),
                "is_valid_for_coverage": s.is_valid_for_coverage,
            }
            for s in sorted_sectors
        ],
    }
    batch_digest = hashlib.sha256(canonical(digest_payload).encode("utf-8")).hexdigest()

    return ParsedMarketBatch(
        run_id=run_id.strip(),
        source_id=source_id.strip(),
        source_license=source_license.strip(),
        input_format=input_format,
        requested_date=req_date,
        trade_date=batch_trade_date,
        received_at=rec_ts,
        taxonomy_version=tax.taxonomy_version,
        market_summary=market_summary,
        benchmarks=sorted_benchmarks,
        sectors=sorted_sectors,
        valid_sector_count=valid_count,
        expected_sector_count=expected_count,
        coverage_ratio=coverage_ratio,
        missing_sectors=missing_sectors,
        meets_coverage_floor=meets_floor,
        batch_digest=batch_digest,
    )


def parse_market_json(
    raw_bytes_or_text: bytes | str,
    *,
    overrides: dict[str, Any] | None = None,
    taxonomy: V2Taxonomy | None = None,
    contract: V2Contract | None = None,
) -> ParsedMarketBatch:
    """Parse and validate a JSON market daily batch."""
    raw_text = _decode_utf8(raw_bytes_or_text)
    _check_json_depth(raw_text)
    try:
        data = json.loads(
            raw_text,
            object_pairs_hook=_unique_pairs,
            parse_constant=_reject_nonfinite,
            parse_float=Decimal,
        )
    except Invalid:
        raise
    except ValueError as exc:
        raise Invalid("malformed_market_json") from exc

    if not isinstance(data, dict):
        raise Invalid("market_json_root_must_be_object")
    if overrides:
        data = {**data, **overrides}

    backfill_flag = bool(data.get("backfill_with_current_constituents", False))
    market_raw = data.get("market_summary")
    if market_raw is not None and not isinstance(market_raw, dict):
        raise Invalid("invalid_market_summary_object")

    benchmarks_raw = data.get("benchmarks", [])
    if not isinstance(benchmarks_raw, list) or not all(isinstance(x, dict) for x in benchmarks_raw):
        raise Invalid("invalid_benchmarks_list")

    sectors_raw = data.get("sectors", [])
    if not isinstance(sectors_raw, list) or not all(isinstance(x, dict) for x in sectors_raw):
        raise Invalid("invalid_sectors_list")

    return _build_validated_batch(
        run_id=data.get("run_id"),
        source_id=data.get("source_id"),
        source_license=data.get("source_license"),
        input_format="json",
        requested_date=data.get("requested_date"),
        received_at=data.get("received_at"),
        taxonomy_version=data.get("taxonomy_version"),
        backfill_with_current_constituents=backfill_flag,
        market_summary_raw=market_raw,
        benchmarks_raw=benchmarks_raw,
        sectors_raw=sectors_raw,
        taxonomy=taxonomy,
        contract=contract,
    )


def parse_market_csv(
    raw_bytes_or_text: bytes | str,
    *,
    run_id: str,
    source_id: str,
    source_license: str,
    requested_date: str,
    received_at: str,
    taxonomy_version: str | None = None,
    backfill_with_current_constituents: bool = False,
    taxonomy: V2Taxonomy | None = None,
    contract: V2Contract | None = None,
) -> ParsedMarketBatch:
    """Parse and validate a CSV daily market table sharing the canonical contract."""
    raw_text = _decode_utf8(raw_bytes_or_text)
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    effective_tax_ver = taxonomy_version if taxonomy_version is not None else tax.taxonomy_version

    reader = csv.DictReader(io.StringIO(raw_text))
    if reader.fieldnames != CSV_COLUMNS:
        raise Invalid("invalid_csv_columns")

    market_raw: dict[str, Any] | None = None
    benchmarks_raw: list[dict[str, Any]] = []
    sectors_raw: list[dict[str, Any]] = []

    for row in reader:
        if None in row:
            raise Invalid("malformed_csv_row_columns")
        if any(v is None for v in row.values()):
            raise Invalid("malformed_csv_row_missing_cells")
        rec_type = row["record_type"].strip().lower()
        code_or_name = row["code_or_name"].strip()
        if rec_type == "market":
            if market_raw is not None:
                raise Invalid("duplicate_market_summary")
            market_raw = {
                "trade_date": row["trade_date"].strip(),
                "market_scope": row["market_scope"].strip(),
                "turnover": row["turnover"].strip(),
                "turnover_unit": row["turnover_unit"].strip(),
                "volume": row["volume"].strip(),
                "volume_unit": row["volume_unit"].strip(),
            }
        elif rec_type == "benchmark":
            benchmarks_raw.append({
                "trade_date": row["trade_date"].strip(),
                "symbol": code_or_name,
                "close": row["close"].strip(),
                "prev_close": row["prev_close"].strip(),
                "pct_change": row["pct_change"].strip(),
                "turnover": row["turnover"].strip(),
                "turnover_unit": row["turnover_unit"].strip(),
                "volume": row["volume"].strip(),
                "volume_unit": row["volume_unit"].strip(),
            })
        elif rec_type == "sector":
            sectors_raw.append({
                "trade_date": row["trade_date"].strip(),
                "sector": code_or_name,
                "close": row["close"].strip(),
                "pct_change": row["pct_change"].strip(),
                "turnover": row["turnover"].strip(),
                "turnover_unit": row["turnover_unit"].strip(),
                "volume": row["volume"].strip(),
                "volume_unit": row["volume_unit"].strip(),
            })
        else:
            raise Invalid(f"invalid_record_type:{rec_type}")

    return _build_validated_batch(
        run_id=run_id,
        source_id=source_id,
        source_license=source_license,
        input_format="csv",
        requested_date=requested_date,
        received_at=received_at,
        taxonomy_version=effective_tax_ver,
        backfill_with_current_constituents=backfill_with_current_constituents,
        market_summary_raw=market_raw,
        benchmarks_raw=benchmarks_raw,
        sectors_raw=sectors_raw,
        taxonomy=tax,
        contract=contract,
    )


def load_market_file(
    path: str | Path,
    *,
    input_format: str = "auto",
    run_id: str | None = None,
    source_id: str | None = None,
    source_license: str | None = None,
    requested_date: str | None = None,
    received_at: str | None = None,
    taxonomy_version: str | None = None,
    taxonomy: V2Taxonomy | None = None,
    contract: V2Contract | None = None,
) -> ParsedMarketBatch:
    """Read a bounded CSV/JSON daily file from disk and return a validated batch."""
    target = Path(path)
    try:
        if not target.is_file():
            raise Invalid(f"market_input_not_found:{target}")
        if target.stat().st_size > MAX_IMPORT_BYTES:
            raise Invalid("import_payload_too_large")
        raw_bytes = target.read_bytes()
    except Invalid:
        raise
    except OSError as exc:
        raise Invalid(f"unreadable_market_input:{target}") from exc

    fmt = input_format.lower().strip()
    if fmt == "auto":
        suffix = target.suffix.lower()
        if suffix == ".json":
            fmt = "json"
        elif suffix == ".csv":
            fmt = "csv"
        else:
            raise Invalid(f"unsupported_market_file_format:{suffix or 'none'}")

    if fmt == "json":
        overrides = {
            k: v
            for k, v in (
                ("run_id", run_id),
                ("source_id", source_id),
                ("source_license", source_license),
                ("requested_date", requested_date),
                ("received_at", received_at),
                ("taxonomy_version", taxonomy_version),
            )
            if v is not None
        }
        return parse_market_json(
            raw_bytes,
            overrides=overrides or None,
            taxonomy=taxonomy,
            contract=contract,
        )
    if fmt == "csv":
        return parse_market_csv(
            raw_bytes,
            run_id=run_id,  # type: ignore[arg-type]
            source_id=source_id,  # type: ignore[arg-type]
            source_license=source_license,  # type: ignore[arg-type]
            requested_date=requested_date,  # type: ignore[arg-type]
            received_at=received_at,  # type: ignore[arg-type]
            taxonomy_version=taxonomy_version,
            taxonomy=taxonomy,
            contract=contract,
        )
    raise Invalid(f"unsupported_market_file_format:{fmt}")
