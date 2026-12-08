"""Read-only point-in-time input snapshot and calendar alignment for V2 Stage 3."""

from __future__ import annotations

from contextlib import closing
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import re
import sqlite3
from types import MappingProxyType
from typing import Any

from .models import Invalid, canonical, instant, stamp, text
from .store import external_path
from .v2_contracts import V2Contract, V2Taxonomy, load_v2_contract, load_v2_taxonomy
from .v2_event_ingest import SHANGHAI_TZ, resolve_impact_sectors
from .v2_event_store import (
    TradingCalendar,
    V2EventStore,
    _verify_existing_db as _verify_existing_event_db,
)
from .v2_market_store import (
    V2MarketStore,
    _verify_existing_db as _verify_existing_market_db,
)

MAX_INPUT_BYTES = 4 * 1024 * 1024
MAX_JSON_DEPTH = 32
DEFAULT_LOOKBACK_DAYS = 120
VALID_DIRECTIONS = frozenset({"bullish", "bearish", "neutral", "conflict", "unknown"})
ANNOTATION_DIRECTIONS = frozenset({"bullish", "bearish", "neutral"})

_EXPLICIT_NOTE_DIR_RE = re.compile(
    r"(?:^|[\s;；,，])direction\s*=\s*(bullish|bearish|neutral)(?:$|[\s;；,，])",
    re.IGNORECASE,
)

_BEARISH_PHRASES = (
    "未获批",
    "未能获批",
    "未通过",
    "未能成功",
    "不成功",
    "未达预期",
    "低于预期",
    "不及预期",
    "业绩预减",
    "业绩下滑",
    "大幅下滑",
    "业绩暴雷",
    "重大利空",
    "突发利空",
    "利空",
    "预亏",
    "亏损",
    "推迟",
    "延期",
    "取消",
    "失败",
    "暂停",
    "立案调查",
    "被调查",
    "监管处罚",
    "行政处罚",
    "召回",
    "大额减持",
    "减持",
    "停产",
    "违约",
    "下调评级",
    "评级下调",
    "下调目标",
    "风险警示",
    "证伪",
    "制裁",
    "加征关税",
    "tariffs imposed",
    "downgrade",
    "guidance cut",
    "cancelled",
    "delayed",
    "investigation",
    "bearish",
)

_BULLISH_PHRASES = (
    "重大利好",
    "实质利好",
    "突发利好",
    "利好",
    "发射成功",
    "圆满成功",
    "成功发射",
    "获批",
    "正式批准",
    "批准通过",
    "重大突破",
    "技术突破",
    "超预期",
    "高于预期",
    "业绩预增",
    "大幅预增",
    "同比大增",
    "中标",
    "重大签约",
    "签署战略协议",
    "正式量产",
    "规模量产",
    "政策扶持",
    "财政补贴",
    "专项补贴",
    "降准",
    "降息",
    "增持",
    "股份回购",
    "上调评级",
    "评级上调",
    "上调目标",
    "approved",
    "breakthrough",
    "earnings beat",
    "stimulus",
    "bullish",
)


@dataclass(frozen=True)
class MarketDayRow:
    """Normalized full-market summary record for a single trading date."""

    trade_date: str
    market_scope: str
    total_turnover_cny: Decimal | None
    turnover_status: str
    total_volume_shares: Decimal | None
    volume_status: str
    batch_id: str
    source_id: str
    source_license: str


@dataclass(frozen=True)
class BenchmarkDayRow:
    """Normalized benchmark bar for a single symbol and trading date."""

    trade_date: str
    symbol: str
    close: Decimal
    prev_close: Decimal | None
    pct_change: Decimal
    turnover_cny: Decimal | None
    volume_shares: Decimal | None
    batch_id: str
    source_id: str
    source_license: str


@dataclass(frozen=True)
class SectorDayRow:
    """Normalized sector observation for one taxonomy-bound SW L1 sector."""

    trade_date: str
    taxonomy_version: str
    sector_code: str
    close: Decimal | None
    pct_change: Decimal | None
    turnover_cny: Decimal | None
    volume_shares: Decimal | None
    is_valid_for_coverage: bool


@dataclass(frozen=True)
class SectorPanelDay:
    """Daily full cross-section panel across expected SW L1 sectors."""

    trade_date: str
    taxonomy_version: str
    batch_id: str
    source_id: str
    source_license: str
    valid_sector_count: int
    expected_sector_count: int
    coverage_ratio: Decimal
    sectors: MappingProxyType[str, SectorDayRow]


@dataclass(frozen=True)
class PointInTimeEvent:
    """Point-in-time visible event view reconstructed strictly <= as_of_utc."""

    event_id: str
    canonical_key: str
    title: str
    summary: str
    action: str | None
    impact_sectors: tuple[str, ...]
    impact_level: str
    effective_date_precision: str
    effective_event_date: str | None
    effective_status: str
    effective_conflict: bool
    first_received_at: str
    confirmed_at_utc: str | None
    resonance_anchor_utc: str | None
    effective_direction: str
    direction_source: str
    point_in_time_note: str | None
    historical_state_unverifiable: bool
    unverifiable_reason: str | None
    reminder_ack_count_as_of: int
    evidence_refs: tuple[dict[str, Any], ...]


@dataclass(frozen=True)
class MacroObservation:
    """Single released macroeconomic observation."""

    period: str
    value: Decimal
    released_at_utc: str
    unit: str


@dataclass(frozen=True)
class MacroSeriesInput:
    """Optional compliant macroeconomic series input with explicit cutoff & license."""

    series_id: str
    unit: str
    source_id: str
    source_license: str
    observations: tuple[MacroObservation, ...]


@dataclass(frozen=True)
class Stage3InputSnapshot:
    """Immutable point-in-time input snapshot consumed by all 14 Stage 3 formulas."""

    run_id: str
    trade_date: str
    as_of_utc: str
    taxonomy_version: str
    contract_version: str
    market_history_note: str
    calendar: TradingCalendar
    calendar_covers_trade_date: bool
    trade_date_is_trading_day: bool
    aligned_trading_dates: tuple[str, ...]
    market_by_date: MappingProxyType[str, MarketDayRow]
    benchmarks_by_symbol: MappingProxyType[str, MappingProxyType[str, BenchmarkDayRow]]
    sector_panels_by_date: MappingProxyType[str, SectorPanelDay]
    events_as_of: tuple[PointInTimeEvent, ...]
    due_reminders_as_of: MappingProxyType[str, Any]
    macro_series: tuple[MacroSeriesInput, ...]
    snapshot_warnings: tuple[str, ...]


def _parse_iso_date(value: Any, label: str = "date") -> str:
    if type(value) is not str or len(value) != 10:
        raise Invalid(f"invalid_{label}")
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise Invalid(f"invalid_{label}") from exc
    if parsed.isoformat() != value:
        raise Invalid(f"invalid_{label}")
    return value


def _to_decimal_opt(value: Any) -> Decimal | None:
    if value is None:
        return None
    if isinstance(value, Decimal):
        dec = value
    else:
        dec = Decimal(str(value))
    if not dec.is_finite():
        raise Invalid("nonfinite_decimal")
    return dec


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


def _read_bounded_json(path: str | Path, label: str) -> Any:
    target = Path(path)
    try:
        if not target.is_file():
            raise Invalid(f"{label}_not_found:{target}")
        if target.stat().st_size > MAX_INPUT_BYTES:
            raise Invalid(f"{label}_too_large")
        raw = target.read_bytes().decode("utf-8")
    except Invalid:
        raise
    except UnicodeDecodeError as exc:
        raise Invalid(f"invalid_utf8_{label}") from exc
    except OSError as exc:
        raise Invalid(f"unreadable_{label}:{target}") from exc
    if raw.startswith("\ufeff"):
        raw = raw[1:]
    if not raw.strip():
        raise Invalid(f"empty_{label}")
    _check_json_depth(raw)
    try:
        return json.loads(
            raw,
            object_pairs_hook=_unique_pairs,
            parse_constant=_reject_nonfinite,
            parse_float=Decimal,
        )
    except Invalid:
        raise
    except ValueError as exc:
        raise Invalid(f"malformed_{label}_json") from exc


def load_macro_json_file(path: str | Path) -> tuple[MacroSeriesInput, ...]:
    """Load and validate an optional compliant macroeconomic JSON file."""
    data = _read_bounded_json(path, "macro_json")
    if isinstance(data, dict) and "series" in data:
        raw_series_list = data.get("series")
    elif isinstance(data, dict):
        raw_series_list = [data]
    elif isinstance(data, list):
        raw_series_list = data
    else:
        raise Invalid("macro_json_root_invalid")

    if not isinstance(raw_series_list, list):
        raise Invalid("macro_series_must_be_list")

    parsed_series: list[MacroSeriesInput] = []
    seen_series_ids: set[str] = set()
    for item in raw_series_list:
        if not isinstance(item, dict):
            raise Invalid("macro_series_entry_must_be_object")
        series_id = text(item.get("series_id"), "series_id", 80).strip()
        if series_id in seen_series_ids:
            raise Invalid(f"duplicate_macro_series:{series_id}")
        seen_series_ids.add(series_id)
        unit = text(item.get("unit"), "macro_unit", 40).strip()
        source_id = text(item.get("source_id"), "source_id", 80).strip()
        source_license = text(item.get("source_license"), "source_license", 120).strip()
        raw_obs = item.get("observations")
        if not isinstance(raw_obs, list):
            raise Invalid(f"macro_observations_invalid:{series_id}")

        seen_periods: set[str] = set()
        obs_list: list[MacroObservation] = []
        for ob in raw_obs:
            if not isinstance(ob, dict):
                raise Invalid(f"macro_observation_invalid:{series_id}")
            period = text(ob.get("period"), "macro_period", 32).strip()
            if period in seen_periods:
                raise Invalid(f"duplicate_macro_period:{series_id}:{period}")
            seen_periods.add(period)
            ob_unit = ob.get("unit")
            if ob_unit is not None and text(ob_unit, "macro_unit", 40).strip() != unit:
                raise Invalid(f"macro_unit_mismatch:{series_id}:{period}")
            raw_val = ob.get("value")
            if raw_val is None or isinstance(raw_val, bool):
                raise Invalid(f"invalid_macro_value:{series_id}:{period}")
            try:
                val_dec = raw_val if isinstance(raw_val, Decimal) else Decimal(str(raw_val).strip())
            except Exception as exc:
                raise Invalid(f"invalid_macro_value:{series_id}:{period}") from exc
            if not val_dec.is_finite():
                raise Invalid(f"nonfinite_macro_value:{series_id}:{period}")
            rel_iso = stamp(instant(ob.get("released_at_utc")))
            obs_list.append(
                MacroObservation(
                    period=period,
                    value=val_dec,
                    released_at_utc=rel_iso,
                    unit=unit,
                )
            )
        obs_list.sort(key=lambda o: (o.period, o.released_at_utc))
        parsed_series.append(
            MacroSeriesInput(
                series_id=series_id,
                unit=unit,
                source_id=source_id,
                source_license=source_license,
                observations=tuple(obs_list),
            )
        )
    return tuple(parsed_series)


def load_event_annotations_file(path: str | Path) -> list[dict[str, str]]:
    """Load bounded optional point-in-time event direction annotations."""
    data = _read_bounded_json(path, "event_annotations")
    if isinstance(data, dict) and "annotations" in data:
        rows = data.get("annotations")
    elif isinstance(data, list):
        rows = data
    else:
        raise Invalid("event_annotations_root_invalid")
    if not isinstance(rows, list):
        raise Invalid("event_annotations_must_be_list")
    cleaned: list[dict[str, str]] = []
    for row in rows:
        if not isinstance(row, dict):
            raise Invalid("event_annotation_entry_must_be_object")
        direction = text(row.get("direction"), "direction", 24).strip().lower()
        if direction not in ANNOTATION_DIRECTIONS:
            raise Invalid(f"invalid_annotation_direction:{direction}")
        ann_at = stamp(instant(row.get("annotated_at")))
        ev_id = row.get("event_id")
        canon_key = row.get("canonical_key")
        if ev_id is None and canon_key is None:
            raise Invalid("annotation_requires_event_id_or_canonical_key")
        cleaned.append(
            {
                "event_id": text(ev_id, "event_id", 80).strip() if ev_id is not None else "",
                "canonical_key": text(canon_key, "canonical_key", 128).strip() if canon_key is not None else "",
                "direction": direction,
                "annotated_at": ann_at,
            }
        )
    return cleaned


def _strip_matched_spans(text_lower: str, phrases: tuple[str, ...]) -> tuple[list[str], str]:
    hits: list[str] = []
    remaining = text_lower
    for phrase in sorted(phrases, key=len, reverse=True):
        needle = phrase.lower()
        if needle in remaining:
            hits.append(phrase)
            remaining = remaining.replace(needle, " ")
    return hits, remaining


def _infer_event_direction(
    *,
    event_id: str,
    canonical_key: str,
    title: str,
    summary: str,
    action: str | None,
    point_in_time_note: str | None,
    evidence_rows: list[dict[str, Any]],
    cutoff_utc: str,
    annotations: list[dict[str, str]],
) -> tuple[str, str]:
    matched_ann: list[dict[str, str]] = []
    for ann in annotations:
        if ann["annotated_at"] > cutoff_utc:
            continue
        if (ann["event_id"] and ann["event_id"] == event_id) or (
            ann["canonical_key"] and ann["canonical_key"] == canonical_key
        ):
            matched_ann.append(ann)
    if matched_ann:
        matched_ann.sort(key=lambda item: item["annotated_at"])
        distinct_dirs = {item["direction"] for item in matched_ann}
        if len(distinct_dirs) > 1:
            return "conflict", "annotation_conflict"
        return matched_ann[-1]["direction"], "explicit_annotation"

    if point_in_time_note:
        m = _EXPLICIT_NOTE_DIR_RE.search(point_in_time_note)
        if m:
            return m.group(1).lower(), "note_directive"

    blobs = [title, summary, action or "", point_in_time_note or ""]
    for ev in evidence_rows:
        blobs.append(str(ev.get("title") or ""))
        blobs.append(str(ev.get("summary") or ""))
    joined_lower = "\n".join(blobs).lower()

    # Check negated/bearish phrases first so "未能成功" does not falsely hit "成功".
    bear_hits, remainder = _strip_matched_spans(joined_lower, _BEARISH_PHRASES)
    bull_hits, _ = _strip_matched_spans(remainder, _BULLISH_PHRASES)
    if bull_hits and bear_hits:
        return "conflict", "rule_lexicon_conflict"
    if bull_hits:
        return "bullish", "rule_lexicon"
    if bear_hits:
        return "bearish", "rule_lexicon"
    return "unknown", "none"


def _fetch_batch_licenses(market_store: V2MarketStore, batch_ids: set[str]) -> dict[str, str]:
    if not batch_ids:
        return {}
    sorted_ids = sorted(batch_ids)
    placeholders = ",".join("?" for _ in sorted_ids)
    rows = market_store.db.execute(
        f"SELECT batch_id, source_license FROM v2_market_batches WHERE batch_id IN ({placeholders})",
        tuple(sorted_ids),
    ).fetchall()
    return {row["batch_id"]: row["source_license"] for row in rows}


def _reconstruct_point_in_time_events(
    *,
    event_store: V2EventStore,
    raw_events: list[dict[str, Any]],
    cutoff_utc: str,
    trade_date: str,
    taxonomy: V2Taxonomy,
    annotations: list[dict[str, str]],
) -> tuple[PointInTimeEvent, ...]:
    events_out: list[PointInTimeEvent] = []
    for raw in raw_events:
        event_id = raw["event_id"]
        ev_meta = event_store.db.execute(
            "SELECT subject, action, impact_level, is_active FROM v2_events WHERE event_id = ?",
            (event_id,),
        ).fetchone()
        revs = event_store.db.execute(
            "SELECT * FROM v2_event_revisions WHERE event_id = ? ORDER BY rev_row_id ASC",
            (event_id,),
        ).fetchall()
        total_ev_count = event_store.db.execute(
            "SELECT COUNT(*) FROM v2_event_evidence WHERE event_id = ?",
            (event_id,),
        ).fetchone()[0]
        ack_count = event_store.db.execute(
            "SELECT COUNT(*) FROM v2_event_reminder_acks WHERE event_id = ? AND broadcast_date <= ?",
            (event_id, trade_date),
        ).fetchone()[0]

        revs_le = [r for r in revs if r["effective_received_at"] <= cutoff_utc]
        revs_gt = [r for r in revs if r["effective_received_at"] > cutoff_utc]

        confirmed_at_utc: str | None = None
        pit_note: str | None = None
        pit_impact: str | None = None
        for rv in revs_le:
            detail = json.loads(rv["detail_json"])
            if rv["new_status"] == "confirmed":
                confirmed_at_utc = rv["effective_received_at"]
            elif rv["new_status"] in ("upcoming", "rescheduled", "awaiting_verification"):
                confirmed_at_utc = None
            if isinstance(detail, dict):
                if isinstance(detail.get("note"), str) and detail["note"].strip():
                    pit_note = detail["note"].strip()
                if isinstance(detail.get("impact_level"), str) and detail["impact_level"].strip():
                    pit_impact = detail["impact_level"].strip()

        mutated_impact_after = False
        for rv in revs_gt:
            detail = json.loads(rv["detail_json"])
            if isinstance(detail, dict) and detail.get("impact_level"):
                mutated_impact_after = True
                break

        unverifiable = False
        unverifiable_reason: str | None = None
        if pit_impact is not None:
            resolved_impact = pit_impact
        elif mutated_impact_after:
            resolved_impact = "unknown"
            unverifiable = True
            unverifiable_reason = "impact_level_mutated_after_cutoff"
        else:
            resolved_impact = ev_meta["impact_level"] if ev_meta is not None else raw["impact_level"]

        eff_status = raw["effective_status"]
        if eff_status == "confirmed" and confirmed_at_utc is None:
            unverifiable = True
            unverifiable_reason = unverifiable_reason or "confirmed_timestamp_unverifiable_as_of"

        anchor_utc: str | None = None
        if eff_status == "confirmed" and confirmed_at_utc is not None:
            first_rec = raw["first_received_at"]
            anchor_utc = confirmed_at_utc if instant(confirmed_at_utc) >= instant(first_rec) else first_rec

        live_sectors = tuple(raw["impact_sectors"])
        ev_rows = list(raw["evidence"])
        if total_ev_count > len(ev_rows):
            # Re-derive sector mentions from visible evidence only, keeping intersection with live sectors
            # unless no visible text matched explicit sector metadata on initial creation.
            vis_sectors: set[str] = set()
            for er in ev_rows:
                derived, _ = resolve_impact_sectors(None, f"{er['title']} {er['summary']}", taxonomy)
                vis_sectors.update(derived)
            if vis_sectors:
                impact_sectors = tuple(sorted(set(live_sectors) & vis_sectors))
            else:
                impact_sectors = live_sectors
        else:
            impact_sectors = live_sectors

        direction, dir_source = _infer_event_direction(
            event_id=event_id,
            canonical_key=raw["canonical_key"],
            title=raw["title"],
            summary=raw["summary"],
            action=ev_meta["action"] if ev_meta is not None else None,
            point_in_time_note=pit_note,
            evidence_rows=ev_rows,
            cutoff_utc=cutoff_utc,
            annotations=annotations,
        )

        ev_refs = tuple(
            {
                "evidence_id": er["evidence_id"],
                "source_id": er["source_id"],
                "source_license": er["source_license"],
                "received_at": er["received_at"],
                "published_at": er["published_at"],
                "run_id": er["run_id"],
            }
            for er in ev_rows
        )

        events_out.append(
            PointInTimeEvent(
                event_id=event_id,
                canonical_key=raw["canonical_key"],
                title=raw["title"],
                summary=raw["summary"],
                action=ev_meta["action"] if ev_meta is not None else None,
                impact_sectors=impact_sectors,
                impact_level=resolved_impact,
                effective_date_precision=raw["effective_date_precision"],
                effective_event_date=raw["effective_event_date"],
                effective_status=eff_status,
                effective_conflict=bool(raw["effective_conflict"]),
                first_received_at=raw["first_received_at"],
                confirmed_at_utc=confirmed_at_utc,
                resonance_anchor_utc=anchor_utc,
                effective_direction=direction,
                direction_source=dir_source,
                point_in_time_note=pit_note,
                historical_state_unverifiable=unverifiable,
                unverifiable_reason=unverifiable_reason,
                reminder_ack_count_as_of=int(ack_count),
                evidence_refs=ev_refs,
            )
        )
    return tuple(events_out)


def _freeze_due_reminders(raw_due: dict[str, Any]) -> MappingProxyType[str, Any]:
    frozen: dict[str, Any] = {}
    for k, v in raw_due.items():
        if isinstance(v, list):
            frozen[k] = tuple(
                MappingProxyType(dict(item)) if isinstance(item, dict) else item
                for item in v
            )
        else:
            frozen[k] = v
    return MappingProxyType(frozen)


def _load_snapshot_from_stores(
    *,
    market_store: V2MarketStore,
    event_store: V2EventStore,
    calendar: TradingCalendar,
    trade_date: str,
    as_of_utc: str,
    run_id: str,
    taxonomy_version: str | None,
    lookback_days: int,
    macro_series: tuple[MacroSeriesInput, ...],
    annotations: list[dict[str, str]],
    contract: V2Contract,
    taxonomy: V2Taxonomy,
) -> Stage3InputSnapshot:
    _parse_iso_date(trade_date, "trade_date")
    cutoff_utc = stamp(instant(as_of_utc))
    clean_run_id = text(run_id, "run_id", 120).strip()
    tax_ver = text(taxonomy_version, "taxonomy_version", 80).strip() if taxonomy_version else taxonomy.taxonomy_version
    if tax_ver != taxonomy.taxonomy_version:
        raise Invalid("taxonomy_version_mismatch")
    if type(lookback_days) is not int or lookback_days < 1:
        raise Invalid("invalid_lookback_days")

    warnings: list[str] = []
    cal_covers = calendar.covers_date(trade_date)
    is_td = calendar.is_trading_day(trade_date)
    if not cal_covers:
        warnings.append("calendar_gap_trade_date")
        aligned_dates: tuple[str, ...] = ()
    else:
        if not is_td:
            warnings.append("trade_date_not_trading_day")
        candidates = sorted(d for d in calendar.trading_days if d <= trade_date)
        aligned_dates = tuple(candidates[-lookback_days:])

    raw_market = market_store.load_market_series(trade_date, limit=lookback_days)
    raw_bench = {
        sym: market_store.load_benchmark_series(trade_date, limit=lookback_days, symbol=sym)
        for sym in taxonomy.required_benchmarks
    }
    raw_sectors = market_store.load_sector_series(trade_date, limit=lookback_days, taxonomy_version=tax_ver)

    batch_ids: set[str] = set()
    for r in raw_market:
        batch_ids.add(r["batch_id"])
    for rows in raw_bench.values():
        for r in rows:
            batch_ids.add(r["batch_id"])
    for r in raw_sectors:
        batch_ids.add(r["batch_id"])
    licenses = _fetch_batch_licenses(market_store, batch_ids)

    market_by_date: dict[str, MarketDayRow] = {}
    for r in raw_market:
        d = r["trade_date"]
        if d in market_by_date:
            raise Invalid(f"duplicate_trade_date_in_series:market:{d}")
        market_by_date[d] = MarketDayRow(
            trade_date=d,
            market_scope=r["market_scope"],
            total_turnover_cny=_to_decimal_opt(r["total_turnover_cny"]),
            turnover_status=r["turnover_status"],
            total_volume_shares=_to_decimal_opt(r["total_volume_shares"]),
            volume_status=r["volume_status"],
            batch_id=r["batch_id"],
            source_id=r["source_id"],
            source_license=licenses.get(r["batch_id"], "unknown"),
        )

    bench_frozen: dict[str, MappingProxyType[str, BenchmarkDayRow]] = {}
    for sym, rows in raw_bench.items():
        by_date: dict[str, BenchmarkDayRow] = {}
        for r in rows:
            d = r["trade_date"]
            if d in by_date:
                raise Invalid(f"duplicate_trade_date_in_series:benchmark:{sym}:{d}")
            close_dec = _to_decimal_opt(r["close"])
            pct_dec = _to_decimal_opt(r["pct_change"])
            if close_dec is None or pct_dec is None:
                raise Invalid(f"invalid_benchmark_bar:{sym}:{d}")
            by_date[d] = BenchmarkDayRow(
                trade_date=d,
                symbol=sym,
                close=close_dec,
                prev_close=_to_decimal_opt(r["prev_close"]),
                pct_change=pct_dec,
                turnover_cny=_to_decimal_opt(r["turnover_cny"]),
                volume_shares=_to_decimal_opt(r["volume_shares"]),
                batch_id=r["batch_id"],
                source_id=r["source_id"],
                source_license=licenses.get(r["batch_id"], "unknown"),
            )
        bench_frozen[sym] = MappingProxyType(by_date)

    sector_panels_by_date: dict[str, SectorPanelDay] = {}
    for p in raw_sectors:
        d = p["trade_date"]
        if d in sector_panels_by_date:
            raise Invalid(f"duplicate_trade_date_in_series:sectors:{d}")
        sec_map: dict[str, SectorDayRow] = {}
        for s in p["sectors"]:
            code = s["sector_code"]
            if code in sec_map:
                raise Invalid(f"duplicate_sector_in_panel:{d}:{code}")
            sec_map[code] = SectorDayRow(
                trade_date=d,
                taxonomy_version=p["taxonomy_version"],
                sector_code=code,
                close=_to_decimal_opt(s["close"]),
                pct_change=_to_decimal_opt(s["pct_change"]),
                turnover_cny=_to_decimal_opt(s["turnover_cny"]),
                volume_shares=_to_decimal_opt(s["volume_shares"]),
                is_valid_for_coverage=bool(s["is_valid_for_coverage"]),
            )
        cov_dec = _to_decimal_opt(p["coverage_ratio"])
        assert cov_dec is not None
        sector_panels_by_date[d] = SectorPanelDay(
            trade_date=d,
            taxonomy_version=p["taxonomy_version"],
            batch_id=p["batch_id"],
            source_id=p["source_id"],
            source_license=licenses.get(p["batch_id"], "unknown"),
            valid_sector_count=int(p["valid_sector_count"]),
            expected_sector_count=int(p["expected_sector_count"]),
            coverage_ratio=cov_dec,
            sectors=MappingProxyType(sec_map),
        )

    raw_events = event_store.load_events_as_of(cutoff_utc, active_only=False)
    pit_events = _reconstruct_point_in_time_events(
        event_store=event_store,
        raw_events=raw_events,
        cutoff_utc=cutoff_utc,
        trade_date=trade_date,
        taxonomy=taxonomy,
        annotations=annotations,
    )
    due_res = event_store.query_due_reminders(trade_date, calendar, as_of_utc=cutoff_utc)

    return Stage3InputSnapshot(
        run_id=clean_run_id,
        trade_date=trade_date,
        as_of_utc=cutoff_utc,
        taxonomy_version=tax_ver,
        contract_version=contract.contract_version,
        market_history_note="current_active_store_snapshot_no_bitemporal_market_versions",
        calendar=calendar,
        calendar_covers_trade_date=cal_covers,
        trade_date_is_trading_day=is_td,
        aligned_trading_dates=aligned_dates,
        market_by_date=MappingProxyType(market_by_date),
        benchmarks_by_symbol=MappingProxyType(bench_frozen),
        sector_panels_by_date=MappingProxyType(sector_panels_by_date),
        events_as_of=pit_events,
        due_reminders_as_of=_freeze_due_reminders(due_res),
        macro_series=macro_series,
        snapshot_warnings=tuple(warnings),
    )


def _open_readonly_sqlite(path: str | Path) -> sqlite3.Connection:
    resolved = external_path(path)
    if not resolved.exists():
        raise Invalid(f"readonly_store_missing:{resolved}")
    return sqlite3.connect(resolved.as_uri() + "?mode=ro", uri=True)


def load_stage3_snapshot(
    *,
    market_db_path: str | Path,
    event_db_path: str | Path,
    calendar: TradingCalendar | str | Path,
    trade_date: str,
    as_of_utc: str,
    run_id: str | None = None,
    taxonomy_version: str | None = None,
    lookback_days: int = DEFAULT_LOOKBACK_DAYS,
    macro_json_path: str | Path | None = None,
    macro_series: tuple[MacroSeriesInput, ...] = (),
    event_annotations_path: str | Path | None = None,
    event_annotations: list[dict[str, str]] | None = None,
    contract: V2Contract | None = None,
    taxonomy: V2Taxonomy | None = None,
) -> Stage3InputSnapshot:
    """Strictly read-only builder aligning S1 market history, S2 point-in-time events, and calendar."""
    con = contract if contract is not None else load_v2_contract()
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    cal = calendar if isinstance(calendar, TradingCalendar) else TradingCalendar.from_json(calendar)

    if macro_json_path is not None:
        loaded_macro = load_macro_json_file(macro_json_path)
    else:
        loaded_macro = tuple(macro_series)

    if event_annotations_path is not None:
        loaded_annotations = load_event_annotations_file(event_annotations_path)
    else:
        loaded_annotations = list(event_annotations or ())

    effective_run_id = run_id or f"stage3-{trade_date}"

    m_resolved = external_path(market_db_path)
    e_resolved = external_path(event_db_path)
    if not _verify_existing_market_db(m_resolved):
        raise Invalid(f"readonly_market_store_missing:{m_resolved}")
    if not _verify_existing_event_db(e_resolved):
        raise Invalid(f"readonly_event_store_missing:{e_resolved}")

    with closing(_open_readonly_sqlite(m_resolved)) as ro_m, closing(
        _open_readonly_sqlite(e_resolved)
    ) as ro_e:
        ro_m.row_factory = sqlite3.Row
        ro_e.row_factory = sqlite3.Row

        m_store = object.__new__(V2MarketStore)
        m_store.path = m_resolved
        m_store.taxonomy = tax
        m_store.db = ro_m

        e_store = object.__new__(V2EventStore)
        e_store.path = e_resolved
        e_store.contract = con
        e_store.cooldown_days = int(con.events_and_archive["cooldown_calendar_days"])
        e_store.max_awaiting_trading_days = int(
            con.events_and_archive["awaiting_verification_max_trading_days"]
        )
        e_store.db = ro_e

        return _load_snapshot_from_stores(
            market_store=m_store,
            event_store=e_store,
            calendar=cal,
            trade_date=trade_date,
            as_of_utc=as_of_utc,
            run_id=effective_run_id,
            taxonomy_version=taxonomy_version,
            lookback_days=lookback_days,
            macro_series=loaded_macro,
            annotations=loaded_annotations,
            contract=con,
            taxonomy=tax,
        )
