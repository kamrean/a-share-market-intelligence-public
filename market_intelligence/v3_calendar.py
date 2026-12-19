"""Official 2026-2027 China A-share statutory trading calendar and session helpers for V3."""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path
from types import MappingProxyType
from typing import Any

from .models import Invalid, instant, stamp, text
from .v2_event_store import TradingCalendar
from .v3_contracts import load_v3_extension_contract
from .v3_transport import atomic_write_json, normalize_utc_key

CALENDAR_START_DATE = "2026-01-01"
CALENDAR_END_DATE = "2027-12-31"

# Official China State Council / SSE & SZSE statutory weekday closures across 2026-2027.
# Adjusted work weekends (调休上班周末) remain non-trading days on A-share exchanges.
STATUTORY_WEEKDAY_HOLIDAYS: MappingProxyType[str, str] = MappingProxyType(
    {
        # 2026
        "2026-01-01": "元旦",
        "2026-01-02": "元旦",
        "2026-02-16": "春节",
        "2026-02-17": "春节",
        "2026-02-18": "春节",
        "2026-02-19": "春节",
        "2026-02-20": "春节",
        "2026-02-23": "春节",
        "2026-04-06": "清明节",
        "2026-05-01": "劳动节",
        "2026-05-04": "劳动节",
        "2026-05-05": "劳动节",
        "2026-06-19": "端午节",
        "2026-09-25": "中秋节",
        "2026-10-01": "国庆节",
        "2026-10-02": "国庆节",
        "2026-10-05": "国庆节",
        "2026-10-06": "国庆节",
        "2026-10-07": "国庆节",
        # 2027
        "2027-01-01": "元旦",
        "2027-02-05": "春节",
        "2027-02-08": "春节",
        "2027-02-09": "春节",
        "2027-02-10": "春节",
        "2027-02-11": "春节",
        "2027-02-12": "春节",
        "2027-04-05": "清明节",
        "2027-05-03": "劳动节",
        "2027-05-04": "劳动节",
        "2027-05-05": "劳动节",
        "2027-06-09": "端午节",
        "2027-06-10": "端午节",
        "2027-06-11": "端午节",
        "2027-09-15": "中秋节",
        "2027-09-16": "中秋节",
        "2027-09-17": "中秋节",
        "2027-10-01": "国庆节",
        "2027-10-04": "国庆节",
        "2027-10-05": "国庆节",
        "2027-10-06": "国庆节",
        "2027-10-07": "国庆节",
    }
)

# Statutory adjusted work weekends when China offices work, explicitly documented as non-trading on exchanges.
ADJUSTED_WORKDAY_WEEKENDS: MappingProxyType[str, str] = MappingProxyType(
    {
        "2026-01-04": "元旦调休(交易所休市)",
        "2026-02-14": "春节调休(交易所休市)",
        "2026-02-28": "春节调休(交易所休市)",
        "2026-05-09": "劳动节调休(交易所休市)",
        "2026-09-20": "国庆调休(交易所休市)",
        "2026-10-10": "国庆调休(交易所休市)",
        "2027-02-14": "春节调休(交易所休市)",
        "2027-09-18": "中秋调休(交易所休市)",
        "2027-09-26": "国庆调休(交易所休市)",
    }
)


def _parse_iso_date(day: str, label: str = "date") -> date:
    if type(day) is not str or len(day) != 10:
        raise Invalid(f"invalid_{label}")
    try:
        parsed = date.fromisoformat(day)
    except ValueError as exc:
        raise Invalid(f"invalid_{label}") from exc
    if parsed.isoformat() != day:
        raise Invalid(f"invalid_{label}")
    return parsed


def default_v3_calendar_days(
    start_date: str = CALENDAR_START_DATE,
    end_date: str = CALENDAR_END_DATE,
) -> list[str]:
    """Generate sorted A-share exchange trading days across [start_date, end_date]."""
    sd = _parse_iso_date(start_date, "calendar_start_date")
    ed = _parse_iso_date(end_date, "calendar_end_date")
    if sd > ed:
        raise Invalid("calendar_start_after_end")
    cur = sd
    out: list[str] = []
    while cur <= ed:
        iso = cur.isoformat()
        if cur.weekday() < 5 and iso not in STATUTORY_WEEKDAY_HOLIDAYS:
            out.append(iso)
        cur += timedelta(days=1)
    return out


def build_builtin_v3_calendar() -> TradingCalendar:
    """Build the contract-checked built-in 2026-2027 V3 TradingCalendar."""
    ext = load_v3_extension_contract()
    start = str(ext.data_sources["calendar_coverage_start"])
    end = str(ext.data_sources["calendar_coverage_end"])
    days = default_v3_calendar_days(start, end)
    cal = TradingCalendar(start_date=start, end_date=end, trading_days=frozenset(days))
    if not cal.covers_range(CALENDAR_START_DATE, CALENDAR_END_DATE):
        raise Invalid("v3_calendar_contract_coverage_mismatch")
    return cal


def export_v3_calendar_json(path: str | Path, *, calendar: TradingCalendar | None = None) -> Path:
    """Atomically write an explicit V3 external calendar.json file."""
    cal = calendar if calendar is not None else build_builtin_v3_calendar()
    payload: dict[str, Any] = {
        "schema_version": 1,
        "exchange": "SSE_SZSE",
        "start_date": cal.start_date,
        "end_date": cal.end_date,
        "trading_days": sorted(cal.trading_days),
        "statutory_weekday_holidays": dict(sorted(STATUTORY_WEEKDAY_HOLIDAYS.items())),
        "adjusted_workday_weekends_closed": dict(sorted(ADJUSTED_WORKDAY_WEEKENDS.items())),
    }
    return atomic_write_json(path, payload)


def load_v3_calendar(path: str | Path | None = None) -> TradingCalendar:
    """Load and validate an explicit calendar.json (must cover V3 bounds cleanly without holidays/weekends)."""
    if path is None:
        return build_builtin_v3_calendar()
    cal = TradingCalendar.from_json(path)
    if not cal.covers_range(CALENDAR_START_DATE, CALENDAR_END_DATE):
        raise Invalid("calendar_missing_v3_2026_2027_coverage")
    in_bounds_days: set[str] = set()
    for day_str in sorted(cal.trading_days):
        if date.fromisoformat(day_str).weekday() >= 5:
            raise Invalid(f"calendar_contains_weekend:{day_str}")
        if day_str in STATUTORY_WEEKDAY_HOLIDAYS:
            raise Invalid(f"calendar_contains_statutory_holiday:{day_str}")
        if CALENDAR_START_DATE <= day_str <= CALENDAR_END_DATE:
            in_bounds_days.add(day_str)
    if len(in_bounds_days) < 400:
        raise Invalid("calendar_insufficient_trading_days_2026_2027")
    expected_days = frozenset(default_v3_calendar_days(CALENDAR_START_DATE, CALENDAR_END_DATE))
    missing = sorted(expected_days - in_bounds_days)
    if missing:
        raise Invalid(f"calendar_missing_trading_days:{missing[0]}")
    return cal


def holiday_name(day: str) -> str | None:
    """Return statutory closure label if day is a weekday holiday or adjusted weekend closure."""
    _parse_iso_date(day)
    if day in STATUTORY_WEEKDAY_HOLIDAYS:
        return STATUTORY_WEEKDAY_HOLIDAYS[day]
    if day in ADJUSTED_WORKDAY_WEEKENDS:
        return ADJUSTED_WORKDAY_WEEKENDS[day]
    d = date.fromisoformat(day)
    if d.weekday() >= 5:
        return "周末休市"
    return None


def prev_trading_day(cal: TradingCalendar, target_date: str) -> str:
    """Return strictly prior trading day within calendar bounds, failing on any gap."""
    _parse_iso_date(target_date, "target_date")
    prev_day, gap = cal.last_trading_day_before(target_date)
    if gap or prev_day is None:
        raise Invalid(f"calendar_gap_before:{target_date}")
    return prev_day


def next_trading_day(cal: TradingCalendar, target_date: str) -> str:
    """Return strictly next trading day within calendar bounds, failing on any gap."""
    _parse_iso_date(target_date, "target_date")
    if not cal.covers_date(target_date):
        raise Invalid(f"calendar_out_of_bounds:{target_date}")
    future = sorted(d for d in cal.trading_days if d > target_date)
    if not future:
        raise Invalid(f"calendar_gap_after:{target_date}")
    return future[0]


def trading_days_window_ending(cal: TradingCalendar, end_date: str, count: int) -> tuple[str, ...]:
    """Return up to `count` consecutive calendar trading days ending on (and including) `end_date`."""
    _parse_iso_date(end_date, "end_date")
    if type(count) is not int or count < 1:
        raise Invalid("invalid_window_count")
    if not cal.is_trading_day(end_date):
        raise Invalid(f"not_a_trading_day:{end_date}")
    eligible = sorted(d for d in cal.trading_days if d <= end_date)
    if len(eligible) < count:
        raise Invalid(f"insufficient_calendar_days_before:{end_date}")
    return tuple(eligible[-count:])


def session_open_utc(trade_date: str) -> str:
    """Return 09:30:00+08:00 exchange open in normalized Z format."""
    _parse_iso_date(trade_date, "trade_date")
    return normalize_utc_key(f"{trade_date}T09:30:00+08:00")


def session_close_utc(trade_date: str) -> str:
    """Return 15:00:00+08:00 exchange close in normalized Z format."""
    _parse_iso_date(trade_date, "trade_date")
    return normalize_utc_key(f"{trade_date}T15:00:00+08:00")
