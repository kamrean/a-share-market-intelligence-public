"""Offline 369 index evidence, local brief, and level-free receipt."""

from dataclasses import dataclass
from datetime import date
from decimal import Decimal, localcontext
import sqlite3

from . import store
from .data369_daily import ArchiveDiagnostic, SYMBOLS, _window, parse_archive_window
from .gate import Calendar
from .models import MARKETS, MODES, Invalid, digest, fingerprint, instant

REQUIRED_SYMBOLS = ("000001.SH", "399001.SZ", "399006.SZ")
OPTIONAL_SYMBOLS = ("KOSPI", "SP500")
COMPARISON_STATUSES = frozenset({"NOT_COMPARED", "MATCHED", "MISMATCH"})
SOURCE_ID = "data369_daily"

@dataclass(frozen=True)
class IndexDailyBar:
    symbol: str
    provider_code: str
    calendar_id: str
    session_id: str
    close: Decimal
    retrieved_at: str
    as_of: str
    run_mode: str
    payload_sha256: str
    source_id: str = SOURCE_ID
    adjustment: str = "none"
    official_comparison: str = "NOT_COMPARED"

    def __post_init__(self):
        if self.symbol not in SYMBOLS or self.provider_code != SYMBOLS[self.symbol]:
            raise Invalid("invalid_provider_symbol")
        if self.calendar_id != MARKETS[self.symbol][0]:
            raise Invalid("invalid_calendar")
        if self.adjustment != "none" or self.source_id != SOURCE_ID:
            raise Invalid("invalid_source_metadata")
        if not (isinstance(self.close, Decimal) and self.close.is_finite()
                and Decimal("1e-30") <= self.close <= Decimal("1e9") and len(self.close.as_tuple().digits) <= 48):
            raise Invalid("invalid_close")
        if self.run_mode not in MODES:
            raise Invalid("invalid_run_mode")
        if self.official_comparison not in COMPARISON_STATUSES:
            raise Invalid("invalid_official_comparison")
        if instant(self.retrieved_at) > instant(self.as_of):
            raise Invalid("retrieved_after_as_of")
        fingerprint(self.payload_sha256)

def ingest_archive_response(body, symbol, sessions, as_of, *, retrieved_at,
                            run_mode="synthetic_test", official_comparison="NOT_COMPARED"
                            ) -> tuple[ArchiveDiagnostic, tuple[IndexDailyBar, ...]]:
    diagnostic, closes = parse_archive_window(body, symbol, sessions, as_of)
    if diagnostic.status != "complete_window":
        return diagnostic, ()
    payload_sha256 = digest(body)
    return diagnostic, tuple(
        IndexDailyBar(symbol, SYMBOLS[symbol], MARKETS[symbol][0], session, closes[session],
                      retrieved_at, as_of, run_mode, payload_sha256,
                      official_comparison=official_comparison)
        for session in sessions
    )

def _close_text(close):
    # Drop insignificant zeros without rounding through the active Decimal context.
    _, coefficient, exponent = close.as_tuple()
    digits = "".join(map(str, coefficient))
    significant = digits.rstrip("0")
    exact = Decimal(f"{significant}e{exponent + len(digits) - len(significant)}")
    return format(exact, "f") if 0 <= exact.adjusted() <= 9 else str(exact)

def _utc_key(value):
    return f"{(dt := instant(value)).year:04d}-{dt.month:02d}-{dt.day:02d}T{dt.hour:02d}:{dt.minute:02d}:{dt.second:02d}.{dt.microsecond:06d}Z"

class IndexBarStore:
    def __init__(self, path):
        self.db = sqlite3.connect(store.external_path(path))
        try:
            self.db.execute("""CREATE TABLE IF NOT EXISTS index_daily_bars (
                    source_id TEXT NOT NULL, symbol TEXT NOT NULL, provider_code TEXT NOT NULL,
                    calendar_id TEXT NOT NULL, session_id TEXT NOT NULL, close_text TEXT NOT NULL,
                    adjustment TEXT NOT NULL, retrieved_at TEXT NOT NULL, retrieved_utc TEXT NOT NULL,
                    as_of TEXT NOT NULL, run_mode TEXT NOT NULL, official_comparison TEXT NOT NULL,
                    payload_sha256 TEXT NOT NULL,
                    UNIQUE(source_id, symbol, session_id, close_text, run_mode, official_comparison))""")
        except sqlite3.Error:
            self.close()
            raise

    def put_bars(self, bars):
        sql = ("INSERT INTO index_daily_bars VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?) "
               "ON CONFLICT(source_id, symbol, session_id, close_text, run_mode, official_comparison) "
               "DO UPDATE SET retrieved_at=excluded.retrieved_at, retrieved_utc=excluded.retrieved_utc, "
               "as_of=excluded.as_of, payload_sha256=excluded.payload_sha256 "
               "WHERE excluded.retrieved_utc < index_daily_bars.retrieved_utc")
        with self.db:
            self.db.executemany(sql, (
                (bar.source_id, bar.symbol, bar.provider_code, bar.calendar_id, bar.session_id, _close_text(bar.close),
                 bar.adjustment, bar.retrieved_at, _utc_key(bar.retrieved_at), bar.as_of, bar.run_mode,
                 bar.official_comparison, bar.payload_sha256) for bar in bars))

    def load_window(self, sessions, *, run_mode, as_of=None) -> tuple[IndexDailyBar, ...]:
        cutoff = _utc_key(as_of) if as_of is not None else None
        rows = self.db.execute("""SELECT symbol, provider_code, calendar_id, session_id, close_text, retrieved_at,
                   as_of, run_mode, payload_sha256, source_id, adjustment, official_comparison
            FROM index_daily_bars WHERE run_mode = ? AND session_id IN (?, ?)
            AND (? IS NULL OR retrieved_utc <= ?)
            ORDER BY symbol, session_id, close_text, official_comparison""", (run_mode, *sessions, cutoff, cutoff))
        return tuple(IndexDailyBar(*row[:4], Decimal(row[4]), *row[5:]) for row in rows)

    def close(self): self.db.close()
    def __enter__(self): return self
    def __exit__(self, *args): self.close()

def _benchmark(symbol, previous_bars, latest_bars, diagnostic):
    row = dict(symbol=symbol, previous_close=None, latest_close=None, change_points=None,
               change_pct=None, official_comparison="NOT_COMPARED")
    statuses = {bar.official_comparison for bar in previous_bars + latest_bars}
    if "MISMATCH" in statuses:
        return dict(row, status="conflicting", reason="official_comparison_mismatch", official_comparison="MISMATCH")
    previous = {bar.close for bar in previous_bars}
    latest = {bar.close for bar in latest_bars}
    if len(previous) > 1 or len(latest) > 1 or (diagnostic and diagnostic.conflicting_rows > 0):
        return dict(row, status="conflicting", reason="conflicting_market_evidence")
    if diagnostic and diagnostic.status != "complete_window":
        return dict(row, status="missing", reason=diagnostic.status)
    if not (previous or latest):
        return dict(row, status="missing", reason="missing_window")
    if not previous or not latest:
        reason = "missing_latest_close" if previous else "missing_previous_close"
        return dict(row, status="missing", reason=reason)
    previous_text, latest_text = (_close_text(next(iter(closes))) for closes in (previous, latest))
    previous_close, latest_close = Decimal(previous_text), Decimal(latest_text)
    with localcontext() as ctx:
        ctx.prec = 100
        points = latest_close - previous_close
        change_pct = ((points / previous_close) * Decimal("100")).quantize(Decimal("0.0001"))
    if statuses == {"MATCHED"}:
        row["official_comparison"] = "MATCHED"
    return dict(row, status="obtained", reason=None, previous_close=previous_text,
                latest_close=latest_text, change_points=format(points, "f"), change_pct=str(change_pct))

def evaluate_369_market(sessions, as_of, calendar, *, bars=(), diagnostics=None,
                        run_mode="synthetic_test") -> dict:
    _window("000001.SH", sessions, as_of)
    if any(date.fromisoformat(session).weekday() >= 5 for session in sessions):
        raise Invalid("non_trading_session")
    cutoff = instant(as_of)
    if type(calendar) is not Calendar:
        raise Invalid("explicit_calendar_required")
    calendar.validate()
    for exchange in ("SSE", "SZSE"):
        eligible = sorted(s.session_id for s in calendar.sessions
                          if s.calendar_id == exchange and instant(s.close_at) <= cutoff)
        if tuple(eligible[-2:]) != sessions:
            raise Invalid("nonconsecutive_sessions")
    if run_mode not in MODES:
        raise Invalid("invalid_run_mode")
    diagnostics = {} if diagnostics is None else diagnostics
    cells = {(symbol, session): [] for symbol in REQUIRED_SYMBOLS for session in sessions}
    for bar in bars:
        if bar.run_mode != run_mode:
            raise Invalid("mixed_run_mode")
        if instant(bar.retrieved_at) > cutoff:
            raise Invalid("bar_retrieved_after_as_of")
        key = (bar.symbol, bar.session_id)
        if key in cells:
            cells[key].append(bar)
    previous, latest = sessions
    benchmarks = [_benchmark(symbol, cells[symbol, previous], cells[symbol, latest], diagnostics.get(symbol))
                  for symbol in REQUIRED_SYMBOLS]
    publishable = all(row["status"] == "obtained" and row["official_comparison"] != "MISMATCH"
                      for row in benchmarks)
    return {
        "schema_version": 1, "source_id": SOURCE_ID, "run_mode": run_mode,
        "as_of": as_of, "sessions": list(sessions), "market_status": "PASS" if publishable else "BLOCK",
        "gate_status": "DEGRADED" if publishable else "BLOCK", "publishable": publishable, "live_verified": False,
        "reasons": sorted({row["reason"] for row in benchmarks if row["reason"] is not None}),
        "benchmarks": benchmarks,
        "optional_context": {symbol: {"status": "DEGRADED", "availability": "unavailable"}
                             for symbol in OPTIONAL_SYMBOLS},
        "flow_context": {"status": "unavailable", "value": None, "unit": None, "reason": "not_integrated"},
    }

def render_369_daily_brief(assessment, *, news_items=(), sector_notes=()) -> dict:
    benchmarks = assessment.get("benchmarks", ())
    if any(row.get("official_comparison") == "MISMATCH" for row in benchmarks):
        raise Invalid("publication_blocked:official_comparison_mismatch")
    if assessment.get("market_status") != "PASS":
        raise Invalid("publication_blocked:" + ",".join(assessment.get("reasons", ())))
    if [row.get("symbol") for row in benchmarks] != list(REQUIRED_SYMBOLS) or any(
        row.get("status") != "obtained" or any(row.get(k) is None for k in ("previous_close", "latest_close", "change_points", "change_pct"))
        for row in benchmarks):
        raise Invalid("publication_blocked:incomplete_required_benchmarks")
    previous, latest = assessment["sessions"]
    news = [f"- {item}" for item in news_items] or ["No sourced news or upcoming events in this brief."]
    market = ["2. Indices and available flow/turnover context"]
    for row in benchmarks:
        comparison = row["official_comparison"]
        disclosure = "; provider archive close, not compared against official exchange publisher" if comparison == "NOT_COMPARED" else ""
        market.append(f"- {row['symbol']} {previous} -> {latest}: previous_close={row['previous_close']}, "
                      f"latest_close={row['latest_close']}, change_points={row['change_points']}, "
                      f"change_pct={row['change_pct']}%, status=obtained, official_comparison={comparison}{disclosure}")
    market.extend(("Flow: unavailable (not_integrated; never zero-filled)",
                   "Optional context: KOSPI unavailable (DEGRADED); SP500 unavailable (DEGRADED)"))
    sectors = [f"- {note}" for note in sector_notes] or ["Sector and constituent analysis is unconfigured."]
    parts = ["\n".join(["1. Sourced news and upcoming events", *news]), "\n".join(market),
             "\n".join(["3. Sectors, impact hypotheses, counterarguments, and invalidation conditions", *sectors])]
    return {"parts": parts, "text": "\n\n".join(parts), "report_id": digest(parts)}

def sanitize_market_receipt(assessment) -> dict:
    keys = ("schema_version", "source_id", "run_mode", "as_of", "sessions", "market_status", "gate_status",
            "publishable", "reasons", "optional_context", "flow_context")
    benchmarks = assessment["benchmarks"]
    return {
        **{key: assessment[key] for key in keys},
        "obtained_cells": 2 * sum(row["status"] == "obtained" for row in benchmarks),
        "missing_benchmarks": [row["symbol"] for row in benchmarks if row["status"] == "missing"],
        "conflicting_benchmarks": [row["symbol"] for row in benchmarks if row["status"] == "conflicting"],
        "benchmarks": [{key: row[key] for key in ("symbol", "status", "official_comparison", "reason")}
                       for row in benchmarks],
    }
