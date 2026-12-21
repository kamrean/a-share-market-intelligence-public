"""256 MiB WAL SQLite store with dual-layer batch point-in-time reconstruction for V3 Stage 1."""

from __future__ import annotations

from contextlib import closing
from datetime import date, time as dt_time
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
from typing import Any, Mapping, Sequence
import uuid

from .models import Invalid, canonical, digest, instant, stamp, text, utc_now
from .store import external_path
from .v2_contracts import V2Taxonomy, load_v2_contract, load_v2_taxonomy
from .v2_event_ingest import SHANGHAI_TZ
from .v2_market_ingest import decimal_to_str
from .v3_calendar import build_builtin_v3_calendar
from .v3_contracts import V3ExtensionContract, load_v3_extension_contract
from .v3_transport import normalize_utc_key

_REQUIRED_BENCHMARK_SYMBOLS = frozenset({"000001.SH", "399001.SZ", "399006.SZ"})

APPLICATION_ID = 0x56334D31  # "V3M1"
SCHEMA_VERSION = 1
PAGE_SIZE = 4096
MAX_PAGE_COUNT = 65536
DATABASE_LIMIT = 268435456  # 256 MiB

ALLOWED_RECORD_KINDS = frozenset({"formal", "shadow", "replay", "drill"})
ALLOWED_ORIGIN_KINDS = frozenset({"live_capture", "historical_backfill", "revision"})
ALLOWED_BATCH_DOMAINS = frozenset(
    {"core_daily", "ohlc_extended", "valuation", "constituents", "flow", "macro"}
)
ALLOWED_DISCLOSURE_TAGS = frozenset({"exchange_official", "proxy_estimate", "missing"})

_TAXONOMY_HISTORY_START = "2021-01-01"

SCHEMA = f"""
CREATE TABLE v3_market_batches (
    batch_id TEXT PRIMARY KEY,
    run_id TEXT UNIQUE NOT NULL,
    record_kind TEXT NOT NULL,
    origin_kind TEXT NOT NULL,
    domain TEXT NOT NULL,
    provider_id TEXT NOT NULL,
    source_id TEXT NOT NULL,
    source_license TEXT NOT NULL,
    input_format TEXT NOT NULL,
    requested_date TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    received_at TEXT NOT NULL,
    received_at_utc TEXT NOT NULL,
    taxonomy_version TEXT NOT NULL,
    valid_sector_count INTEGER NOT NULL,
    expected_sector_count INTEGER NOT NULL,
    coverage_ratio TEXT NOT NULL,
    status TEXT NOT NULL,
    is_active INTEGER NOT NULL,
    supersedes_batch_id TEXT,
    backfill_with_current_constituents INTEGER NOT NULL,
    batch_digest TEXT NOT NULL,
    lineage_json TEXT NOT NULL,
    created_at_utc TEXT NOT NULL
);
CREATE INDEX idx_v3_mb_lookup
    ON v3_market_batches(record_kind, trade_date, domain, status, received_at_utc);
CREATE INDEX idx_v3_mb_idem
    ON v3_market_batches(record_kind, origin_kind, domain, trade_date, source_id, batch_digest, status);

CREATE TABLE v3_market_daily (
    batch_id TEXT PRIMARY KEY REFERENCES v3_market_batches(batch_id),
    trade_date TEXT NOT NULL,
    market_scope TEXT NOT NULL,
    total_turnover_cny TEXT,
    raw_turnover_unit TEXT,
    total_volume_shares TEXT,
    raw_volume_unit TEXT,
    turnover_status TEXT NOT NULL,
    volume_status TEXT NOT NULL
);

CREATE TABLE v3_benchmark_daily (
    batch_id TEXT NOT NULL REFERENCES v3_market_batches(batch_id),
    trade_date TEXT NOT NULL,
    symbol TEXT NOT NULL,
    open TEXT,
    high TEXT,
    low TEXT,
    close TEXT NOT NULL,
    prev_close TEXT,
    pct_change TEXT,
    turnover_cny TEXT,
    volume_shares TEXT,
    ohlc_status TEXT NOT NULL,
    PRIMARY KEY (batch_id, symbol)
);
CREATE INDEX idx_v3_bench_sym_date ON v3_benchmark_daily(symbol, trade_date);

CREATE TABLE v3_sector_daily (
    batch_id TEXT NOT NULL REFERENCES v3_market_batches(batch_id),
    trade_date TEXT NOT NULL,
    taxonomy_version TEXT NOT NULL,
    sector_code TEXT NOT NULL,
    open TEXT,
    high TEXT,
    low TEXT,
    close TEXT,
    prev_close TEXT,
    pct_change TEXT,
    turnover_cny TEXT,
    volume_shares TEXT,
    pe_ttm TEXT,
    pb TEXT,
    ohlc_status TEXT NOT NULL,
    valuation_status TEXT NOT NULL,
    is_valid_for_coverage INTEGER NOT NULL,
    missing_reason_code TEXT,
    PRIMARY KEY (batch_id, sector_code)
);
CREATE INDEX idx_v3_sector_tax_date ON v3_sector_daily(taxonomy_version, trade_date, sector_code);

CREATE TABLE v3_sector_constituents (
    batch_id TEXT NOT NULL REFERENCES v3_market_batches(batch_id),
    trade_date TEXT NOT NULL,
    taxonomy_version TEXT NOT NULL,
    sector_code TEXT NOT NULL,
    ts_code TEXT NOT NULL,
    stock_name TEXT NOT NULL,
    effective_from TEXT NOT NULL,
    effective_to TEXT,
    close TEXT,
    prev_close TEXT,
    pct_change TEXT,
    turnover_cny TEXT,
    float_mv_cny TEXT,
    is_st INTEGER NOT NULL,
    is_suspended INTEGER NOT NULL,
    PRIMARY KEY (batch_id, sector_code, ts_code)
);
CREATE INDEX idx_v3_const_lookup ON v3_sector_constituents(trade_date, sector_code, ts_code);

CREATE TABLE v3_market_flow_daily (
    batch_id TEXT NOT NULL REFERENCES v3_market_batches(batch_id),
    trade_date TEXT NOT NULL,
    flow_kind TEXT NOT NULL,
    disclosure_tag TEXT NOT NULL,
    value_cny TEXT,
    raw_unit TEXT,
    status TEXT NOT NULL,
    missing_reason_code TEXT,
    PRIMARY KEY (batch_id, flow_kind)
);

CREATE TABLE v3_macro_observations (
    obs_id TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL REFERENCES v3_market_batches(batch_id),
    record_kind TEXT NOT NULL,
    origin_kind TEXT NOT NULL,
    series_id TEXT NOT NULL,
    region TEXT NOT NULL,
    period_key TEXT NOT NULL,
    observation_date TEXT NOT NULL,
    value TEXT NOT NULL,
    unit TEXT NOT NULL,
    released_at TEXT NOT NULL,
    released_at_utc TEXT NOT NULL,
    received_at TEXT NOT NULL,
    received_at_utc TEXT NOT NULL,
    source_id TEXT NOT NULL,
    source_license TEXT NOT NULL,
    UNIQUE(record_kind, origin_kind, series_id, period_key, released_at_utc, received_at_utc, source_id)
);
CREATE INDEX idx_v3_macro_asof ON v3_macro_observations(record_kind, series_id, released_at_utc, received_at_utc);

CREATE TABLE v3_market_audit_log (
    audit_id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id TEXT NOT NULL REFERENCES v3_market_batches(batch_id),
    record_kind TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    event_type TEXT NOT NULL,
    detail_json TEXT NOT NULL,
    recorded_at_utc TEXT NOT NULL
);
CREATE INDEX idx_v3_maudit_date ON v3_market_audit_log(record_kind, trade_date);

PRAGMA user_version={SCHEMA_VERSION};
PRAGMA application_id={APPLICATION_ID};
"""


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


def _opt_decimal_str(val: Any, label: str) -> str | None:
    if val is None or (type(val) is str and not val.strip()):
        return None
    if isinstance(val, bool):
        raise Invalid(f"invalid_{label}")
    try:
        dec = val if isinstance(val, Decimal) else Decimal(str(val).strip())
    except Exception as exc:
        raise Invalid(f"invalid_{label}") from exc
    if not dec.is_finite():
        raise Invalid(f"nonfinite_{label}")
    return decimal_to_str(dec)


def _opt_str(val: Any, label: str, max_len: int) -> str | None:
    if val is None:
        return None
    if type(val) is not str:
        raise Invalid(f"invalid_{label}_must_be_str")
    cleaned = val.strip()
    if not cleaned:
        return None
    return text(cleaned, label, max_len).strip()


def _prepare_sector_row(s_row: Mapping[str, Any]) -> tuple[dict[str, Any], bool]:
    s_open = _opt_decimal_str(s_row.get("open"), "sector_open")
    s_high = _opt_decimal_str(s_row.get("high"), "sector_high")
    s_low = _opt_decimal_str(s_row.get("low"), "sector_low")
    s_close = _opt_decimal_str(s_row.get("close"), "sector_close")
    s_prev = _opt_decimal_str(s_row.get("prev_close"), "sector_prev_close")
    s_pct = _opt_decimal_str(s_row.get("pct_change"), "sector_pct_change")
    s_turn = _opt_decimal_str(s_row.get("turnover_cny"), "sector_turnover_cny")
    s_vol = _opt_decimal_str(s_row.get("volume_shares"), "sector_volume_shares")
    s_pe = _opt_decimal_str(s_row.get("pe_ttm"), "sector_pe_ttm")
    s_pb = _opt_decimal_str(s_row.get("pb"), "sector_pb")

    has_core_metrics = (
        s_close is not None
        and Decimal(s_close) > 0
        and s_pct is not None
        and s_turn is not None
        and Decimal(s_turn) > 0
    )
    raw_valid = s_row.get("is_valid_for_coverage", True)
    if type(raw_valid) is not bool:
        raise Invalid("invalid_is_valid_for_coverage_must_be_bool")
    requested_valid = raw_valid
    effective_valid = requested_valid and has_core_metrics
    ohlc_opt = _opt_str(s_row.get("ohlc_status"), "sector_ohlc_status", 32)
    ohlc_st = ohlc_opt or (
        "obtained"
        if (s_open is not None and s_high is not None and s_low is not None and s_close is not None)
        else "missing_ohlc"
    )
    val_opt = _opt_str(s_row.get("valuation_status"), "sector_valuation_status", 64)
    val_st = val_opt or ("obtained" if (s_pe is not None or s_pb is not None) else "insufficient_valuation_history")
    mrc_opt = _opt_str(s_row.get("missing_reason_code"), "sector_missing_reason_code", 64)
    missing_reason = None if effective_valid else (mrc_opt or "incomplete_sector_metrics")
    return {
        "sector_code": text(s_row.get("sector_code"), "sector_code", 64).strip(),
        "open": s_open,
        "high": s_high,
        "low": s_low,
        "close": s_close,
        "prev_close": s_prev,
        "pct_change": s_pct,
        "turnover_cny": s_turn,
        "volume_shares": s_vol,
        "pe_ttm": s_pe,
        "pb": s_pb,
        "ohlc_status": ohlc_st,
        "valuation_status": val_st,
        "is_valid_for_coverage": 1 if effective_valid else 0,
        "missing_reason_code": missing_reason,
    }, effective_valid


def _ohlc_is_consistent(open_s: str | None, high_s: str | None, low_s: str | None, close_s: str | None) -> bool:
    if open_s is None or high_s is None or low_s is None or close_s is None:
        return True
    try:
        o, h, l, c = Decimal(open_s), Decimal(high_s), Decimal(low_s), Decimal(close_s)
    except Exception:
        return False
    return l <= h and l <= o <= h and l <= c <= h


def _schema_signature(conn: sqlite3.Connection) -> list[tuple[Any, ...]]:
    return [
        tuple(r)
        for r in conn.execute(
            "SELECT type,name,tbl_name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name"
        ).fetchall()
    ]


def _sidecar_bytes(path: Path) -> int:
    sidecars = [Path(str(path) + suffix) for suffix in ("-journal", "-wal", "-shm")]
    return sum(p.stat().st_size for p in (path, *sidecars) if p.exists())


def _readonly_sqlite_uri(path: Path) -> str:
    """Use immutable=1 when no active WAL/SHM exists so read-only opens never create sidecar files."""
    wal = Path(str(path) + "-wal")
    shm = Path(str(path) + "-shm")
    if wal.exists() or shm.exists():
        return path.as_uri() + "?mode=ro"
    return path.as_uri() + "?mode=ro&immutable=1"


def _verify_connection_schema(conn: sqlite3.Connection) -> None:
    if (
        conn.execute("PRAGMA user_version").fetchone()[0] != SCHEMA_VERSION
        or conn.execute("PRAGMA application_id").fetchone()[0] != APPLICATION_ID
    ):
        raise Invalid("unrelated_or_unsupported_v3_market_db")
    with closing(sqlite3.connect(":memory:")) as ref:
        ref.executescript(SCHEMA)
        if _schema_signature(conn) != _schema_signature(ref):
            raise Invalid("existing_v3_market_store_schema_mismatch")
    if conn.execute("PRAGMA quick_check").fetchone()[0] != "ok":
        raise Invalid("existing_v3_market_store_integrity_failure")


def _verify_existing_db(path: Path) -> bool:
    if not path.exists() or path.stat().st_size == 0:
        return False
    if _sidecar_bytes(path) > DATABASE_LIMIT:
        raise Invalid("v3_market_store_size_limit")
    try:
        with closing(sqlite3.connect(_readonly_sqlite_uri(path), uri=True)) as existing:
            _verify_connection_schema(existing)
    except sqlite3.Error as exc:
        raise Invalid("existing_v3_market_db_unreadable") from exc
    return True


def _origin_rank(origin_kind: str) -> int:
    if origin_kind == "revision":
        return 3
    if origin_kind == "live_capture":
        return 2
    if origin_kind == "historical_backfill":
        return 1
    return 0


class V3MarketStore:
    """Persistent 256 MiB WAL SQLite store for V3 multi-dimensional point-in-time market data."""

    def __init__(
        self,
        path: str | Path,
        *,
        taxonomy: V2Taxonomy | None = None,
        contract: V3ExtensionContract | None = None,
        clock=None,
        read_only: bool = False,
    ):
        if type(read_only) is not bool:
            raise Invalid("read_only_must_be_bool")
        self.read_only = read_only
        self.path = external_path(path)
        if not read_only:
            self.path.parent.mkdir(parents=True, exist_ok=True)
        elif not self.path.exists() or self.path.stat().st_size == 0:
            raise Invalid(f"v3_market_store_missing_readonly:{self.path}")
        if self.path.exists() and _sidecar_bytes(self.path) > DATABASE_LIMIT:
            raise Invalid("v3_market_store_size_limit")
        exists = True if read_only else _verify_existing_db(self.path)
        self.taxonomy = taxonomy if taxonomy is not None else load_v2_taxonomy()
        self.contract = contract if contract is not None else load_v3_extension_contract()
        self.calendar = build_builtin_v3_calendar()
        self.clock = clock or utc_now
        if read_only:
            try:
                self.db = sqlite3.connect(_readonly_sqlite_uri(self.path), uri=True, timeout=5, isolation_level=None)
                self.db.row_factory = sqlite3.Row
                self.db.execute("PRAGMA foreign_keys=ON")
                self.db.execute("PRAGMA query_only=ON")
                if self.db.execute("PRAGMA page_size").fetchone()[0] != PAGE_SIZE:
                    raise Invalid("unsupported_sqlite_page_size")
                _verify_connection_schema(self.db)
            except Invalid:
                if hasattr(self, "db"):
                    self.close()
                raise
            except sqlite3.Error as exc:
                if hasattr(self, "db"):
                    self.close()
                raise Invalid("existing_v3_market_db_unreadable") from exc
        else:
            self.db = sqlite3.connect(self.path, timeout=5, isolation_level=None)
            self.db.row_factory = sqlite3.Row
            self.db.execute("PRAGMA foreign_keys=ON")
            self.db.execute("PRAGMA synchronous=FULL")
            if self.db.execute("PRAGMA page_size").fetchone()[0] != PAGE_SIZE:
                self.close()
                raise Invalid("unsupported_sqlite_page_size")
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.execute(f"PRAGMA max_page_count={MAX_PAGE_COUNT}")
            if not exists:
                self.db.executescript(SCHEMA)

    @classmethod
    def open_readonly(
        cls,
        path: str | Path,
        *,
        taxonomy: V2Taxonomy | None = None,
        contract: V3ExtensionContract | None = None,
        clock=None,
    ) -> V3MarketStore:
        """Open an existing V3MarketStore strictly read-only without creating dirs or mutating WAL."""
        return cls(
            path,
            taxonomy=taxonomy,
            contract=contract,
            clock=clock,
            read_only=True,
        )

    def _is_valid_trading_day(self, td: str) -> bool:
        d = date.fromisoformat(td)
        if d.weekday() >= 5:
            return False
        if "2026-01-01" <= td <= "2027-12-31":
            return self.calendar.is_trading_day(td)
        return True

    def close(self) -> None:
        self.db.close()

    def __enter__(self) -> V3MarketStore:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def storage_stats(self) -> dict[str, Any]:
        """Return current size, 256 MiB ceiling utilization, and per-table row counts."""
        total_bytes = _sidecar_bytes(self.path)
        page_count = int(self.db.execute("PRAGMA page_count").fetchone()[0])
        counts = {
            tbl: int(self.db.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0])
            for tbl in (
                "v3_market_batches",
                "v3_market_daily",
                "v3_benchmark_daily",
                "v3_sector_daily",
                "v3_sector_constituents",
                "v3_market_flow_daily",
                "v3_macro_observations",
            )
        }
        return {
            "path": str(self.path),
            "total_bytes": total_bytes,
            "max_db_bytes": DATABASE_LIMIT,
            "page_count": page_count,
            "max_page_count": MAX_PAGE_COUNT,
            "utilization_ratio": round(total_bytes / DATABASE_LIMIT, 6),
            "row_counts": counts,
        }

    def _assert_capacity(self) -> None:
        sidecar = _sidecar_bytes(self.path)
        page_bytes = int(self.db.execute("PRAGMA page_count").fetchone()[0]) * PAGE_SIZE
        if sidecar >= DATABASE_LIMIT or page_bytes >= DATABASE_LIMIT:
            raise Invalid("v3_market_store_capacity_exceeded")

    def _insert_audit(
        self,
        *,
        batch_id: str,
        record_kind: str,
        trade_date: str,
        event_type: str,
        detail: Mapping[str, Any],
        recorded_at_utc: str,
    ) -> None:
        if self.read_only:
            raise Invalid("v3_market_store_read_only")
        self.db.execute(
            """
            INSERT INTO v3_market_audit_log (
                batch_id, record_kind, trade_date, event_type, detail_json, recorded_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                batch_id,
                record_kind,
                trade_date,
                event_type,
                json.dumps(detail, ensure_ascii=False, sort_keys=True),
                recorded_at_utc,
            ),
        )

    def ingest_domain_batch(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        """Atomically persist one V3 domain batch with origin_kind, lineage, and anti-leakage checks."""
        if self.read_only:
            raise Invalid("v3_market_store_read_only")
        self._assert_capacity()
        raw_rk = payload.get("record_kind", "formal")
        if type(raw_rk) is not str or raw_rk != raw_rk.strip() or raw_rk not in ALLOWED_RECORD_KINDS:
            raise Invalid(f"invalid_record_kind:{raw_rk}")
        record_kind = raw_rk
        raw_ok = payload.get("origin_kind", "live_capture")
        if type(raw_ok) is not str or raw_ok != raw_ok.strip() or raw_ok not in ALLOWED_ORIGIN_KINDS:
            raise Invalid(f"invalid_origin_kind:{raw_ok}")
        origin_kind = raw_ok
        domain = str(payload.get("domain", "core_daily")).strip()
        if domain not in ALLOWED_BATCH_DOMAINS:
            raise Invalid(f"invalid_batch_domain:{domain}")
        if payload.get("backfill_with_current_constituents", False) is not False:
            raise Invalid("forbid_current_constituent_backfill")

        run_id = text(payload.get("run_id"), "run_id", 120).strip()
        provider_id = text(payload.get("provider_id"), "provider_id", 80).strip()
        source_id = text(payload.get("source_id"), "source_id", 80).strip()
        source_license = text(payload.get("source_license"), "source_license", 120).strip()
        input_format = text(payload.get("input_format", "json"), "input_format", 40).strip()
        trade_date = _parse_iso_date(payload.get("trade_date"), "trade_date")
        requested_date = _parse_iso_date(payload.get("requested_date", trade_date), "requested_date")
        received_raw = text(payload.get("received_at"), "received_at", 64).strip()
        received_utc = normalize_utc_key(received_raw)
        if origin_kind == "live_capture" and record_kind == "formal":
            if domain != "macro" and not self._is_valid_trading_day(trade_date):
                raise Invalid(f"non_trading_day_live_capture_forbidden:{trade_date}")
            rec_sh = instant(received_utc).astimezone(SHANGHAI_TZ)
            sh_day = rec_sh.date().isoformat()
            if trade_date > sh_day:
                raise Invalid(f"live_capture_future_trade_date_forbidden:{trade_date}:{sh_day}")
            if domain in ("core_daily", "ohlc_extended", "valuation", "constituents"):
                if trade_date < sh_day:
                    raise Invalid(f"live_capture_past_trade_date_must_use_backfill:{trade_date}:{sh_day}")
                if rec_sh.time() < dt_time(15, 0, 0):
                    raise Invalid(f"live_capture_before_market_close_forbidden:{rec_sh.time().isoformat()}")
            elif domain == "flow":
                if trade_date == sh_day and rec_sh.time() < dt_time(15, 0, 0):
                    raise Invalid(f"live_capture_before_market_close_forbidden:{rec_sh.time().isoformat()}")
        tax_version = text(
            payload.get("taxonomy_version", self.taxonomy.taxonomy_version),
            "taxonomy_version",
            64,
        ).strip()
        if tax_version != self.taxonomy.taxonomy_version:
            raise Invalid(f"taxonomy_version_mismatch:{tax_version}")

        lineage = payload.get("lineage") or {}
        if not isinstance(lineage, Mapping):
            raise Invalid("invalid_lineage_mapping")

        market_summary = payload.get("market_summary")
        if market_summary is not None and not isinstance(market_summary, Mapping):
            raise Invalid("invalid_market_summary_mapping")
        if isinstance(market_summary, Mapping):
            if market_summary.get("trade_date") is not None:
                if _parse_iso_date(market_summary.get("trade_date"), "market_summary_trade_date") != trade_date:
                    raise Invalid("row_trade_date_mismatch_with_batch:market_summary")
            if market_summary.get("record_kind") is not None:
                if type(market_summary["record_kind"]) is not str or market_summary["record_kind"].strip() != record_kind:
                    raise Invalid("row_record_kind_mismatch:market_summary")
            if market_summary.get("origin_kind") is not None:
                if type(market_summary["origin_kind"]) is not str or market_summary["origin_kind"].strip() != origin_kind:
                    raise Invalid("row_origin_kind_mismatch:market_summary")
            if market_summary.get("received_at") is not None:
                ms_rec = normalize_utc_key(text(market_summary["received_at"], "market_summary_received_at", 64).strip())
                if ms_rec > received_utc:
                    raise Invalid("row_received_at_after_batch:market_summary")
                if origin_kind == "live_capture" and record_kind == "formal":
                    ms_sh = instant(ms_rec).astimezone(SHANGHAI_TZ)
                    ms_day = ms_sh.date().isoformat()
                    if domain in ("core_daily", "ohlc_extended", "valuation", "constituents"):
                        if ms_day != trade_date or ms_sh.time() < dt_time(15, 0, 0):
                            raise Invalid("row_received_at_before_market_close_or_date_mismatch:market_summary")
                    elif domain == "flow":
                        if ms_day < trade_date or (ms_day == trade_date and ms_sh.time() < dt_time(15, 0, 0)):
                            raise Invalid("row_received_at_before_market_close_or_date_mismatch:market_summary")
            _ = text(market_summary.get("market_scope", "SSE_SZSE"), "market_scope", 32)
            _ = _opt_decimal_str(market_summary.get("total_turnover_cny"), "total_turnover_cny")
            _ = _opt_str(market_summary.get("raw_turnover_unit"), "raw_turnover_unit", 32)
            _ = _opt_decimal_str(market_summary.get("total_volume_shares"), "total_volume_shares")
            _ = _opt_str(market_summary.get("raw_volume_unit"), "raw_volume_unit", 32)
            _ = text(market_summary.get("turnover_status", "obtained"), "turnover_status", 32)
            _ = text(market_summary.get("volume_status", "missing"), "volume_status", 32)
        benchmarks = list(payload.get("benchmarks") or ())
        sectors = list(payload.get("sectors") or ())
        constituents = list(payload.get("constituents") or ())
        flows = list(payload.get("flows") or ())
        macro_obs = list(payload.get("macro_observations") or ())
        for sec_name, sec_rows in (
            ("benchmarks", benchmarks),
            ("sectors", sectors),
            ("constituents", constituents),
            ("flows", flows),
            ("macro_observations", macro_obs),
        ):
            for r in sec_rows:
                if not isinstance(r, Mapping):
                    raise Invalid(f"invalid_row_mapping:{sec_name}")
                if sec_name != "macro_observations" and r.get("trade_date") is not None:
                    if _parse_iso_date(r.get("trade_date"), f"{sec_name}_trade_date") != trade_date:
                        raise Invalid(f"row_trade_date_mismatch_with_batch:{sec_name}")
                if r.get("record_kind") is not None:
                    if type(r["record_kind"]) is not str or r["record_kind"].strip() != record_kind:
                        raise Invalid(f"row_record_kind_mismatch:{sec_name}")
                if r.get("origin_kind") is not None:
                    if type(r["origin_kind"]) is not str or r["origin_kind"].strip() != origin_kind:
                        raise Invalid(f"row_origin_kind_mismatch:{sec_name}")
                if r.get("received_at") is not None:
                    r_rec = normalize_utc_key(text(r["received_at"], f"{sec_name}_received_at", 64).strip())
                    if r_rec > received_utc:
                        raise Invalid(f"row_received_at_after_batch:{sec_name}")
                    if sec_name != "macro_observations" and origin_kind == "live_capture" and record_kind == "formal":
                        r_sh = instant(r_rec).astimezone(SHANGHAI_TZ)
                        r_day = r_sh.date().isoformat()
                        if domain in ("core_daily", "ohlc_extended", "valuation", "constituents"):
                            if r_day != trade_date or r_sh.time() < dt_time(15, 0, 0):
                                raise Invalid(f"row_received_at_before_market_close_or_date_mismatch:{sec_name}")
                        elif domain == "flow":
                            if r_day < trade_date or (r_day == trade_date and r_sh.time() < dt_time(15, 0, 0)):
                                raise Invalid(f"row_received_at_before_market_close_or_date_mismatch:{sec_name}")

        # Validate dates on constituents & macro observations upfront (explicit effective_from required).
        history_floor = str(self.contract.data_sources["taxonomy_history_effective_from"])
        for c_row in constituents:
            eff_from = _parse_iso_date(c_row.get("effective_from"), "effective_from")
            if eff_from < history_floor:
                raise Invalid(f"constituent_before_taxonomy_history_floor:{eff_from}")
            if c_row.get("effective_to") is not None:
                eff_to = _parse_iso_date(c_row.get("effective_to"), "effective_to")
                if eff_to < eff_from:
                    raise Invalid("constituent_effective_to_before_from")
            ts_code = text(c_row.get("ts_code"), "ts_code", 24).strip()
            if not ts_code:
                raise Invalid("missing_constituent_ts_code")

        for m_row in macro_obs:
            _ = _parse_iso_date(m_row.get("observation_date"), "observation_date")
            rel_raw = text(m_row.get("released_at"), "released_at", 64).strip()
            normalize_utc_key(rel_raw)

        # Compute coverage stats and guard duplicate row keys per batch domain.
        expected_sector_count = len(self.taxonomy.sectors)
        valid_sector_codes = {s.sector_code for s in self.taxonomy.sectors}
        seen_benchmarks: set[str] = set()
        for b_row in benchmarks:
            sym = text(b_row.get("symbol"), "symbol", 24).strip()
            if sym in seen_benchmarks:
                raise Invalid(f"duplicate_benchmark_symbol:{sym}")
            seen_benchmarks.add(sym)
            b_close_chk = _opt_decimal_str(b_row.get("close"), "bench_close")
            if b_close_chk is None:
                raise Invalid("missing_benchmark_close")
            if Decimal(b_close_chk) <= Decimal("0"):
                raise Invalid(f"non_positive_benchmark_close:{sym}")
            if domain == "core_daily" and _opt_decimal_str(b_row.get("pct_change"), "bench_pct_change") is None:
                raise Invalid(f"missing_core_benchmark_pct_change:{sym}")

        seen_sectors: set[str] = set()
        prepared_sectors: list[dict[str, Any]] = []
        sector_valid_count = 0
        for s_row in sectors:
            prep_s, eff_valid = _prepare_sector_row(s_row)
            sc = prep_s["sector_code"]
            if sc not in valid_sector_codes:
                raise Invalid(f"unknown_sector_code:{sc}")
            if sc in seen_sectors:
                raise Invalid(f"duplicate_sector_code:{sc}")
            seen_sectors.add(sc)
            prepared_sectors.append(prep_s)
            if eff_valid:
                sector_valid_count += 1

        seen_constituents: set[tuple[str, str]] = set()
        for c_row in constituents:
            ck = (str(c_row.get("sector_code", "")).strip(), str(c_row.get("ts_code", "")).strip())
            if ck in seen_constituents:
                raise Invalid(f"duplicate_constituent_key:{ck[0]}:{ck[1]}")
            seen_constituents.add(ck)

        seen_flows: set[str] = set()
        prepared_flows: list[dict[str, Any]] = []
        for f_row in flows:
            fk = text(f_row.get("flow_kind"), "flow_kind", 64).strip()
            if fk in seen_flows:
                raise Invalid(f"duplicate_flow_kind:{fk}")
            seen_flows.add(fk)
            raw_dtag = f_row.get("disclosure_tag", "missing")
            if type(raw_dtag) is not str:
                raise Invalid("invalid_flow_disclosure_tag")
            dtag = raw_dtag.strip()
            if dtag not in ALLOWED_DISCLOSURE_TAGS:
                raise Invalid(f"invalid_flow_disclosure_tag:{dtag}")
            val_str = _opt_decimal_str(f_row.get("value_cny"), "flow_value_cny")
            raw_st = f_row.get("status")
            if raw_st is not None:
                if type(raw_st) is not str:
                    raise Invalid("invalid_flow_status_must_be_str")
                st = raw_st.strip()
            else:
                st = "missing" if dtag == "missing" else ("obtained" if val_str is not None else "missing")
            if st not in ("obtained", "missing"):
                raise Invalid(f"invalid_flow_status:{st}")
            if dtag == "missing" and (val_str is not None or st != "missing"):
                raise Invalid("missing_flow_tag_must_not_carry_value_or_obtained_status")
            if st != "missing" and val_str is None:
                raise Invalid("obtained_flow_must_carry_value")
            if st == "missing" and val_str is not None:
                raise Invalid("missing_flow_must_not_carry_numeric_zero")
            raw_unit = _opt_str(f_row.get("raw_unit"), "flow_raw_unit", 32)
            mrc = _opt_str(f_row.get("missing_reason_code"), "flow_missing_reason_code", 64)
            prepared_flows.append(
                {
                    "flow_kind": fk,
                    "disclosure_tag": dtag,
                    "value_cny": val_str,
                    "raw_unit": raw_unit,
                    "status": st,
                    "missing_reason_code": mrc or ("missing_flow_data" if val_str is None else None),
                }
            )
        cov_ratio = (
            Decimal(sector_valid_count) / Decimal(expected_sector_count)
            if expected_sector_count > 0
            else Decimal("0")
        )
        cov_str = decimal_to_str(cov_ratio) or "0"

        digest_material = {
            "record_kind": record_kind,
            "origin_kind": origin_kind,
            "domain": domain,
            "provider_id": provider_id,
            "source_id": source_id,
            "source_license": source_license,
            "trade_date": trade_date,
            "taxonomy_version": tax_version,
            "market_summary": market_summary,
            "benchmarks": benchmarks,
            "sectors": sectors,
            "constituents": constituents,
            "flows": flows,
            "macro_observations": macro_obs,
        }
        computed_digest = digest(canonical(digest_material))
        raw_digest = payload.get("batch_digest")
        if raw_digest is not None:
            if type(raw_digest) is not str or raw_digest.strip() != computed_digest:
                raise Invalid("batch_digest_mismatch")
        batch_digest = computed_digest
        explicit_supersedes = payload.get("supersedes_batch_id")
        now_utc = normalize_utc_key(self.clock())
        batch_id = str(uuid.uuid4())

        own_tx = not self.db.in_transaction
        if own_tx:
            self.db.execute("BEGIN IMMEDIATE")
        try:
            existing_run = self.db.execute(
                "SELECT batch_id FROM v3_market_batches WHERE run_id = ?",
                (run_id,),
            ).fetchone()
            if existing_run is not None:
                # Strict idempotency when exact digest matches.
                idem = self.db.execute(
                    """
                    SELECT batch_id FROM v3_market_batches
                    WHERE run_id = ? AND batch_digest = ? AND record_kind = ? AND domain = ? AND trade_date = ?
                    """,
                    (run_id, batch_digest, record_kind, domain, trade_date),
                ).fetchone()
                if idem is not None:
                    if own_tx:
                        self.db.execute("ROLLBACK")
                    return {
                        "status": "IDEMPOTENT_SKIP",
                        "written": False,
                        "existing_batch_id": idem["batch_id"],
                        "trade_date": trade_date,
                        "domain": domain,
                        "record_kind": record_kind,
                    }
                raise Invalid(f"duplicate_run_id:{run_id}")

            idem_digest_row = self.db.execute(
                """
                SELECT batch_id FROM v3_market_batches
                WHERE record_kind = ? AND origin_kind = ? AND domain = ?
                  AND trade_date = ? AND source_id = ? AND batch_digest = ?
                  AND received_at_utc = ? AND status = 'ACCEPTED'
                ORDER BY created_at_utc DESC LIMIT 1
                """,
                (record_kind, origin_kind, domain, trade_date, source_id, batch_digest, received_utc),
            ).fetchone()
            if idem_digest_row is not None:
                if own_tx:
                    self.db.execute("ROLLBACK")
                return {
                    "status": "IDEMPOTENT_SKIP",
                    "written": False,
                    "existing_batch_id": idem_digest_row["batch_id"],
                    "trade_date": trade_date,
                    "domain": domain,
                    "record_kind": record_kind,
                    "origin_kind": origin_kind,
                }

            supersedes_id: str | None = None
            if explicit_supersedes is not None:
                supersedes_id = text(explicit_supersedes, "supersedes_batch_id", 64).strip()
                pred = self.db.execute(
                    """
                    SELECT batch_id, record_kind, origin_kind, trade_date, domain, status, received_at_utc
                    FROM v3_market_batches
                    WHERE batch_id = ?
                    """,
                    (supersedes_id,),
                ).fetchone()
                if pred is None or pred["status"] != "ACCEPTED":
                    raise Invalid(f"missing_or_invalid_supersedes_batch:{supersedes_id}")
                if pred["record_kind"] != record_kind or pred["trade_date"] != trade_date or pred["domain"] != domain:
                    raise Invalid("supersedes_batch_scope_mismatch")
                if pred["received_at_utc"] > received_utc:
                    raise Invalid("supersedes_future_parent_batch_forbidden")
                if origin_kind == "historical_backfill" and pred["origin_kind"] in ("live_capture", "revision"):
                    raise Invalid("backfill_cannot_supersede_live_or_revision")
                newer_active = self.db.execute(
                    """
                    SELECT batch_id FROM v3_market_batches
                    WHERE record_kind = ? AND trade_date = ? AND domain = ?
                      AND status = 'ACCEPTED' AND is_active = 1 AND received_at_utc > ?
                    LIMIT 1
                    """,
                    (record_kind, trade_date, domain, received_utc),
                ).fetchone()
                if newer_active is not None:
                    is_active_flag = 0
                else:
                    is_active_flag = 1
                    self.db.execute(
                        "UPDATE v3_market_batches SET is_active = 0 WHERE batch_id = ?",
                        (supersedes_id,),
                    )
            else:
                # Supersede active batch only if permitted by origin precedence AND not arriving out of order before active batch.
                active_same = self.db.execute(
                    """
                    SELECT batch_id, origin_kind, received_at_utc FROM v3_market_batches
                    WHERE record_kind = ? AND trade_date = ? AND domain = ?
                      AND status = 'ACCEPTED' AND is_active = 1
                    ORDER BY received_at_utc DESC LIMIT 1
                    """,
                    (record_kind, trade_date, domain),
                ).fetchone()
                if active_same is not None:
                    if origin_kind == "historical_backfill" and active_same["origin_kind"] in (
                        "live_capture",
                        "revision",
                    ):
                        # Never let historical backfill overwrite existing live/revision capture!
                        is_active_flag = 0
                    elif received_utc < active_same["received_at_utc"]:
                        # Older out-of-order batch must NOT deactivate newer active batch or link it as parent.
                        is_active_flag = 0
                        if origin_kind == "revision":
                            prior_le = self.db.execute(
                                """
                                SELECT batch_id FROM v3_market_batches
                                WHERE record_kind = ? AND trade_date = ? AND domain = ?
                                  AND status = 'ACCEPTED' AND received_at_utc <= ?
                                ORDER BY received_at_utc DESC, created_at_utc DESC LIMIT 1
                                """,
                                (record_kind, trade_date, domain, received_utc),
                            ).fetchone()
                            if prior_le is not None:
                                supersedes_id = prior_le["batch_id"]
                    else:
                        is_active_flag = 1
                        supersedes_id = active_same["batch_id"]
                        self.db.execute(
                            "UPDATE v3_market_batches SET is_active = 0 WHERE batch_id = ?",
                            (supersedes_id,),
                        )
                else:
                    is_active_flag = 1

            self.db.execute(
                """
                INSERT INTO v3_market_batches (
                    batch_id, run_id, record_kind, origin_kind, domain, provider_id,
                    source_id, source_license, input_format, requested_date, trade_date,
                    received_at, received_at_utc, taxonomy_version, valid_sector_count,
                    expected_sector_count, coverage_ratio, status, is_active,
                    supersedes_batch_id, backfill_with_current_constituents,
                    batch_digest, lineage_json, created_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'ACCEPTED', ?, ?, 0, ?, ?, ?)
                """,
                (
                    batch_id,
                    run_id,
                    record_kind,
                    origin_kind,
                    domain,
                    provider_id,
                    source_id,
                    source_license,
                    input_format,
                    requested_date,
                    trade_date,
                    received_raw,
                    received_utc,
                    tax_version,
                    sector_valid_count,
                    expected_sector_count,
                    cov_str,
                    is_active_flag,
                    supersedes_id,
                    batch_digest,
                    json.dumps(dict(lineage), ensure_ascii=False, sort_keys=True),
                    now_utc,
                ),
            )

            if market_summary is not None:
                self.db.execute(
                    """
                    INSERT INTO v3_market_daily (
                        batch_id, trade_date, market_scope, total_turnover_cny,
                        raw_turnover_unit, total_volume_shares, raw_volume_unit,
                        turnover_status, volume_status
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        batch_id,
                        trade_date,
                        text(market_summary.get("market_scope", "SSE_SZSE"), "market_scope", 32),
                        _opt_decimal_str(market_summary.get("total_turnover_cny"), "total_turnover_cny"),
                        market_summary.get("raw_turnover_unit"),
                        _opt_decimal_str(market_summary.get("total_volume_shares"), "total_volume_shares"),
                        market_summary.get("raw_volume_unit"),
                        text(market_summary.get("turnover_status", "obtained"), "turnover_status", 32),
                        text(market_summary.get("volume_status", "missing"), "volume_status", 32),
                    ),
                )

            for b_row in benchmarks:
                b_open = _opt_decimal_str(b_row.get("open"), "bench_open")
                b_high = _opt_decimal_str(b_row.get("high"), "bench_high")
                b_low = _opt_decimal_str(b_row.get("low"), "bench_low")
                b_close = _opt_decimal_str(b_row.get("close"), "bench_close")
                if b_close is None:
                    raise Invalid("missing_benchmark_close")
                if not _ohlc_is_consistent(b_open, b_high, b_low, b_close):
                    b_open = b_high = b_low = None
                    ohlc_st = "inconsistent_ohlc"
                else:
                    ohlc_st = b_row.get("ohlc_status") or (
                        "obtained" if (b_open is not None and b_high is not None and b_low is not None) else "missing_ohlc"
                    )
                self.db.execute(
                    """
                    INSERT INTO v3_benchmark_daily (
                        batch_id, trade_date, symbol, open, high, low, close, prev_close,
                        pct_change, turnover_cny, volume_shares, ohlc_status
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        batch_id,
                        trade_date,
                        text(b_row.get("symbol"), "symbol", 24).strip(),
                        b_open,
                        b_high,
                        b_low,
                        b_close,
                        _opt_decimal_str(b_row.get("prev_close"), "bench_prev_close"),
                        _opt_decimal_str(b_row.get("pct_change"), "bench_pct_change"),
                        _opt_decimal_str(b_row.get("turnover_cny"), "bench_turnover_cny"),
                        _opt_decimal_str(b_row.get("volume_shares"), "bench_volume_shares"),
                        str(ohlc_st),
                    ),
                )

            for s_row in prepared_sectors:
                self.db.execute(
                    """
                    INSERT INTO v3_sector_daily (
                        batch_id, trade_date, taxonomy_version, sector_code,
                        open, high, low, close, prev_close, pct_change,
                        turnover_cny, volume_shares, pe_ttm, pb,
                        ohlc_status, valuation_status, is_valid_for_coverage, missing_reason_code
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        batch_id,
                        trade_date,
                        tax_version,
                        s_row["sector_code"],
                        s_row["open"],
                        s_row["high"],
                        s_row["low"],
                        s_row["close"],
                        s_row["prev_close"],
                        s_row["pct_change"],
                        s_row["turnover_cny"],
                        s_row["volume_shares"],
                        s_row["pe_ttm"],
                        s_row["pb"],
                        s_row["ohlc_status"],
                        s_row["valuation_status"],
                        s_row["is_valid_for_coverage"],
                        s_row["missing_reason_code"],
                    ),
                )

            for c_row in constituents:
                sc = text(c_row.get("sector_code"), "sector_code", 64).strip()
                if sc not in valid_sector_codes:
                    raise Invalid(f"unknown_constituent_sector:{sc}")
                raw_st = c_row.get("is_st")
                raw_susp = c_row.get("is_suspended")
                self.db.execute(
                    """
                    INSERT INTO v3_sector_constituents (
                        batch_id, trade_date, taxonomy_version, sector_code, ts_code, stock_name,
                        effective_from, effective_to, close, prev_close, pct_change,
                        turnover_cny, float_mv_cny, is_st, is_suspended
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        batch_id,
                        trade_date,
                        tax_version,
                        sc,
                        text(c_row.get("ts_code"), "ts_code", 24).strip(),
                        text(c_row.get("stock_name", c_row["ts_code"]), "stock_name", 64).strip(),
                        _parse_iso_date(c_row.get("effective_from"), "effective_from"),
                        _parse_iso_date(c_row["effective_to"], "effective_to")
                        if c_row.get("effective_to") is not None
                        else None,
                        _opt_decimal_str(c_row.get("close"), "stock_close"),
                        _opt_decimal_str(c_row.get("prev_close"), "stock_prev_close"),
                        _opt_decimal_str(c_row.get("pct_change"), "stock_pct_change"),
                        _opt_decimal_str(c_row.get("turnover_cny"), "stock_turnover_cny"),
                        _opt_decimal_str(c_row.get("float_mv_cny"), "stock_float_mv_cny"),
                        (1 if raw_st else 0) if type(raw_st) is bool else -1,
                        (1 if raw_susp else 0) if type(raw_susp) is bool else -1,
                    ),
                )

            for f_row in prepared_flows:
                self.db.execute(
                    """
                    INSERT INTO v3_market_flow_daily (
                        batch_id, trade_date, flow_kind, disclosure_tag, value_cny,
                        raw_unit, status, missing_reason_code
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        batch_id,
                        trade_date,
                        f_row["flow_kind"],
                        f_row["disclosure_tag"],
                        f_row["value_cny"],
                        f_row["raw_unit"],
                        f_row["status"],
                        f_row["missing_reason_code"],
                    ),
                )

            for m_row in macro_obs:
                sid = text(m_row.get("series_id"), "series_id", 64).strip()
                pkey = text(m_row.get("period_key"), "period_key", 32).strip()
                rel_raw = text(m_row.get("released_at"), "released_at", 64).strip()
                rel_utc = normalize_utc_key(rel_raw)
                val_s = _opt_decimal_str(m_row.get("value"), "macro_value")
                if val_s is None:
                    raise Invalid(f"missing_macro_value:{sid}:{pkey}")
                m_reg = text(m_row.get("region", "CN"), "region", 16).strip()
                m_obs_date = _parse_iso_date(m_row.get("observation_date"), "observation_date")
                m_unit = text(m_row.get("unit", "pct"), "unit", 32).strip()
                m_src = text(m_row.get("source_id", source_id), "source_id", 80).strip()
                m_lic = text(m_row.get("source_license", source_license), "source_license", 120).strip()
                existing_m = self.db.execute(
                    """
                    SELECT value, region, unit, observation_date, source_license FROM v3_macro_observations
                    WHERE record_kind = ? AND origin_kind = ? AND series_id = ?
                      AND period_key = ? AND released_at_utc = ? AND received_at_utc = ? AND source_id = ?
                    LIMIT 1
                    """,
                    (record_kind, origin_kind, sid, pkey, rel_utc, received_utc, m_src),
                ).fetchone()
                if existing_m is not None:
                    if (
                        existing_m["value"] != val_s
                        or existing_m["region"] != m_reg
                        or existing_m["unit"] != m_unit
                        or existing_m["observation_date"] != m_obs_date
                        or existing_m["source_license"] != m_lic
                    ):
                        raise Invalid(f"conflicting_macro_observation:{sid}:{pkey}")
                    continue
                obs_id = digest([record_kind, origin_kind, sid, pkey, rel_utc, received_utc, m_src, batch_id])
                self.db.execute(
                    """
                    INSERT INTO v3_macro_observations (
                        obs_id, batch_id, record_kind, origin_kind, series_id, region,
                        period_key, observation_date, value, unit,
                        released_at, released_at_utc, received_at, received_at_utc,
                        source_id, source_license
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        obs_id,
                        batch_id,
                        record_kind,
                        origin_kind,
                        sid,
                        m_reg,
                        pkey,
                        m_obs_date,
                        val_s,
                        m_unit,
                        rel_raw,
                        rel_utc,
                        received_raw,
                        received_utc,
                        m_src,
                        m_lic,
                    ),
                )

            self._insert_audit(
                batch_id=batch_id,
                record_kind=record_kind,
                trade_date=trade_date,
                event_type=f"ingested_{domain}_{origin_kind}",
                detail={
                    "provider_id": provider_id,
                    "source_id": source_id,
                    "supersedes_batch_id": supersedes_id,
                    "sector_valid_count": sector_valid_count,
                },
                recorded_at_utc=now_utc,
            )
            self._assert_capacity()
            if own_tx:
                self.db.execute("COMMIT")
            return {
                "status": "ACCEPTED",
                "written": True,
                "batch_id": batch_id,
                "trade_date": trade_date,
                "domain": domain,
                "record_kind": record_kind,
                "origin_kind": origin_kind,
                "supersedes_batch_id": supersedes_id,
            }
        except Exception:
            if own_tx and self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    def ingest_domain_batches_atomic(self, payloads: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
        """Atomically ingest multiple market batches within a single SQLite IMMEDIATE transaction or SAVEPOINT."""
        if self.read_only:
            raise Invalid("v3_market_store_read_only")
        batch_list = list(payloads)
        if not batch_list:
            return []
        self._assert_capacity()
        own_tx = not self.db.in_transaction
        sp_name = f"sp_v3_batch_{uuid.uuid4().hex[:12]}"
        if own_tx:
            self.db.execute("BEGIN IMMEDIATE")
        else:
            self.db.execute(f"SAVEPOINT {sp_name}")
        try:
            results = [self.ingest_domain_batch(p) for p in batch_list]
            self._assert_capacity()
            if own_tx:
                self.db.execute("COMMIT")
            else:
                self.db.execute(f"RELEASE SAVEPOINT {sp_name}")
            return results
        except Exception:
            if own_tx:
                if self.db.in_transaction:
                    self.db.execute("ROLLBACK")
            else:
                if self.db.in_transaction:
                    self.db.execute(f"ROLLBACK TO SAVEPOINT {sp_name}")
                    self.db.execute(f"RELEASE SAVEPOINT {sp_name}")
            raise

    def _select_visible_batch_per_domain(
        self,
        *,
        trade_date: str,
        cutoff_utc: str,
        record_kind: str,
        allow_backfill_replay: bool,
    ) -> tuple[dict[str, sqlite3.Row], bool]:
        """Reconstruct active batch per domain strictly using batches with received_at_utc <= cutoff_utc."""
        if type(allow_backfill_replay) is not bool:
            raise Invalid("allow_backfill_replay_must_be_bool")
        rows = self.db.execute(
            """
            SELECT * FROM v3_market_batches
            WHERE record_kind = ? AND trade_date = ? AND status = 'ACCEPTED'
            ORDER BY received_at_utc ASC, created_at_utc ASC
            """,
            (record_kind, trade_date),
        ).fetchall()

        used_backfill_after_cutoff = False
        visible_rows: list[sqlite3.Row] = []
        for r in rows:
            if r["received_at_utc"] <= cutoff_utc:
                visible_rows.append(r)
            elif allow_backfill_replay and r["origin_kind"] == "historical_backfill":
                visible_rows.append(r)
                used_backfill_after_cutoff = True

        superseded_ids = {
            r["supersedes_batch_id"] for r in visible_rows if r["supersedes_batch_id"]
        }
        chosen: dict[str, sqlite3.Row] = {}
        for r in visible_rows:
            if r["batch_id"] in superseded_ids:
                continue
            dom = r["domain"]
            prev = chosen.get(dom)
            if prev is None:
                chosen[dom] = r
                continue
            # Prefer non-backfill over backfill, then later received_at_utc, then higher origin rank.
            key_new = (
                0 if r["origin_kind"] == "historical_backfill" else 1,
                r["received_at_utc"],
                _origin_rank(r["origin_kind"]),
                r["created_at_utc"],
            )
            key_old = (
                0 if prev["origin_kind"] == "historical_backfill" else 1,
                prev["received_at_utc"],
                _origin_rank(prev["origin_kind"]),
                prev["created_at_utc"],
            )
            if key_new > key_old:
                chosen[dom] = r
        return chosen, used_backfill_after_cutoff

    def load_market_snapshot_as_of(
        self,
        trade_date: str,
        as_of_utc: str,
        *,
        record_kind: str = "formal",
        allow_backfill_replay: bool = False,
    ) -> dict[str, Any] | None:
        """Reconstruct a complete 31-sector + multi-dim market snapshot strictly as of `as_of_utc`."""
        td = _parse_iso_date(trade_date)
        if record_kind not in ALLOWED_RECORD_KINDS:
            raise Invalid(f"invalid_record_kind:{record_kind}")
        if type(allow_backfill_replay) is not bool:
            raise Invalid("allow_backfill_replay_must_be_bool")
        cutoff_utc = normalize_utc_key(as_of_utc)
        by_domain, used_replay = self._select_visible_batch_per_domain(
            trade_date=td,
            cutoff_utc=cutoff_utc,
            record_kind=record_kind,
            allow_backfill_replay=allow_backfill_replay,
        )
        if not by_domain:
            return None

        core_batch = by_domain.get("core_daily") or by_domain.get("ohlc_extended") or next(iter(by_domain.values()))
        # Load market summary
        m_row = None
        for dom in ("core_daily", "ohlc_extended"):
            b = by_domain.get(dom)
            if b is not None:
                m_row = self.db.execute(
                    "SELECT * FROM v3_market_daily WHERE batch_id = ?",
                    (b["batch_id"],),
                ).fetchone()
                if m_row is not None:
                    break

        market_summary = dict(m_row) if m_row is not None else None

        core_b = by_domain.get("core_daily")
        core_rec_tuple = (core_b["received_at_utc"], core_b["created_at_utc"]) if core_b is not None else None

        # Merge benchmarks across core_daily + ohlc_extended without overwriting close/prev_close/pct_change or using stale supplements.
        benches: dict[str, dict[str, Any]] = {}
        core_benches: dict[str, dict[str, Any]] = {}
        for dom in ("core_daily", "ohlc_extended"):
            b = by_domain.get(dom)
            if b is None:
                continue
            if (
                dom == "ohlc_extended"
                and core_b is not None
                and core_b["origin_kind"] == "revision"
                and (b["received_at_utc"], b["created_at_utc"]) < core_rec_tuple
            ):
                continue
            for r in self.db.execute(
                "SELECT * FROM v3_benchmark_daily WHERE batch_id = ? ORDER BY symbol ASC",
                (b["batch_id"],),
            ).fetchall():
                sym = r["symbol"]
                if dom == "core_daily":
                    core_benches[sym] = dict(r)
                if sym not in benches:
                    benches[sym] = dict(r)
                    b_cur = benches[sym]
                    if r["ohlc_status"] == "inconsistent_ohlc" or not _ohlc_is_consistent(
                        b_cur.get("open"), b_cur.get("high"), b_cur.get("low"), b_cur.get("close")
                    ):
                        b_cur["open"] = None
                        b_cur["high"] = None
                        b_cur["low"] = None
                        b_cur["ohlc_status"] = "inconsistent_ohlc"
                    continue
                cur = benches[sym]
                if dom == "ohlc_extended":
                    if core_rec_tuple is not None and (b["received_at_utc"], b["created_at_utc"]) < core_rec_tuple and cur.get("ohlc_status") == "obtained":
                        continue
                    for col in ("open", "high", "low"):
                        if r[col] is not None:
                            cur[col] = r[col]
                    for col in ("turnover_cny", "volume_shares"):
                        if cur.get(col) is None and r[col] is not None:
                            cur[col] = r[col]
                    if r["ohlc_status"] == "obtained":
                        cur["ohlc_status"] = "obtained"
                    if r["ohlc_status"] == "inconsistent_ohlc" or not _ohlc_is_consistent(
                        cur.get("open"), cur.get("high"), cur.get("low"), cur.get("close")
                    ):
                        cur["open"] = None
                        cur["high"] = None
                        cur["low"] = None
                        cur["ohlc_status"] = "inconsistent_ohlc"
                else:
                    for col in ("open", "high", "low", "close", "prev_close", "pct_change", "turnover_cny", "volume_shares"):
                        if r[col] is not None:
                            cur[col] = r[col]
                    if r["ohlc_status"] == "obtained":
                        cur["ohlc_status"] = "obtained"
                    if r["ohlc_status"] == "inconsistent_ohlc" or not _ohlc_is_consistent(
                        cur.get("open"), cur.get("high"), cur.get("low"), cur.get("close")
                    ):
                        cur["open"] = None
                        cur["high"] = None
                        cur["low"] = None
                        cur["ohlc_status"] = "inconsistent_ohlc"

        # Always preserve all 31 SW L1 sectors (Defense 8), merging core + ohlc + valuation domains safely.
        sector_names = {s.sector_code: s.name_zh for s in self.taxonomy.sectors}
        sectors_map: dict[str, dict[str, Any]] = {
            sc: {
                "sector_code": sc,
                "name_zh": name_zh,
                "taxonomy_version": self.taxonomy.taxonomy_version,
                "open": None,
                "high": None,
                "low": None,
                "close": None,
                "prev_close": None,
                "pct_change": None,
                "turnover_cny": None,
                "volume_shares": None,
                "pe_ttm": None,
                "pb": None,
                "ohlc_status": "missing_ohlc",
                "valuation_status": "insufficient_valuation_history",
                "is_valid_for_coverage": False,
                "missing_reason_code": "missing_sector_data",
            }
            for sc, name_zh in sector_names.items()
        }

        for dom in ("core_daily", "ohlc_extended", "valuation"):
            b = by_domain.get(dom)
            if b is None:
                continue
            if (
                dom in ("ohlc_extended", "valuation")
                and core_b is not None
                and core_b["origin_kind"] == "revision"
                and (b["received_at_utc"], b["created_at_utc"]) < core_rec_tuple
            ):
                continue
            for r in self.db.execute(
                "SELECT * FROM v3_sector_daily WHERE batch_id = ?",
                (b["batch_id"],),
            ).fetchall():
                cur = sectors_map.get(r["sector_code"])
                if cur is None:
                    continue
                if dom == "core_daily":
                    for col in ("open", "high", "low", "close", "prev_close", "pct_change", "turnover_cny", "volume_shares", "pe_ttm", "pb"):
                        if r[col] is not None:
                            cur[col] = r[col]
                    if r["ohlc_status"] == "obtained":
                        cur["ohlc_status"] = "obtained"
                    if r["ohlc_status"] == "inconsistent_ohlc" or not _ohlc_is_consistent(
                        cur.get("open"), cur.get("high"), cur.get("low"), cur.get("close")
                    ):
                        cur["open"] = None
                        cur["high"] = None
                        cur["low"] = None
                        cur["ohlc_status"] = "inconsistent_ohlc"
                    if r["valuation_status"] == "obtained":
                        cur["valuation_status"] = "obtained"
                    if r["is_valid_for_coverage"]:
                        cur["is_valid_for_coverage"] = True
                        cur["missing_reason_code"] = None
                    elif not cur["is_valid_for_coverage"] and r["missing_reason_code"]:
                        cur["missing_reason_code"] = r["missing_reason_code"]
                elif dom == "ohlc_extended":
                    if core_rec_tuple is not None and (b["received_at_utc"], b["created_at_utc"]) < core_rec_tuple and cur.get("ohlc_status") == "obtained":
                        continue
                    for col in ("open", "high", "low"):
                        if r[col] is not None:
                            cur[col] = r[col]
                    for col in ("close", "turnover_cny", "volume_shares"):
                        if cur.get(col) is None and r[col] is not None:
                            cur[col] = r[col]
                    if r["ohlc_status"] == "obtained":
                        cur["ohlc_status"] = "obtained"
                    if not _ohlc_is_consistent(cur.get("open"), cur.get("high"), cur.get("low"), cur.get("close")):
                        cur["open"] = None
                        cur["high"] = None
                        cur["low"] = None
                        cur["ohlc_status"] = "inconsistent_ohlc"
                elif dom == "valuation":
                    if core_rec_tuple is not None and (b["received_at_utc"], b["created_at_utc"]) < core_rec_tuple and (cur.get("pe_ttm") is not None or cur.get("pb") is not None):
                        continue
                    for col in ("pe_ttm", "pb"):
                        if r[col] is not None:
                            cur[col] = r[col]
                    if cur.get("close") is None and r["close"] is not None:
                        cur["close"] = r["close"]
                    if r["valuation_status"] == "obtained":
                        cur["valuation_status"] = "obtained"

        sectors_list = sorted(sectors_map.values(), key=lambda x: x["sector_code"])
        valid_count = sum(1 for s in sectors_list if s["is_valid_for_coverage"])

        # Point-in-time constituents
        constituents: list[dict[str, Any]] = []
        if "constituents" in by_domain:
            cb = by_domain["constituents"]
            constituents = [
                dict(r)
                for r in self.db.execute(
                    """
                    SELECT * FROM v3_sector_constituents
                    WHERE batch_id = ? AND effective_from <= ?
                      AND (effective_to IS NULL OR effective_to >= ?)
                    ORDER BY sector_code ASC, ts_code ASC
                    """,
                    (cb["batch_id"], td, td),
                ).fetchall()
            ]

        # Flows
        flows: list[dict[str, Any]] = []
        if "flow" in by_domain:
            fb = by_domain["flow"]
            flows = [
                dict(r)
                for r in self.db.execute(
                    "SELECT * FROM v3_market_flow_daily WHERE batch_id = ? ORDER BY flow_kind ASC",
                    (fb["batch_id"],),
                ).fetchall()
            ]

        replay_tag = (
            "backfill_assisted_replay"
            if (used_replay or allow_backfill_replay)
            else "point_in_time"
        )
        cutoff_dt = instant(cutoff_utc)
        cutoff_sh_day = (
            "9999-12-31"
            if (cutoff_dt.year == 9999 and cutoff_dt.month == 12 and cutoff_dt.day == 31 and cutoff_dt.hour >= 16)
            else cutoff_dt.astimezone(SHANGHAI_TZ).date().isoformat()
        )
        min_cov = Decimal(str(load_v2_contract().formulas_meta["min_cross_section_coverage"]))
        benches_valid = (
            core_b is not None
            and set(core_benches.keys()) == _REQUIRED_BENCHMARK_SYMBOLS
            and all(
                b.get("close") is not None
                and Decimal(str(b["close"])) > Decimal("0")
                and b.get("pct_change") is not None
                for b in core_benches.values()
            )
            and set(benches.keys()) == _REQUIRED_BENCHMARK_SYMBOLS
            and all(
                b.get("close") is not None and Decimal(str(b["close"])) > Decimal("0")
                for b in benches.values()
            )
        )
        core_cov_ok = (
            benches_valid
            and len(sectors_list) > 0
            and Decimal(valid_count) / Decimal(len(sectors_list)) >= min_cov
        )
        eligible_for_forward = (
            record_kind == "formal"
            and replay_tag == "point_in_time"
            and td <= cutoff_sh_day
            and core_cov_ok
            and core_b is not None
            and self._originates_from_live_capture(core_b, cutoff_utc=cutoff_utc)
            and all(
                b["origin_kind"] != "historical_backfill"
                and self._originates_from_live_capture(b, cutoff_utc=cutoff_utc)
                for b in by_domain.values()
            )
        )

        return {
            "trade_date": td,
            "as_of_utc": cutoff_utc,
            "record_kind": record_kind,
            "replay_tag": replay_tag,
            "eligible_for_forward_stats": eligible_for_forward,
            "domains": {
                dom: {
                    "batch_id": b["batch_id"],
                    "origin_kind": b["origin_kind"],
                    "provider_id": b["provider_id"],
                    "source_id": b["source_id"],
                    "source_license": b["source_license"],
                    "received_at": b["received_at"],
                    "received_at_utc": b["received_at_utc"],
                    "supersedes_batch_id": b["supersedes_batch_id"],
                    "lineage": json.loads(b["lineage_json"]),
                }
                for dom, b in sorted(by_domain.items())
            },
            "core_batch_id": core_batch["batch_id"],
            "market_summary": market_summary,
            "benchmarks": [benches[k] for k in sorted(benches)],
            "sectors": sectors_list,
            "valid_sector_count": valid_count,
            "expected_sector_count": len(sectors_list),
            "constituents": constituents,
            "flows": flows,
        }

    def load_macro_series_as_of(
        self,
        as_of_utc: str,
        *,
        series_ids: Sequence[str] | None = None,
        record_kind: str = "formal",
    ) -> list[dict[str, Any]]:
        """Load macro observations strictly satisfying released_at_utc <= cutoff AND received_at_utc <= cutoff."""
        if record_kind not in ALLOWED_RECORD_KINDS:
            raise Invalid(f"invalid_record_kind:{record_kind}")
        cutoff_utc = normalize_utc_key(as_of_utc)
        query = (
            "SELECT * FROM v3_macro_observations "
            "WHERE record_kind = ? AND released_at_utc <= ? AND received_at_utc <= ?"
        )
        params: list[Any] = [record_kind, cutoff_utc, cutoff_utc]
        if series_ids:
            clean_ids = [text(s, "series_id", 64).strip() for s in series_ids]
            placeholders = ",".join("?" for _ in clean_ids)
            query += f" AND series_id IN ({placeholders})"
            params.extend(clean_ids)
        query += " ORDER BY series_id ASC, observation_date ASC, released_at_utc ASC"
        raw_rows = self.db.execute(query, params).fetchall()
        latest_by_period: dict[tuple[str, str], dict[str, Any]] = {}
        for row in raw_rows:
            d = dict(row)
            key = (d["series_id"], d["period_key"])
            prev = latest_by_period.get(key)
            if prev is None or (
                1 if d["origin_kind"] != "historical_backfill" else 0,
                d["received_at_utc"],
                _origin_rank(d["origin_kind"]),
                d["released_at_utc"],
                d["obs_id"],
            ) > (
                1 if prev["origin_kind"] != "historical_backfill" else 0,
                prev["received_at_utc"],
                _origin_rank(prev["origin_kind"]),
                prev["released_at_utc"],
                prev["obs_id"],
            ):
                latest_by_period[key] = d
        return sorted(
            latest_by_period.values(),
            key=lambda r: (r["series_id"], r["observation_date"], r["released_at_utc"]),
        )

    def _originates_from_live_capture(
        self,
        batch_row: sqlite3.Row | Mapping[str, Any],
        *,
        cutoff_utc: str | None = None,
    ) -> bool:
        cur: sqlite3.Row | Mapping[str, Any] | None = batch_row
        visited: set[str] = set()
        child_rec_utc: str | None = None
        while cur is not None:
            bid = str(cur["batch_id"])
            if bid in visited:
                return False
            visited.add(bid)
            cur_rec = str(cur["received_at_utc"])
            if cutoff_utc is not None and cur_rec > cutoff_utc:
                return False
            if child_rec_utc is not None and cur_rec > child_rec_utc:
                return False
            ok = cur["origin_kind"]
            if ok == "historical_backfill":
                return False
            if ok == "live_capture":
                if cur["record_kind"] == "formal":
                    root_sh = instant(cur_rec).astimezone(SHANGHAI_TZ)
                    sh_day = root_sh.date().isoformat()
                    td = str(cur["trade_date"])
                    dom = str(cur["domain"])
                    if dom != "macro" and not self._is_valid_trading_day(td):
                        return False
                    if td > sh_day:
                        return False
                    if dom != "macro":
                        if td != sh_day or root_sh.time() < dt_time(15, 0, 0):
                            return False
                return True
            sup = cur["supersedes_batch_id"]
            if not sup:
                return False
            child_rec_utc = cur_rec
            cur = self.db.execute(
                """
                SELECT batch_id, record_kind, origin_kind, domain, trade_date,
                       received_at_utc, supersedes_batch_id
                FROM v3_market_batches WHERE batch_id = ?
                """,
                (sup,),
            ).fetchone()
        return False

    def snapshot_has_live_capture_lineage(
        self,
        snap: Mapping[str, Any],
        *,
        cutoff_utc: str,
    ) -> bool:
        """Return True iff core_daily and all snapshot domain batches originate from live_capture <= cutoff_utc."""
        domains = snap.get("domains") or {}
        if "core_daily" not in domains:
            return False
        cutoff_key = normalize_utc_key(cutoff_utc)
        for dom_meta in domains.values():
            bid = dom_meta.get("batch_id")
            if not bid:
                return False
            row = self.db.execute(
                """
                SELECT batch_id, record_kind, origin_kind, domain, trade_date,
                       received_at_utc, supersedes_batch_id
                FROM v3_market_batches WHERE batch_id = ?
                """,
                (str(bid),),
            ).fetchone()
            if row is None or row["origin_kind"] == "historical_backfill":
                return False
            if not self._originates_from_live_capture(row, cutoff_utc=cutoff_key):
                return False
        return True

    def list_trade_dates(self, *, record_kind: str = "formal", domain: str = "core_daily") -> list[str]:
        """List distinct trade dates available for a given record_kind and domain."""
        rows = self.db.execute(
            """
            SELECT DISTINCT trade_date FROM v3_market_batches
            WHERE record_kind = ? AND domain = ? AND status = 'ACCEPTED'
            ORDER BY trade_date ASC
            """,
            (record_kind, domain),
        ).fetchall()
        return [str(r["trade_date"]) for r in rows]

    def import_from_v2_market_db(
        self,
        v2_db_path: str | Path,
        *,
        record_kind: str = "formal",
        received_at_override: str | None = None,
    ) -> dict[str, Any]:
        """Strictly read-only one-way import from an existing V2 market SQLite DB into V3."""
        if self.read_only:
            raise Invalid("v3_market_store_read_only")
        if record_kind not in ALLOWED_RECORD_KINDS:
            raise Invalid(f"invalid_record_kind:{record_kind}")
        src = external_path(v2_db_path)
        if not src.is_file():
            raise Invalid(f"v2_market_db_not_found:{src}")

        imported = 0
        skipped = 0
        skipped_inactive = 0
        uri = src.as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as v2_conn:
            v2_conn.row_factory = sqlite3.Row
            all_batches = v2_conn.execute(
                """
                SELECT * FROM v2_market_batches
                WHERE status = 'ACCEPTED'
                ORDER BY trade_date ASC, received_at ASC, created_at ASC
                """
            ).fetchall()

            override_utc = normalize_utc_key(received_at_override) if received_at_override is not None else None
            if override_utc is not None:
                for b in all_batches:
                    if override_utc < normalize_utc_key(b["received_at"]):
                        raise Invalid("v2_import_received_at_backdate_forbidden")

            by_id = {str(b["batch_id"]): b for b in all_batches}
            by_td: dict[str, list[sqlite3.Row]] = {}
            for b in all_batches:
                by_td.setdefault(str(b["trade_date"]), []).append(b)

            active_chain_ids: set[str] = set()
            for td_str, td_batches in by_td.items():
                active_roots = [b for b in td_batches if int(b["is_active"]) == 1]
                if not active_roots:
                    continue
                cur: sqlite3.Row | None = active_roots[-1]
                seen_chain: set[str] = set()
                while cur is not None:
                    cid = str(cur["batch_id"])
                    if cid in seen_chain:
                        break
                    seen_chain.add(cid)
                    active_chain_ids.add(cid)
                    sup_id = cur["supersedes_batch_id"]
                    cur = by_id.get(str(sup_id)) if sup_id else None

            batches = [b for b in all_batches if str(b["batch_id"]) in active_chain_ids]
            skipped_inactive = len(all_batches) - len(batches)
            v2_to_v3_batch_id: dict[str, str] = {}

            for b in batches:
                bid = str(b["batch_id"])
                td = b["trade_date"]
                ms_row = v2_conn.execute(
                    "SELECT * FROM v2_market_daily WHERE batch_id = ?",
                    (bid,),
                ).fetchone()
                b_rows = v2_conn.execute(
                    "SELECT * FROM v2_benchmark_daily WHERE batch_id = ? ORDER BY symbol ASC",
                    (bid,),
                ).fetchall()
                s_rows = v2_conn.execute(
                    "SELECT * FROM v2_sector_daily WHERE batch_id = ? ORDER BY sector_code ASC",
                    (bid,),
                ).fetchall()
                rec_at = received_at_override or b["received_at"]
                sup_v2 = b["supersedes_batch_id"]
                sup_v3 = v2_to_v3_batch_id.get(str(sup_v2)) if sup_v2 else None
                res = self.ingest_domain_batch(
                    {
                        "run_id": f"v2-import:{record_kind}:{bid}",
                        "record_kind": record_kind,
                        "origin_kind": "historical_backfill",
                        "domain": "core_daily",
                        "provider_id": "v2_market_sqlite_ro_import",
                        "source_id": b["source_id"],
                        "source_license": b["source_license"],
                        "input_format": b["input_format"],
                        "requested_date": b["requested_date"],
                        "trade_date": td,
                        "received_at": rec_at,
                        "supersedes_batch_id": sup_v3,
                        "taxonomy_version": b["taxonomy_version"],
                        "lineage": {
                            "imported_from": "v2_market_sqlite",
                            "v2_batch_id": bid,
                            "v2_batch_digest": b["batch_digest"],
                            "v2_received_at": b["received_at"],
                        },
                        "market_summary": dict(ms_row) if ms_row is not None else None,
                        "benchmarks": [
                            {
                                "symbol": r["symbol"],
                                "close": r["close"],
                                "prev_close": r["prev_close"],
                                "pct_change": r["pct_change"],
                                "turnover_cny": r["turnover_cny"],
                                "volume_shares": r["volume_shares"],
                                "ohlc_status": "missing_ohlc",
                            }
                            for r in b_rows
                        ],
                        "sectors": [
                            {
                                "sector_code": r["sector_code"],
                                "close": r["close"],
                                "pct_change": r["pct_change"],
                                "turnover_cny": r["turnover_cny"],
                                "volume_shares": r["volume_shares"],
                                "ohlc_status": "missing_ohlc",
                                "valuation_status": "insufficient_valuation_history",
                                "is_valid_for_coverage": bool(r["is_valid_for_coverage"]),
                                "missing_reason_code": None if r["is_valid_for_coverage"] else "missing_in_v2",
                            }
                            for r in s_rows
                        ],
                    }
                )
                target_id = res.get("batch_id") or res.get("existing_batch_id")
                if target_id:
                    v2_to_v3_batch_id[bid] = str(target_id)
                if res["written"]:
                    imported += 1
                else:
                    skipped += 1

        return {
            "status": "OK",
            "source_db": str(src),
            "record_kind": record_kind,
            "imported_batches": imported,
            "skipped_batches": skipped,
            "skipped_inactive_batches": skipped_inactive,
        }
