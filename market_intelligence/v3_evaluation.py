"""V3 Stage 3 all-31-sector evaluation ledger, 4-bucket FN attribution, and 0-LLM shadow comparator."""

from __future__ import annotations

import argparse
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from fractions import Fraction
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
import time
from types import MappingProxyType
from typing import Any, Callable, Iterator, Mapping, Sequence

if os.name == "nt":
    import msvcrt
else:
    import fcntl

from .models import Invalid, digest, instant, utc_now
from .v2_adjudicator import adjudicate_stage3
from .v2_contracts import V2Contract, V2Taxonomy, load_v2_contract, load_v2_taxonomy
from .v2_daily import current_thresholds_sha256
from .v2_formulas import Stage3FormulaBundle, evaluate_all_formulas
from .v2_market_ingest import decimal_to_str
from .v2_stage3_snapshot import (
    DEFAULT_LOOKBACK_DAYS,
    BenchmarkDayRow,
    MacroObservation,
    MacroSeriesInput,
    MarketDayRow,
    PointInTimeEvent,
    SectorDayRow,
    SectorPanelDay,
    Stage3InputSnapshot,
)
from .v3_calendar import build_builtin_v3_calendar, load_v3_calendar, session_close_utc
from .v3_contracts import V3ExtensionContract, load_v3_extension_contract, v3_contract_fingerprint
from .v3_event_store import V3EventStore
from .v3_market_store import ALLOWED_RECORD_KINDS, V3MarketStore
from .v3_transport import (
    atomic_write_bytes,
    atomic_write_json,
    default_v3_data_dir,
    external_path,
    external_v3_dir,
    normalize_utc_key,
)

APPLICATION_ID = 0x56334556  # "V3EV"
SCHEMA_VERSION = 1
PAGE_SIZE = 4096
MAX_PAGE_COUNT = 65536
DATABASE_LIMIT = 268435456  # 256 MiB
EVAL_SCHEMA_VERSION = 1
TOP3_RANKING_VERSION = "v3_s3_rank_v1"
FORMAL_TOP3_RANKING_VERSION = "v3_s5a_f10_adjudicated_v1"

_ZERO = Decimal("0")
_ONE = Decimal("1")
_RATE_QUANT = Decimal("0.0001")
_RATIO_QUANT = Decimal("0.0000000001")

_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,96}$")
_SAFE_SECTOR_RE = re.compile(r"^[A-Za-z0-9_.-]{1,48}$")
_VALID_SIDES = frozenset({"buy", "sell", "observe"})
_VALID_LEVELS = frozenset({"L1", "L2", "L3", "L4", "L5"})
_V3_TO_V2_DIRECTION = {
    "positive": "bullish",
    "negative": "bearish",
    "bullish": "bullish",
    "bearish": "bearish",
    "neutral": "neutral",
    "mixed": "mixed",
    "unknown": "unknown",
}
_V3_TO_V2_STATUS = {"needs_verification": "awaiting_verification"}
_VALID_ROW_STATUSES = frozenset({"selected", "eligible", "blocked"})
_VALID_OUTCOME_STATUSES = frozenset({"pending", "available", "unavailable"})
_VALID_GATE_STAGES = frozenset(
    {
        "passed_selected",
        "formula_not_met",
        "event_unconfirmed",
        "risk_downgraded_or_rejected",
        "top3_truncated",
    }
)
_FN_BUCKET_SET = frozenset(
    {
        "formula_not_met",
        "event_unconfirmed",
        "risk_downgraded_or_rejected",
        "top3_truncated",
    }
)
_BUILTIN_CANDIDATES = frozenset({"v2-baseline", "v2-no-f13-promotion"})


def _validate_safe_id(value: Any, label: str = "run_id") -> str:
    if type(value) is not str or not value or value != value.strip() or not _SAFE_ID_RE.fullmatch(value):
        raise Invalid(f"invalid_{label}:{value!r}")
    if value.startswith(".") or value.endswith(".") or ".." in value:
        raise Invalid(f"unsafe_{label}:{value!r}")
    return value


def _validate_record_kind(kind: Any, label: str = "record_kind") -> str:
    if type(kind) is not str or kind != kind.strip() or kind not in ALLOWED_RECORD_KINDS:
        raise Invalid(f"invalid_{label}:{kind!r}")
    return kind


def _parse_iso_date(value: Any, label: str = "trade_date") -> str:
    if type(value) is not str or len(value) != 10:
        raise Invalid(f"invalid_{label}:{value!r}")
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise Invalid(f"invalid_{label}:{value!r}") from exc
    if parsed.isoformat() != value:
        raise Invalid(f"invalid_{label}:{value!r}")
    return value


def _to_decimal_opt(value: Any) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        dec = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    if not dec.is_finite():
        return None
    return dec


def _positive_decimal_opt(value: Any) -> Decimal | None:
    dec = _to_decimal_opt(value)
    if dec is None or dec <= _ZERO:
        return None
    return dec


def _fmt_ratio(val: Decimal) -> str:
    if not val.is_finite():
        raise Invalid("nonfinite_eval_return")
    norm = val.normalize()
    exp = norm.as_tuple().exponent
    if isinstance(exp, int) and exp < -10:
        norm = norm.quantize(_RATIO_QUANT, rounding=ROUND_HALF_UP)
    text_val = decimal_to_str(norm)
    assert text_val is not None
    return text_val


def _fmt_fraction(val: Fraction) -> str:
    dec = Decimal(val.numerator) / Decimal(val.denominator)
    return _fmt_ratio(dec)


def _reject_nonfinite(token: str) -> Any:
    raise Invalid(f"nonfinite_json_constant:{token}")


def _strict_json_loads(raw_text: str) -> Any:
    try:
        return json.loads(raw_text, parse_constant=_reject_nonfinite)
    except Invalid:
        raise
    except ValueError as exc:
        raise Invalid("malformed_eval_json") from exc


def _build_eval_schema() -> str:
    stmts: list[str] = []
    for kind in ALLOWED_RECORD_KINDS:
        stmts.append(
            f"""
CREATE TABLE {kind}_eval_runs (
    run_id TEXT PRIMARY KEY,
    trade_date TEXT NOT NULL,
    as_of_utc TEXT NOT NULL,
    record_kind TEXT NOT NULL CHECK(record_kind = '{kind}'),
    input_record_kind TEXT NOT NULL,
    replay_tag TEXT NOT NULL,
    anchor_eligible_for_forward_stats INTEGER NOT NULL CHECK(anchor_eligible_for_forward_stats IN (0, 1)),
    taxonomy_version TEXT NOT NULL,
    thresholds_sha256 TEXT NOT NULL,
    v3_contract_fingerprint TEXT NOT NULL,
    content_fingerprint TEXT NOT NULL,
    baseline_arm_id TEXT NOT NULL,
    candidate_arm_id TEXT,
    top3_ranking_version TEXT NOT NULL,
    llm_posts_used INTEGER NOT NULL,
    eval_artifact_sha256 TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at_utc TEXT NOT NULL,
    run_payload_json TEXT NOT NULL
);
CREATE INDEX idx_{kind}_er_date ON {kind}_eval_runs(trade_date, as_of_utc);

CREATE TABLE {kind}_eval_sector_rows (
    run_id TEXT NOT NULL REFERENCES {kind}_eval_runs(run_id),
    arm_id TEXT NOT NULL,
    sector_code TEXT NOT NULL,
    name_zh TEXT NOT NULL,
    status TEXT NOT NULL,
    formula_eligible INTEGER NOT NULL CHECK(formula_eligible IN (0, 1)),
    pv_strength TEXT NOT NULL,
    max_allowed_level TEXT NOT NULL,
    risk_verdict TEXT NOT NULL,
    final_level TEXT NOT NULL,
    directional_side TEXT NOT NULL,
    in_top3 INTEGER NOT NULL CHECK(in_top3 IN (0, 1)),
    top3_rank INTEGER,
    buy_gate_stage TEXT NOT NULL,
    sell_gate_stage TEXT NOT NULL,
    gate_block_code TEXT,
    event_confirmed_count INTEGER NOT NULL,
    anchor_sector_close TEXT,
    anchor_bench_close TEXT,
    row_json TEXT NOT NULL,
    PRIMARY KEY (run_id, arm_id, sector_code)
);

CREATE TABLE {kind}_eval_outcomes (
    run_id TEXT NOT NULL REFERENCES {kind}_eval_runs(run_id),
    arm_id TEXT NOT NULL,
    sector_code TEXT NOT NULL,
    horizon INTEGER NOT NULL,
    target_trade_date TEXT,
    status TEXT NOT NULL,
    reason TEXT,
    sector_return TEXT,
    benchmark_return TEXT,
    excess_return TEXT,
    truth_buy INTEGER CHECK(truth_buy IN (0, 1)),
    truth_sell INTEGER CHECK(truth_sell IN (0, 1)),
    buy_confusion TEXT,
    sell_confusion TEXT,
    buy_fn_bucket TEXT,
    sell_fn_bucket TEXT,
    eligible_for_forward_stats INTEGER NOT NULL CHECK(eligible_for_forward_stats IN (0, 1)),
    settled_at_utc TEXT,
    observed_as_of_utc TEXT,
    outcome_json TEXT NOT NULL,
    PRIMARY KEY (run_id, arm_id, sector_code, horizon),
    FOREIGN KEY (run_id, arm_id, sector_code) REFERENCES {kind}_eval_sector_rows(run_id, arm_id, sector_code)
);
CREATE INDEX idx_{kind}_eo_settled ON {kind}_eval_outcomes(status, eligible_for_forward_stats, settled_at_utc);
"""
        )
    stmts.append(f"PRAGMA user_version={SCHEMA_VERSION};\nPRAGMA application_id={APPLICATION_ID};\n")
    return "\n".join(stmts)


SCHEMA = _build_eval_schema()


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
        raise Invalid("unrelated_or_unsupported_v3_eval_db")
    with closing(sqlite3.connect(":memory:")) as ref:
        ref.executescript(SCHEMA)
        if _schema_signature(conn) != _schema_signature(ref):
            raise Invalid("existing_v3_eval_store_schema_mismatch")
    if conn.execute("PRAGMA quick_check").fetchone()[0] != "ok":
        raise Invalid("existing_v3_eval_store_integrity_failure")


def _verify_existing_db(path: Path) -> bool:
    if not path.exists() or path.stat().st_size == 0:
        return False
    if _sidecar_bytes(path) > DATABASE_LIMIT:
        raise Invalid("v3_evaluation_store_size_limit")
    try:
        with closing(sqlite3.connect(_readonly_sqlite_uri(path), uri=True)) as existing:
            _verify_connection_schema(existing)
    except sqlite3.Error as exc:
        raise Invalid("existing_v3_eval_db_unreadable") from exc
    return True


class V3EvaluationStore:
    """256 MiB WAL SQLite evaluation ledger with physical table separation per record_kind."""

    def __init__(
        self,
        path: str | Path,
        *,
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
            raise Invalid(f"v3_evaluation_store_missing_readonly:{self.path}")
        if self.path.exists() and _sidecar_bytes(self.path) > DATABASE_LIMIT:
            raise Invalid("v3_evaluation_store_size_limit")
        exists = True if read_only else _verify_existing_db(self.path)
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
                raise Invalid("existing_v3_eval_db_unreadable") from exc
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
    def open_readonly(cls, path: str | Path, *, clock=None) -> V3EvaluationStore:
        """Open an existing V3EvaluationStore read-only without mutating WAL or directories."""
        return cls(path, clock=clock, read_only=True)

    def close(self) -> None:
        self.db.close()

    def __enter__(self) -> V3EvaluationStore:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def _assert_capacity(self) -> None:
        sidecar = _sidecar_bytes(self.path)
        page_bytes = int(self.db.execute("PRAGMA page_count").fetchone()[0]) * PAGE_SIZE
        if sidecar >= DATABASE_LIMIT or page_bytes >= DATABASE_LIMIT:
            raise Invalid("v3_evaluation_store_capacity_exceeded")

    def storage_stats(self) -> dict[str, Any]:
        total_bytes = _sidecar_bytes(self.path)
        page_count = int(self.db.execute("PRAGMA page_count").fetchone()[0])
        counts: dict[str, int] = {}
        for kind in ALLOWED_RECORD_KINDS:
            for suffix in ("eval_runs", "eval_sector_rows", "eval_outcomes"):
                tbl = f"{kind}_{suffix}"
                counts[tbl] = int(self.db.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0])
        return {
            "path": str(self.path),
            "total_bytes": total_bytes,
            "max_db_bytes": DATABASE_LIMIT,
            "page_count": page_count,
            "max_page_count": MAX_PAGE_COUNT,
            "utilization_ratio": round(total_bytes / DATABASE_LIMIT, 6),
            "row_counts": counts,
        }


@dataclass(frozen=True)
class FrozenV3EvalInputs:
    """Immutable point-in-time frozen snapshot and metadata shared across baseline & candidate arms."""

    run_id: str
    trade_date: str
    as_of_utc: str
    input_record_kind: str
    replay_tag: str
    allow_backfill_replay: bool
    anchor_eligible_for_forward_stats: bool
    taxonomy_version: str
    thresholds_sha256: str
    v3_contract_fingerprint: str
    content_fingerprint: str
    snapshot: Stage3InputSnapshot
    anchor_sector_closes: MappingProxyType[str, Decimal | None]
    anchor_bench_close: Decimal | None
    market_batch_lineage: MappingProxyType[str, Any]
    is_replay_contaminated: bool = False


@contextmanager
def _eval_advisory_lock(lock_path: str | Path, *, timeout_seconds: float = 5.0) -> Iterator[None]:
    """OS-released advisory lock (auto-released by kernel on abrupt process kill/crash)."""
    target = external_path(lock_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(target, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        if os.name == "nt" and os.fstat(fd).st_size == 0:
            try:
                os.write(fd, b" ")
            except OSError:
                pass
        deadline = time.monotonic() + max(0.1, float(timeout_seconds))
        while True:
            try:
                if os.name == "nt":
                    os.lseek(fd, 0, os.SEEK_SET)
                    msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                else:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except OSError:
                if time.monotonic() >= deadline:
                    raise Invalid(f"file_lock_timeout:{target.name}") from None
                time.sleep(0.02)
        try:
            yield
        finally:
            if os.name == "nt":
                try:
                    os.lseek(fd, 0, os.SEEK_SET)
                    msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
                except OSError:
                    pass
            else:
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError:
                    pass
    finally:
        os.close(fd)


@contextmanager
def _open_market_ro(
    market_source: str | Path | V3MarketStore,
    *,
    taxonomy: V2Taxonomy,
    contract: V3ExtensionContract,
) -> Iterator[V3MarketStore]:
    if isinstance(market_source, V3MarketStore):
        yield market_source
        return
    with V3MarketStore.open_readonly(market_source, taxonomy=taxonomy, contract=contract) as store:
        yield store


@contextmanager
def _open_event_ro(
    event_source: str | Path | V3EventStore,
    *,
    taxonomy: V2Taxonomy,
) -> Iterator[V3EventStore]:
    if isinstance(event_source, V3EventStore):
        yield event_source
        return
    with V3EventStore.open_readonly(event_source, taxonomy=taxonomy) as store:
        yield store


def _resolve_root_and_dbs(
    root: str | Path | None = None,
    *,
    market_db: str | Path | V3MarketStore | None = None,
    event_db: str | Path | V3EventStore | None = None,
    eval_db: str | Path | None = None,
) -> tuple[Path, str | Path | V3MarketStore, str | Path | V3EventStore, Path]:
    v3_root = external_v3_dir(root if root is not None else default_v3_data_dir())
    m_src: str | Path | V3MarketStore = market_db if market_db is not None else (v3_root / "v3_market.sqlite3")
    e_src: str | Path | V3EventStore = event_db if event_db is not None else (v3_root / "v3_events.sqlite3")
    ev_db = external_path(eval_db if eval_db is not None else (v3_root / "v3_evaluation.sqlite3"))
    return v3_root, m_src, e_src, ev_db


def _eval_run_dir(v3_root: Path, record_kind: str, run_id: str) -> Path:
    rk = _validate_record_kind(record_kind)
    rid = _validate_safe_id(run_id, "run_id")
    return external_v3_dir(v3_root / "runs" / rk / rid)


def _eval_lock_path(v3_root: Path, record_kind: str, run_id: str) -> Path:
    rk = _validate_record_kind(record_kind)
    rid = _validate_safe_id(run_id, "run_id")
    return external_path(v3_root / "locks" / f"eval_{rk}_{rid}.lock")


def freeze_inputs(
    *,
    run_id: str,
    trade_date: str,
    as_of_utc: str,
    market_store: str | Path | V3MarketStore,
    event_store: str | Path | V3EventStore,
    record_kind: str = "shadow",
    input_record_kind: str = "formal",
    allow_backfill_replay: bool = False,
    lookback_days: int = DEFAULT_LOOKBACK_DAYS,
    calendar: TradingCalendar | None = None,
    v2_contract: V2Contract | None = None,
    v2_taxonomy: V2Taxonomy | None = None,
    v3_contract: V3ExtensionContract | None = None,
) -> FrozenV3EvalInputs:
    """Reconstruct and freeze immutable V3 point-in-time inputs at unified `as_of_utc`."""
    rid = _validate_safe_id(run_id, "run_id")
    td = _parse_iso_date(trade_date, "trade_date")
    cutoff_utc = normalize_utc_key(as_of_utc)
    out_rk = _validate_record_kind(record_kind, "record_kind")
    in_rk = _validate_record_kind(input_record_kind, "input_record_kind")
    if type(allow_backfill_replay) is not bool:
        raise Invalid("allow_backfill_replay_must_be_bool")
    if allow_backfill_replay and out_rk != "replay":
        raise Invalid(f"backfill_replay_requires_replay_record_kind:{out_rk}")
    if type(lookback_days) is not int or lookback_days < 1:
        raise Invalid("invalid_lookback_days")

    tax = v2_taxonomy if v2_taxonomy is not None else load_v2_taxonomy()
    v2_con = v2_contract if v2_contract is not None else load_v2_contract()
    v3_con = v3_contract if v3_contract is not None else load_v3_extension_contract(
        v2_contract=v2_con,
        v2_taxonomy=tax,
    )
    cal = calendar if calendar is not None else load_v3_calendar()

    if not cal.covers_date(td):
        raise Invalid(f"calendar_out_of_bounds:{td}")
    if not cal.is_trading_day(td):
        raise Invalid(f"not_a_trading_day:{td}")

    eligible_cal_days = sorted(d for d in cal.trading_days if d <= td)
    aligned_dates = tuple(eligible_cal_days[-lookback_days:])
    warnings: list[str] = []
    if len(aligned_dates) < lookback_days:
        warnings.append("short_calendar_window_cold_start")

    bench_sym = str(v3_con.evaluation["benchmark_symbol"])
    th_sha = current_thresholds_sha256(v2_con)
    c_fp = v3_contract_fingerprint(v3_contract=v3_con, v2_contract=v2_con, v2_taxonomy=tax)

    market_by_date: dict[str, MarketDayRow] = {}
    benchmarks_temp: dict[str, dict[str, BenchmarkDayRow]] = {sym: {} for sym in tax.required_benchmarks}
    sector_panels_by_date: dict[str, SectorPanelDay] = {}
    batch_lineage: dict[str, Any] = {}
    any_backfill_replay = allow_backfill_replay
    anchor_snap: dict[str, Any] | None = None
    anchor_live_capture = False

    market_fp_rows: list[dict[str, Any]] = []
    with _open_market_ro(market_store, taxonomy=tax, contract=v3_con) as m_store:
        for d in aligned_dates:
            snap = m_store.load_market_snapshot_as_of(
                d,
                cutoff_utc,
                record_kind=in_rk,
                allow_backfill_replay=allow_backfill_replay,
            )
            if snap is None:
                continue
            if d == td:
                anchor_snap = snap
                anchor_live_capture = m_store.snapshot_has_live_capture_lineage(snap, cutoff_utc=cutoff_utc)
            if snap.get("replay_tag") == "backfill_assisted_replay":
                any_backfill_replay = True
            dom_meta = snap.get("domains", {})
            batch_lineage[d] = dom_meta
            core_meta = dom_meta.get("core_daily") or next(iter(dom_meta.values()), {})
            batch_id = str(core_meta.get("batch_id") or snap.get("core_batch_id") or f"v3_{d}")
            src_id = str(core_meta.get("source_id") or "v3_market_store")
            src_lic = str(core_meta.get("source_license") or "unknown")

            msum = snap.get("market_summary")
            if msum is not None:
                market_by_date[d] = MarketDayRow(
                    trade_date=d,
                    market_scope=str(msum["market_scope"]),
                    total_turnover_cny=_to_decimal_opt(msum.get("total_turnover_cny")),
                    turnover_status=str(msum["turnover_status"]),
                    total_volume_shares=_to_decimal_opt(msum.get("total_volume_shares")),
                    volume_status=str(msum["volume_status"]),
                    batch_id=batch_id,
                    source_id=src_id,
                    source_license=src_lic,
                )

            bench_fp_day: dict[str, Any] = {}
            for brow in snap.get("benchmarks", ()):
                sym = str(brow["symbol"])
                if sym not in benchmarks_temp:
                    continue
                close_dec = _positive_decimal_opt(brow.get("close"))
                pct_dec = _to_decimal_opt(brow.get("pct_change"))
                prev_dec = _positive_decimal_opt(brow.get("prev_close"))
                if pct_dec is None and close_dec is not None and prev_dec is not None:
                    pct_dec = (close_dec / prev_dec) - _ONE
                if close_dec is None or pct_dec is None:
                    if f"incomplete_benchmark_bar:{sym}" not in warnings:
                        warnings.append(f"incomplete_benchmark_bar:{sym}")
                    continue
                benchmarks_temp[sym][d] = BenchmarkDayRow(
                    trade_date=d,
                    symbol=sym,
                    close=close_dec,
                    prev_close=prev_dec,
                    pct_change=pct_dec,
                    turnover_cny=_to_decimal_opt(brow.get("turnover_cny")),
                    volume_shares=_to_decimal_opt(brow.get("volume_shares")),
                    batch_id=batch_id,
                    source_id=src_id,
                    source_license=src_lic,
                )
                bench_fp_day[sym] = {
                    "close": str(brow.get("close")),
                    "pct_change": str(brow.get("pct_change")),
                }

            sec_map: dict[str, SectorDayRow] = {}
            sec_fp_day: dict[str, Any] = {}
            expected_sec = len(tax.sectors)
            valid_sec = 0
            for srow in snap.get("sectors", ()):
                sc = str(srow["sector_code"])
                if str(srow.get("taxonomy_version") or tax.taxonomy_version) != tax.taxonomy_version:
                    continue
                close_dec = _positive_decimal_opt(srow.get("close"))
                pct_dec = _to_decimal_opt(srow.get("pct_change"))
                is_val = bool(srow.get("is_valid_for_coverage")) and close_dec is not None
                if is_val:
                    valid_sec += 1
                sec_map[sc] = SectorDayRow(
                    trade_date=d,
                    taxonomy_version=tax.taxonomy_version,
                    sector_code=sc,
                    close=close_dec,
                    pct_change=pct_dec,
                    turnover_cny=_to_decimal_opt(srow.get("turnover_cny")),
                    volume_shares=_to_decimal_opt(srow.get("volume_shares")),
                    is_valid_for_coverage=is_val,
                )
                sec_fp_day[sc] = {
                    "close": str(srow.get("close")),
                    "pct_change": str(srow.get("pct_change")),
                    "turnover_cny": str(srow.get("turnover_cny")),
                    "valid": is_val,
                }
            if sec_map:
                cov_dec = Decimal(valid_sec) / Decimal(expected_sec) if expected_sec > 0 else _ZERO
                sector_panels_by_date[d] = SectorPanelDay(
                    trade_date=d,
                    taxonomy_version=tax.taxonomy_version,
                    batch_id=batch_id,
                    source_id=src_id,
                    source_license=src_lic,
                    valid_sector_count=valid_sec,
                    expected_sector_count=expected_sec,
                    coverage_ratio=cov_dec,
                    sectors=MappingProxyType(sec_map),
                )

            market_fp_rows.append(
                {
                    "trade_date": d,
                    "domains": {
                        dk: {
                            "batch_id": dv.get("batch_id"),
                            "origin_kind": dv.get("origin_kind"),
                            "received_at_utc": dv.get("received_at_utc"),
                        }
                        for dk, dv in sorted(dom_meta.items())
                    },
                    "market_turnover": str(msum.get("total_turnover_cny")) if msum is not None else None,
                    "benchmarks": bench_fp_day,
                    "sectors": sec_fp_day,
                }
            )

        raw_macro = m_store.load_macro_series_as_of(cutoff_utc, record_kind=in_rk)

    macro_grouped: dict[str, list[dict[str, Any]]] = {}
    for mrow in raw_macro:
        macro_grouped.setdefault(str(mrow["series_id"]), []).append(mrow)
    macro_series: list[MacroSeriesInput] = []
    macro_fp: list[dict[str, Any]] = []
    for sid in sorted(macro_grouped):
        obs_rows = macro_grouped[sid]
        obs_objs: list[MacroObservation] = []
        for mr in obs_rows:
            val_dec = _to_decimal_opt(mr.get("value"))
            if val_dec is None:
                continue
            obs_objs.append(
                MacroObservation(
                    period=str(mr["period_key"]),
                    value=val_dec,
                    released_at_utc=str(mr["released_at_utc"]),
                    unit=str(mr["unit"]),
                )
            )
            macro_fp.append(
                {
                    "series_id": sid,
                    "period_key": mr["period_key"],
                    "value": str(mr["value"]),
                    "released_at_utc": mr["released_at_utc"],
                    "received_at_utc": mr["received_at_utc"],
                }
            )
        if obs_objs:
            lead = obs_rows[0]
            macro_series.append(
                MacroSeriesInput(
                    series_id=sid,
                    unit=str(lead["unit"]),
                    source_id=str(lead["source_id"]),
                    source_license=str(lead["source_license"]),
                    observations=tuple(obs_objs),
                )
            )

    pit_events: list[PointInTimeEvent] = []
    events_fp: list[dict[str, Any]] = []
    with _open_event_ro(event_store, taxonomy=tax) as e_store:
        raw_events = e_store.load_events_as_of(cutoff_utc, record_kind=in_rk, active_only=False)
        ack_rows = e_store.db.execute(
            """
            SELECT event_id, COUNT(*) AS cnt FROM v3_event_reminder_acks
            WHERE record_kind = ? AND broadcast_date <= ? AND acked_at_utc <= ?
            GROUP BY event_id
            """,
            (in_rk, td, cutoff_utc),
        ).fetchall()
        ack_counts = {str(r["event_id"]): int(r["cnt"]) for r in ack_rows}
        due_res = e_store.query_due_reminders(td, cal, as_of_utc=cutoff_utc, record_kind=in_rk)

        for ev in raw_events:
            eid = str(ev["event_id"])
            raw_status = str(ev["effective_status"])
            eff_status = _V3_TO_V2_STATUS.get(raw_status, raw_status)
            confirmed_anchor = ev.get("confirmed_anchor_utc")
            first_rec = str(ev["first_received_at_utc"])
            actual_ev_date = ev.get("actual_event_date")

            unverifiable = False
            unverifiable_reason: str | None = None
            anchor_utc: str | None = None
            if raw_status == "confirmed":
                if confirmed_anchor is None:
                    unverifiable = True
                    unverifiable_reason = "confirmed_timestamp_unverifiable_as_of"
                elif normalize_utc_key(confirmed_anchor) > cutoff_utc:
                    unverifiable = True
                    unverifiable_reason = "confirmed_anchor_after_cutoff"
                elif actual_ev_date is not None and str(actual_ev_date) > td:
                    unverifiable = True
                    unverifiable_reason = "future_actual_event_date"
                else:
                    norm_anchor = normalize_utc_key(confirmed_anchor)
                    anchor_utc = norm_anchor if instant(norm_anchor) >= instant(first_rec) else first_rec

            ev_refs = tuple(
                {
                    "evidence_id": str(er["evidence_id"]),
                    "source_id": str(er["source_id"]),
                    "source_license": str(er["source_license"]),
                    "received_at": str(er["received_at"]),
                    "published_at": str(er["published_at"]),
                    "run_id": str(er["run_id"]),
                }
                for er in ev.get("evidence", ())
            )
            imp_sectors = tuple(str(sc) for sc in ev.get("impact_sectors", ()))
            raw_dir = str(ev.get("direction") or "unknown")
            eff_dir = _V3_TO_V2_DIRECTION.get(raw_dir, "unknown")
            eff_conflict = bool(ev.get("effective_conflict")) or (raw_dir == "mixed")
            pit_events.append(
                PointInTimeEvent(
                    event_id=eid,
                    canonical_key=str(ev["canonical_key"]),
                    title=str(ev["title"]),
                    summary=str(ev["summary"]),
                    action=ev.get("action"),
                    impact_sectors=imp_sectors,
                    impact_level=str(ev["impact_level"]),
                    effective_date_precision=str(ev["effective_date_precision"]),
                    effective_event_date=ev.get("effective_event_date"),
                    effective_status=eff_status,
                    effective_conflict=eff_conflict,
                    first_received_at=first_rec,
                    confirmed_at_utc=normalize_utc_key(confirmed_anchor) if confirmed_anchor else None,
                    resonance_anchor_utc=anchor_utc,
                    effective_direction=eff_dir,
                    direction_source="v3_event_store",
                    point_in_time_note=None,
                    historical_state_unverifiable=unverifiable,
                    unverifiable_reason=unverifiable_reason,
                    reminder_ack_count_as_of=ack_counts.get(eid, 0),
                    evidence_refs=ev_refs,
                )
            )
            events_fp.append(
                {
                    "event_id": eid,
                    "revision": int(ev["revision"]),
                    "status": raw_status,
                    "direction": raw_dir,
                    "impact_level": str(ev["impact_level"]),
                    "impact_sectors": list(imp_sectors),
                    "confirmed_anchor_utc": confirmed_anchor,
                    "actual_event_date": actual_ev_date,
                    "has_conflict": eff_conflict,
                    "unverifiable": unverifiable,
                }
            )

    replay_tag = "backfill_assisted_replay" if any_backfill_replay else "point_in_time"
    bench_frozen = {sym: MappingProxyType(rows) for sym, rows in benchmarks_temp.items()}

    anchor_sector_closes: dict[str, Decimal | None] = {s.sector_code: None for s in tax.sectors}
    anchor_bench_close: Decimal | None = None
    if anchor_snap is not None:
        if replay_tag == "point_in_time" and not anchor_live_capture:
            warnings.append("anchor_not_live_capture")
        else:
            for srow in anchor_snap.get("sectors", ()):
                sc = str(srow["sector_code"])
                if sc in anchor_sector_closes and bool(srow.get("is_valid_for_coverage")):
                    anchor_sector_closes[sc] = _positive_decimal_opt(srow.get("close"))
            anchor_bench_row = benchmarks_temp.get(bench_sym, {}).get(td)
            anchor_bench_close = anchor_bench_row.close if anchor_bench_row is not None else None

    anchor_eligible = bool(
        out_rk == "formal"
        and in_rk == "formal"
        and replay_tag == "point_in_time"
        and anchor_snap is not None
        and anchor_snap.get("eligible_for_forward_stats")
        and anchor_live_capture
        and anchor_bench_close is not None
    )

    due_frozen = MappingProxyType(
        {
            "as_of_date": due_res["as_of_date"],
            "as_of_utc": due_res["as_of_utc"],
            "due_reminders": tuple(due_res["due_reminders"]),
            "due_today_verification": tuple(due_res["due_today_verification"]),
            "needs_verification": tuple(due_res["needs_verification"]),
            "overdue_pending_lifecycle": tuple(due_res["overdue_pending_lifecycle"]),
        }
    )

    snapshot = Stage3InputSnapshot(
        run_id=rid,
        trade_date=td,
        as_of_utc=cutoff_utc,
        taxonomy_version=tax.taxonomy_version,
        contract_version=v2_con.contract_version,
        market_history_note=f"v3_dual_layer_{in_rk}_{replay_tag}",
        calendar=cal,
        calendar_covers_trade_date=True,
        trade_date_is_trading_day=True,
        aligned_trading_dates=aligned_dates,
        market_by_date=MappingProxyType(market_by_date),
        benchmarks_by_symbol=MappingProxyType(bench_frozen),
        sector_panels_by_date=MappingProxyType(sector_panels_by_date),
        events_as_of=tuple(pit_events),
        due_reminders_as_of=due_frozen,
        macro_series=tuple(macro_series),
        snapshot_warnings=tuple(warnings),
    )

    content_fp = digest(
        {
            "schema_version": EVAL_SCHEMA_VERSION,
            "trade_date": td,
            "as_of_utc": cutoff_utc,
            "input_record_kind": in_rk,
            "replay_tag": replay_tag,
            "taxonomy_version": tax.taxonomy_version,
            "thresholds_sha256": th_sha,
            "v3_contract_fingerprint": c_fp,
            "aligned_trading_dates": list(aligned_dates),
            "market_fp_rows": market_fp_rows,
            "events_fp": events_fp,
            "macro_fp": macro_fp,
            "due_reminder_ids": [str(r["event_id"]) for r in due_res["due_reminders"]],
        }
    )

    return FrozenV3EvalInputs(
        run_id=rid,
        trade_date=td,
        as_of_utc=cutoff_utc,
        input_record_kind=in_rk,
        replay_tag=replay_tag,
        is_replay_contaminated=(replay_tag == "backfill_assisted_replay"),
        allow_backfill_replay=allow_backfill_replay,
        anchor_eligible_for_forward_stats=anchor_eligible,
        taxonomy_version=tax.taxonomy_version,
        thresholds_sha256=th_sha,
        v3_contract_fingerprint=c_fp,
        content_fingerprint=content_fp,
        snapshot=snapshot,
        anchor_sector_closes=MappingProxyType(anchor_sector_closes),
        anchor_bench_close=anchor_bench_close,
        market_batch_lineage=MappingProxyType(batch_lineage),
    )


def _rank_top3_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Apply fixed TOP3_RANKING_VERSION sorting deterministically across all 31 sector rows."""
    directional = [r for r in rows if r["directional_side"] in ("buy", "sell") and r["final_level"] in ("L1", "L2", "L4", "L5")]

    def _rank_key(item: dict[str, Any]) -> tuple[int, int, Decimal, str]:
        tier_rank = 0 if item["final_level"] in ("L1", "L5") else 1
        rs5 = _to_decimal_opt(item.get("f6_rs_5d"))
        if rs5 is None:
            return (tier_rank, 1, _ZERO, str(item["sector_code"]))
        return (tier_rank, 0, -abs(rs5), str(item["sector_code"]))

    sorted_dir = sorted(directional, key=_rank_key)
    rank_by_sector = {item["sector_code"]: idx + 1 for idx, item in enumerate(sorted_dir[:3])}

    final_rows: list[dict[str, Any]] = []
    for row in sorted(rows, key=lambda r: r["sector_code"]):
        sc = row["sector_code"]
        rk = rank_by_sector.get(sc)
        out = dict(row)
        if row["directional_side"] in ("buy", "sell") and row["final_level"] != "L3":
            if rk is not None:
                out["in_top3"] = True
                out["top3_rank"] = rk
                out["status"] = "selected"
            else:
                out["in_top3"] = False
                out["top3_rank"] = None
                out["status"] = "eligible"
        else:
            out["in_top3"] = False
            out["top3_rank"] = None
            out["status"] = "blocked"
        final_rows.append(out)
    return final_rows


def _gate_stage_for_side(
    *,
    side: str,
    pv_strength: str,
    has_missing_req: bool,
    has_qualified_bull: bool,
    has_qualified_bear: bool,
    risk_verdict: str,
    final_side: str,
    in_top3: bool,
) -> str:
    if side == final_side and in_top3:
        return "passed_selected"

    pv_ok = (
        not has_missing_req
        and (
            (side == "buy" and pv_strength in ("strong_bull", "bull"))
            or (side == "sell" and pv_strength in ("strong_bear", "bear"))
        )
    )
    if not pv_ok:
        return "formula_not_met"

    ev_conflict = has_qualified_bull and has_qualified_bear
    ev_ok = (not ev_conflict) and (has_qualified_bull if side == "buy" else has_qualified_bear)
    if not ev_ok:
        return "event_unconfirmed"

    if final_side != side or risk_verdict in ("DOWNGRADE_TO_OBSERVE", "REJECT"):
        return "risk_downgraded_or_rejected"

    return "top3_truncated"


def _adjudication_to_31_rows(
    *,
    adj_payload: Mapping[str, Any],
    frozen: FrozenV3EvalInputs,
    taxonomy: V2Taxonomy,
    risk_overrides: Mapping[str, Mapping[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    raw_rows: list[dict[str, Any]] = []
    by_sec = {str(a["sector_code"]): a for a in adj_payload.get("sector_adjudications", ())}
    for entry in taxonomy.sectors:
        sc = entry.sector_code
        if sc not in by_sec:
            raise Invalid(f"missing_sector_adjudication:{sc}")
        adj = by_sec[sc]
        pv = adj["price_volume_dimension"]
        evd = adj["event_dimension"]
        lock_reasons = list(adj.get("lock_reasons") or ())
        pv_strength = str(pv["strength"])
        has_missing_req = pv_strength == "unavailable" or any(str(r).startswith("missing_required_") for r in lock_reasons)
        qual_bull = list(evd.get("qualified_bull_events") or ())
        qual_bear = list(evd.get("qualified_bear_events") or ())
        max_level = str(adj["max_allowed_level"])
        base_side = str(adj["directional_side"])

        override = dict(risk_overrides.get(sc, {})) if risk_overrides else {}
        risk_verdict = str(override.get("risk_verdict") or "KEEP")
        final_level = str(override.get("final_level") or max_level)
        final_side = str(override.get("directional_side") or base_side)
        if final_level not in _VALID_LEVELS or final_side not in _VALID_SIDES:
            raise Invalid(f"invalid_final_sector_verdict:{sc}:{final_level}:{final_side}")
        if final_level == "L3":
            final_side = "observe"

        anchor_sec = frozen.anchor_sector_closes.get(sc)
        anchor_bench = frozen.anchor_bench_close

        raw_rows.append(
            {
                "sector_code": sc,
                "name_zh": entry.name_zh,
                "formula_eligible": (not has_missing_req) and pv_strength != "neutral",
                "pv_strength": pv_strength,
                "max_allowed_level": max_level,
                "risk_verdict": risk_verdict,
                "final_level": final_level,
                "directional_side": final_side,
                "f6_rs_5d": pv.get("f6_rs_5d"),
                "lock_reasons": lock_reasons,
                "tier_downgrade_reasons": list(adj.get("tier_downgrade_reasons") or ()),
                "gate_block_code": lock_reasons[0] if lock_reasons else None,
                "has_qualified_bull": bool(qual_bull),
                "has_qualified_bear": bool(qual_bear),
                "event_confirmed_count": len(qual_bull) + len(qual_bear),
                "anchor_sector_close": decimal_to_str(anchor_sec) if anchor_sec is not None else None,
                "anchor_bench_close": decimal_to_str(anchor_bench) if anchor_bench is not None else None,
            }
        )

    ranked = _rank_top3_rows(raw_rows)
    for row in ranked:
        has_missing_req = row["pv_strength"] == "unavailable" or any(
            str(r).startswith("missing_required_") for r in row["lock_reasons"]
        )
        row["buy_gate_stage"] = _gate_stage_for_side(
            side="buy",
            pv_strength=row["pv_strength"],
            has_missing_req=has_missing_req,
            has_qualified_bull=row["has_qualified_bull"],
            has_qualified_bear=row["has_qualified_bear"],
            risk_verdict=row["risk_verdict"],
            final_side=row["directional_side"],
            in_top3=bool(row["in_top3"]),
        )
        row["sell_gate_stage"] = _gate_stage_for_side(
            side="sell",
            pv_strength=row["pv_strength"],
            has_missing_req=has_missing_req,
            has_qualified_bull=row["has_qualified_bull"],
            has_qualified_bear=row["has_qualified_bear"],
            risk_verdict=row["risk_verdict"],
            final_side=row["directional_side"],
            in_top3=bool(row["in_top3"]),
        )
    return ranked


def build_formal_eval_rows_31(
    *,
    review_report: Mapping[str, Any],
    frozen: FrozenV3EvalInputs,
    taxonomy: V2Taxonomy | None = None,
) -> list[dict[str, Any]]:
    """Convert S5a review_report sector_rows_31 into validated S3 formal eval rows without re-ranking."""
    if not isinstance(review_report, Mapping):
        raise Invalid("review_report_must_be_mapping")
    if str(review_report.get("trade_date") or "") != frozen.trade_date:
        raise Invalid("formal_eval_trade_date_mismatch")
    rep_cutoff = normalize_utc_key(str(review_report.get("as_of_utc") or ""))
    if rep_cutoff != frozen.as_of_utc:
        raise Invalid("formal_eval_as_of_utc_mismatch")
    if str(review_report.get("content_fingerprint") or "") != frozen.content_fingerprint:
        raise Invalid("formal_eval_content_fingerprint_mismatch")

    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    raw_rows = review_report.get("sector_rows_31")
    if not isinstance(raw_rows, Sequence) or isinstance(raw_rows, (str, bytes)):
        raise Invalid("formal_eval_missing_sector_rows_31")
    s3_report = review_report.get("stage3_report")
    if not isinstance(s3_report, Mapping):
        raise Invalid("formal_eval_missing_stage3_report")

    review_by_code: dict[str, Mapping[str, Any]] = {}
    for raw in raw_rows:
        if not isinstance(raw, Mapping):
            raise Invalid("formal_eval_sector_row_not_mapping")
        sc = str(raw.get("sector_code") or "")
        if sc in review_by_code:
            raise Invalid(f"duplicate_formal_review_sector:{sc}")
        review_by_code[sc] = raw

    adj_by_code: dict[str, Mapping[str, Any]] = {}
    for adj in s3_report.get("sector_adjudications", ()):
        if not isinstance(adj, Mapping):
            raise Invalid("formal_eval_adjudication_not_mapping")
        sc = str(adj.get("sector_code") or "")
        adj_by_code[sc] = adj

    seen_ranks: set[int] = set()
    rows_out: list[dict[str, Any]] = []
    for entry in tax.sectors:
        sc = entry.sector_code
        if sc not in review_by_code:
            raise Invalid(f"missing_formal_review_sector:{sc}")
        if sc not in adj_by_code:
            raise Invalid(f"missing_sector_adjudication:{sc}")
        rrow = review_by_code[sc]
        adj = adj_by_code[sc]
        pv = adj["price_volume_dimension"]
        evd = adj["event_dimension"]
        lock_reasons = list(adj.get("lock_reasons") or ())
        gate_reasons = [str(x) for x in (rrow.get("gate_reasons") or ())]
        pv_strength = str(pv["strength"])
        has_missing_req = pv_strength == "unavailable" or any(
            str(r).startswith("missing_required_") for r in lock_reasons
        )
        qual_bull = list(evd.get("qualified_bull_events") or ())
        qual_bear = list(evd.get("qualified_bear_events") or ())
        max_level = str(adj["max_allowed_level"])
        base_side = str(adj["directional_side"])

        final_level = str(rrow.get("final_level") or "")
        final_side = str(rrow.get("directional_side") or "")
        if final_level not in _VALID_LEVELS or final_side not in _VALID_SIDES:
            raise Invalid(f"invalid_formal_sector_verdict:{sc}:{final_level}:{final_side}")
        if (final_level == "L3") != (final_side == "observe"):
            raise Invalid(f"inconsistent_formal_level_side:{sc}:{final_level}:{final_side}")
        if final_level in ("L1", "L2") and final_side != "buy":
            raise Invalid(f"inconsistent_formal_buy_side:{sc}:{final_level}:{final_side}")
        if final_level in ("L4", "L5") and final_side != "sell":
            raise Invalid(f"inconsistent_formal_sell_side:{sc}:{final_level}:{final_side}")
        # Enforce pre-LLM S3 max_allowed_level hard cap (P2-2)
        if final_level != "L3":
            if max_level == "L3" or final_side != base_side:
                raise Invalid(f"formal_level_exceeds_s3_cap:{sc}:{final_level}>{max_level}")
            level_strength = {"L3": 0, "L2": 1, "L4": 1, "L1": 2, "L5": 2}
            if level_strength[final_level] > level_strength[max_level]:
                raise Invalid(f"formal_level_exceeds_s3_strength:{sc}:{final_level}>{max_level}")

        in_top3 = bool(rrow.get("in_top3"))
        top3_rank = rrow.get("top3_rank")
        status = str(rrow.get("status") or "")
        if status not in _VALID_ROW_STATUSES:
            raise Invalid(f"invalid_formal_row_status:{sc}:{status}")
        if in_top3:
            if final_side == "observe" or status != "selected":
                raise Invalid(f"invalid_formal_top3_row:{sc}:{status}:{final_side}")
            if type(top3_rank) is not int or top3_rank not in (1, 2, 3):
                raise Invalid(f"invalid_formal_top3_rank:{sc}:{top3_rank!r}")
            if top3_rank in seen_ranks:
                raise Invalid(f"duplicate_formal_top3_rank:{top3_rank}")
            seen_ranks.add(top3_rank)
        else:
            if top3_rank is not None:
                raise Invalid(f"non_top3_has_rank:{sc}:{top3_rank!r}")
            if status == "selected":
                raise Invalid(f"non_top3_marked_selected:{sc}")

        risk_verdict = str(rrow.get("risk_verdict") or "KEEP")
        s5a_gate_stage = str(rrow.get("gate_stage") or "")
        anchor_sec = frozen.anchor_sector_closes.get(sc)
        anchor_bench = frozen.anchor_bench_close

        def _formal_side_gate_stage(side: str) -> str:
            effective_verdict = (
                "DOWNGRADE_TO_OBSERVE"
                if (
                    risk_verdict in ("DOWNGRADE_TO_OBSERVE", "REJECT", "RISK_ABSENT")
                    or s5a_gate_stage == "risk_downgraded_or_rejected"
                    or "role2_event_verdict_removed_last_catalyst" in gate_reasons
                )
                else risk_verdict
            )
            stage = _gate_stage_for_side(
                side=side,
                pv_strength=pv_strength,
                has_missing_req=has_missing_req,
                has_qualified_bull=bool(qual_bull),
                has_qualified_bear=bool(qual_bear),
                risk_verdict=effective_verdict,
                final_side=final_side,
                in_top3=in_top3,
            )
            if (
                stage == "risk_downgraded_or_rejected"
                and risk_verdict == "NOT_PROPOSED"
                and s5a_gate_stage == "top3_truncated"
                and side == base_side
                and "role2_event_verdict_removed_last_catalyst" not in gate_reasons
            ):
                return "top3_truncated"
            return stage

        gate_block_code = (
            lock_reasons[0]
            if lock_reasons
            else (gate_reasons[0] if (status != "selected" and gate_reasons) else None)
        )
        rows_out.append(
            {
                "sector_code": sc,
                "name_zh": entry.name_zh,
                "status": status,
                "formula_eligible": (not has_missing_req) and pv_strength != "neutral",
                "pv_strength": pv_strength,
                "max_allowed_level": max_level,
                "effective_s3_cap_after_r2": str(rrow.get("effective_s3_cap_after_r2") or max_level),
                "risk_verdict": risk_verdict,
                "final_level": final_level,
                "directional_side": final_side,
                "in_top3": in_top3,
                "top3_rank": top3_rank,
                "f6_rs_5d": pv.get("f6_rs_5d"),
                "lock_reasons": lock_reasons,
                "gate_reasons": gate_reasons,
                "tier_downgrade_reasons": list(adj.get("tier_downgrade_reasons") or ()),
                "gate_block_code": gate_block_code,
                "has_qualified_bull": bool(qual_bull),
                "has_qualified_bear": bool(qual_bear),
                "event_confirmed_count": len(qual_bull) + len(qual_bear),
                "buy_gate_stage": _formal_side_gate_stage("buy"),
                "sell_gate_stage": _formal_side_gate_stage("sell"),
                "anchor_sector_close": decimal_to_str(anchor_sec) if anchor_sec is not None else None,
                "anchor_bench_close": decimal_to_str(anchor_bench) if anchor_bench is not None else None,
                "ranking_version": FORMAL_TOP3_RANKING_VERSION,
            }
        )

    return _validate_sector_rows_31(rows_out, tax)


def _apply_builtin_candidate(
    candidate_id: str,
    baseline_adj: Mapping[str, Any],
) -> dict[str, Any]:
    if candidate_id not in _BUILTIN_CANDIDATES:
        raise Invalid(f"unsupported_shadow_candidate:{candidate_id}")
    copied = json.loads(json.dumps(dict(baseline_adj), ensure_ascii=False))
    if candidate_id == "v2-baseline":
        return copied
    for adj in copied["sector_adjudications"]:
        if adj["max_allowed_level"] == "L1":
            adj["max_allowed_level"] = "L2"
            adj["tier_downgrade_reasons"] = list(adj.get("tier_downgrade_reasons") or ()) + [
                "candidate_disabled_f13_promotion"
            ]
        elif adj["max_allowed_level"] == "L5":
            adj["max_allowed_level"] = "L4"
            adj["tier_downgrade_reasons"] = list(adj.get("tier_downgrade_reasons") or ()) + [
                "candidate_disabled_f13_promotion"
            ]
    return copied


def _validate_sector_rows_31(rows: Sequence[Mapping[str, Any]], taxonomy: V2Taxonomy) -> list[dict[str, Any]]:
    expected = {s.sector_code: s.name_zh for s in taxonomy.sectors}
    seen: set[str] = set()
    clean: list[dict[str, Any]] = []
    for raw in rows:
        sc = str(raw.get("sector_code") or "")
        if sc not in expected:
            raise Invalid(f"unknown_eval_sector_code:{sc}")
        if sc in seen:
            raise Invalid(f"duplicate_eval_sector_code:{sc}")
        seen.add(sc)
        status = str(raw.get("status") or "")
        if status not in _VALID_ROW_STATUSES:
            raise Invalid(f"invalid_sector_eval_status:{sc}:{status}")
        fl = str(raw.get("final_level") or "")
        ds = str(raw.get("directional_side") or "")
        if fl not in _VALID_LEVELS or ds not in _VALID_SIDES:
            raise Invalid(f"invalid_eval_verdict:{sc}:{fl}:{ds}")
        in_top3 = bool(raw.get("in_top3"))
        if in_top3 and ds == "observe":
            raise Invalid(f"observe_cannot_be_in_top3:{sc}")
        buy_stage = str(raw.get("buy_gate_stage") or "")
        sell_stage = str(raw.get("sell_gate_stage") or "")
        if buy_stage not in _VALID_GATE_STAGES or sell_stage not in _VALID_GATE_STAGES:
            raise Invalid(f"invalid_gate_stage:{sc}:{buy_stage}:{sell_stage}")
        clean.append(dict(raw, name_zh=expected[sc]))
    if len(seen) != len(expected):
        missing = sorted(set(expected) - seen)
        raise Invalid(f"incomplete_eval_universe_31:{missing[0]}")
    if sum(1 for r in clean if r["in_top3"]) > 3:
        raise Invalid("top3_count_exceeds_3")
    return sorted(clean, key=lambda r: r["sector_code"])


def _initial_outcome_slot(
    *,
    run_id: str,
    arm_id: str,
    sector_code: str,
    horizon: int,
    target_trade_date: str | None,
) -> dict[str, Any]:
    if target_trade_date is None:
        return {
            "run_id": run_id,
            "arm_id": arm_id,
            "sector_code": sector_code,
            "horizon": horizon,
            "target_trade_date": None,
            "status": "unavailable",
            "reason": "insufficient_calendar_coverage",
            "sector_return": None,
            "benchmark_return": None,
            "excess_return": None,
            "truth_buy": None,
            "truth_sell": None,
            "buy_confusion": None,
            "sell_confusion": None,
            "buy_fn_bucket": None,
            "sell_fn_bucket": None,
            "eligible_for_forward_stats": False,
            "settled_at_utc": None,
            "observed_as_of_utc": None,
        }
    return {
        "run_id": run_id,
        "arm_id": arm_id,
        "sector_code": sector_code,
        "horizon": horizon,
        "target_trade_date": target_trade_date,
        "status": "pending",
        "reason": "not_matured",
        "sector_return": None,
        "benchmark_return": None,
        "excess_return": None,
        "truth_buy": None,
        "truth_sell": None,
        "buy_confusion": None,
        "sell_confusion": None,
        "buy_fn_bucket": None,
        "sell_fn_bucket": None,
        "eligible_for_forward_stats": False,
        "settled_at_utc": None,
        "observed_as_of_utc": None,
    }


def _export_run_artifacts_under_lock(
    *,
    store: V3EvaluationStore,
    v3_root: Path,
    record_kind: str,
    run_id: str,
) -> tuple[Path, Path]:
    run_row = store.db.execute(
        f"SELECT * FROM {record_kind}_eval_runs WHERE run_id = ?",
        (run_id,),
    ).fetchone()
    if run_row is None:
        raise Invalid(f"eval_run_not_found:{record_kind}:{run_id}")

    rdir = _eval_run_dir(v3_root, record_kind, run_id)
    rdir.mkdir(parents=True, exist_ok=True)
    eval_path = rdir / "run.eval.json"
    expected_sha = str(run_row["eval_artifact_sha256"])
    run_payload = _strict_json_loads(run_row["run_payload_json"])
    canonical_bytes = (
        json.dumps(run_payload, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False) + "\n"
    ).encode("utf-8")
    if hashlib.sha256(canonical_bytes).hexdigest() != expected_sha:
        raise Invalid(f"eval_db_payload_sha_mismatch:{record_kind}:{run_id}")

    if eval_path.exists():
        disk_sha = hashlib.sha256(eval_path.read_bytes()).hexdigest()
        if disk_sha != expected_sha:
            raise Invalid(f"eval_artifact_tampered_or_conflict:{eval_path}")
    else:
        atomic_write_bytes(eval_path, canonical_bytes)

    outcome_rows = store.db.execute(
        f"""
        SELECT * FROM {record_kind}_eval_outcomes
        WHERE run_id = ?
        ORDER BY arm_id ASC, horizon ASC, sector_code ASC
        """,
        (run_id,),
    ).fetchall()
    outcomes_by_arm: dict[str, list[dict[str, Any]]] = {}
    for row in outcome_rows:
        arm = str(row["arm_id"])
        outcomes_by_arm.setdefault(arm, []).append(_strict_json_loads(row["outcome_json"]))

    summary_doc = _compute_summary_from_store(store, record_kind=record_kind, run_id=run_id)
    outcomes_payload = {
        "schema_version": EVAL_SCHEMA_VERSION,
        "run_id": run_id,
        "record_kind": record_kind,
        "replay_tag": str(run_row["replay_tag"]),
        "is_replay_contaminated": (str(run_row["replay_tag"]) == "backfill_assisted_replay"),
        "eval_artifact_sha256": expected_sha,
        "arms": outcomes_by_arm,
        "summary": summary_doc,
    }
    outcomes_path = rdir / "eval_outcomes.json"
    atomic_write_json(outcomes_path, outcomes_payload)
    return eval_path, outcomes_path


def record_evaluation(
    *,
    frozen: FrozenV3EvalInputs,
    arms: Mapping[str, Sequence[Mapping[str, Any]]],
    record_kind: str = "shadow",
    llm_posts_used: int = 0,
    candidate_arm_id: str | None = None,
    baseline_arm_id: str = "v2_baseline",
    ranking_version: str = TOP3_RANKING_VERSION,
    root: str | Path | None = None,
    eval_db: str | Path | None = None,
    calendar: TradingCalendar | None = None,
    v2_taxonomy: V2Taxonomy | None = None,
    v3_contract: V3ExtensionContract | None = None,
) -> dict[str, Any]:
    """Persist frozen 31-sector evaluations under per-kind table & dir isolation with advisory locking."""
    rk = _validate_record_kind(record_kind, "record_kind")
    rank_ver = _validate_safe_id(ranking_version, "ranking_version")
    if frozen.allow_backfill_replay and rk != "replay":
        raise Invalid(f"backfill_replay_requires_replay_record_kind:{rk}")
    if type(llm_posts_used) is not int or llm_posts_used < 0:
        raise Invalid(f"invalid_llm_posts_used:{llm_posts_used}")
    if rk == "shadow" and llm_posts_used != 0:
        raise Invalid(f"shadow_llm_posts_forbidden:{llm_posts_used}")
    if baseline_arm_id not in arms:
        raise Invalid(f"missing_baseline_arm:{baseline_arm_id}")
    if candidate_arm_id is not None and candidate_arm_id not in arms:
        raise Invalid(f"missing_candidate_arm:{candidate_arm_id}")

    tax = v2_taxonomy if v2_taxonomy is not None else load_v2_taxonomy()
    v3_con = v3_contract if v3_contract is not None else load_v3_extension_contract(v2_taxonomy=tax)
    cal = calendar if calendar is not None else load_v3_calendar()
    horizons = tuple(int(h) for h in v3_con.evaluation["horizons"])
    v3_root, _, _, ev_db_path = _resolve_root_and_dbs(root, eval_db=eval_db)

    clean_arms: dict[str, list[dict[str, Any]]] = {}
    for arm_name, raw_rows in sorted(arms.items()):
        aid = _validate_safe_id(arm_name, "arm_id")
        validated_rows = _validate_sector_rows_31(raw_rows, tax)
        for row in validated_rows:
            sc = str(row["sector_code"])
            f_sec = frozen.anchor_sector_closes.get(sc)
            raw_sec = row.get("anchor_sector_close")
            if f_sec is None:
                if raw_sec is not None:
                    raise Invalid(f"anchor_sector_close_mismatch:{aid}:{sc}:{raw_sec!r}!=None")
            else:
                got_sec = _positive_decimal_opt(raw_sec)
                if got_sec is None or got_sec != f_sec:
                    raise Invalid(f"anchor_sector_close_mismatch:{aid}:{sc}:{raw_sec!r}!={f_sec}")
            f_bench = frozen.anchor_bench_close
            raw_bench = row.get("anchor_bench_close")
            if f_bench is None:
                if raw_bench is not None:
                    raise Invalid(f"anchor_bench_close_mismatch:{aid}:{sc}:{raw_bench!r}!=None")
            else:
                got_bench = _positive_decimal_opt(raw_bench)
                if got_bench is None or got_bench != f_bench:
                    raise Invalid(f"anchor_bench_close_mismatch:{aid}:{sc}:{raw_bench!r}!={f_bench}")
        clean_arms[aid] = validated_rows

    future_days = sorted(d for d in cal.trading_days if d > frozen.trade_date)
    target_by_h = {
        h: (future_days[h - 1] if len(future_days) >= h else None)
        for h in horizons
    }

    payload = {
        "schema_version": EVAL_SCHEMA_VERSION,
        "run_id": frozen.run_id,
        "trade_date": frozen.trade_date,
        "as_of_utc": frozen.as_of_utc,
        "record_kind": rk,
        "input_record_kind": frozen.input_record_kind,
        "replay_tag": frozen.replay_tag,
        "is_replay_contaminated": frozen.is_replay_contaminated,
        "anchor_eligible_for_forward_stats": frozen.anchor_eligible_for_forward_stats,
        "taxonomy_version": frozen.taxonomy_version,
        "thresholds_sha256": frozen.thresholds_sha256,
        "v3_contract_fingerprint": frozen.v3_contract_fingerprint,
        "content_fingerprint": frozen.content_fingerprint,
        "baseline_arm_id": baseline_arm_id,
        "candidate_arm_id": candidate_arm_id,
        "top3_ranking_version": rank_ver,
        "llm_posts_used": llm_posts_used,
        "target_dates_by_horizon": {f"T+{h}": target_by_h[h] for h in horizons},
        "arms": {
            aid: {
                "selected_top3": [r["sector_code"] for r in rows if r["in_top3"]],
                "rows": rows,
            }
            for aid, rows in clean_arms.items()
        },
    }
    raw_bytes = (
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False) + "\n"
    ).encode("utf-8")
    artifact_sha = hashlib.sha256(raw_bytes).hexdigest()
    payload_str = raw_bytes.decode("utf-8")

    lock_p = _eval_lock_path(v3_root, rk, frozen.run_id)
    with _eval_advisory_lock(lock_p):
        with V3EvaluationStore(ev_db_path) as store:
            store._assert_capacity()
            existing = store.db.execute(
                f"SELECT content_fingerprint, eval_artifact_sha256 FROM {rk}_eval_runs WHERE run_id = ?",
                (frozen.run_id,),
            ).fetchone()
            if existing is not None:
                if (
                    str(existing["content_fingerprint"]) != frozen.content_fingerprint
                    or str(existing["eval_artifact_sha256"]) != artifact_sha
                ):
                    raise Invalid(f"eval_run_id_content_conflict:{rk}:{frozen.run_id}")
                eval_path, outcomes_path = _export_run_artifacts_under_lock(
                    store=store,
                    v3_root=v3_root,
                    record_kind=rk,
                    run_id=frozen.run_id,
                )
                return {
                    "status": "IDEMPOTENT_EXISTING",
                    "run_id": frozen.run_id,
                    "record_kind": rk,
                    "replay_tag": frozen.replay_tag,
                    "is_replay_contaminated": frozen.is_replay_contaminated,
                    "content_fingerprint": frozen.content_fingerprint,
                    "eval_artifact_sha256": artifact_sha,
                    "eval_json_path": str(eval_path),
                    "outcomes_json_path": str(outcomes_path),
                }

            now_utc = normalize_utc_key(store.clock())
            store.db.execute("BEGIN IMMEDIATE")
            try:
                store.db.execute(
                    f"""
                    INSERT INTO {rk}_eval_runs (
                        run_id, trade_date, as_of_utc, record_kind, input_record_kind,
                        replay_tag, anchor_eligible_for_forward_stats, taxonomy_version,
                        thresholds_sha256, v3_contract_fingerprint, content_fingerprint,
                        baseline_arm_id, candidate_arm_id, top3_ranking_version, llm_posts_used,
                        eval_artifact_sha256, status, created_at_utc, run_payload_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        frozen.run_id,
                        frozen.trade_date,
                        frozen.as_of_utc,
                        rk,
                        frozen.input_record_kind,
                        frozen.replay_tag,
                        1 if frozen.anchor_eligible_for_forward_stats else 0,
                        frozen.taxonomy_version,
                        frozen.thresholds_sha256,
                        frozen.v3_contract_fingerprint,
                        frozen.content_fingerprint,
                        baseline_arm_id,
                        candidate_arm_id,
                        rank_ver,
                        llm_posts_used,
                        artifact_sha,
                        "frozen",
                        now_utc,
                        payload_str,
                    ),
                )
                for aid, rows in clean_arms.items():
                    for row in rows:
                        row_json = json.dumps(row, ensure_ascii=False, sort_keys=True, allow_nan=False)
                        store.db.execute(
                            f"""
                            INSERT INTO {rk}_eval_sector_rows (
                                run_id, arm_id, sector_code, name_zh, status, formula_eligible,
                                pv_strength, max_allowed_level, risk_verdict, final_level,
                                directional_side, in_top3, top3_rank, buy_gate_stage, sell_gate_stage,
                                gate_block_code, event_confirmed_count, anchor_sector_close,
                                anchor_bench_close, row_json
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                frozen.run_id,
                                aid,
                                row["sector_code"],
                                row["name_zh"],
                                row["status"],
                                1 if row["formula_eligible"] else 0,
                                row["pv_strength"],
                                row["max_allowed_level"],
                                row["risk_verdict"],
                                row["final_level"],
                                row["directional_side"],
                                1 if row["in_top3"] else 0,
                                row["top3_rank"],
                                row["buy_gate_stage"],
                                row["sell_gate_stage"],
                                row.get("gate_block_code"),
                                int(row.get("event_confirmed_count", 0)),
                                row.get("anchor_sector_close"),
                                row.get("anchor_bench_close"),
                                row_json,
                            ),
                        )
                        for h in horizons:
                            slot = _initial_outcome_slot(
                                run_id=frozen.run_id,
                                arm_id=aid,
                                sector_code=row["sector_code"],
                                horizon=h,
                                target_trade_date=target_by_h[h],
                            )
                            store.db.execute(
                                f"""
                                INSERT INTO {rk}_eval_outcomes (
                                    run_id, arm_id, sector_code, horizon, target_trade_date,
                                    status, reason, sector_return, benchmark_return, excess_return,
                                    truth_buy, truth_sell, buy_confusion, sell_confusion,
                                    buy_fn_bucket, sell_fn_bucket, eligible_for_forward_stats,
                                    settled_at_utc, observed_as_of_utc, outcome_json
                                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                                """,
                                (
                                    frozen.run_id,
                                    aid,
                                    row["sector_code"],
                                    h,
                                    slot["target_trade_date"],
                                    slot["status"],
                                    slot["reason"],
                                    None,
                                    None,
                                    None,
                                    None,
                                    None,
                                    None,
                                    None,
                                    None,
                                    None,
                                    0,
                                    None,
                                    None,
                                    json.dumps(slot, ensure_ascii=False, sort_keys=True, allow_nan=False),
                                ),
                            )
                store._assert_capacity()
                store.db.execute("COMMIT")
            except Exception:
                if store.db.in_transaction:
                    store.db.execute("ROLLBACK")
                raise

            eval_path, outcomes_path = _export_run_artifacts_under_lock(
                store=store,
                v3_root=v3_root,
                record_kind=rk,
                run_id=frozen.run_id,
            )

    return {
        "status": "RECORDED",
        "run_id": frozen.run_id,
        "record_kind": rk,
        "replay_tag": frozen.replay_tag,
        "is_replay_contaminated": frozen.is_replay_contaminated,
        "content_fingerprint": frozen.content_fingerprint,
        "eval_artifact_sha256": artifact_sha,
        "eval_json_path": str(eval_path),
        "outcomes_json_path": str(outcomes_path),
    }


def run_shadow_evaluation(
    *,
    run_id: str,
    trade_date: str,
    as_of_utc: str,
    root: str | Path | None = None,
    market_db: str | Path | V3MarketStore | None = None,
    event_db: str | Path | V3EventStore | None = None,
    eval_db: str | Path | None = None,
    candidate: str = "v2-no-f13-promotion",
    candidate_fn: Callable[[FrozenV3EvalInputs, Stage3FormulaBundle, dict[str, Any]], dict[str, Any]] | None = None,
    record_kind: str = "shadow",
    input_record_kind: str = "formal",
    allow_backfill_replay: bool = False,
    calendar: TradingCalendar | None = None,
) -> dict[str, Any]:
    """Run deterministic 0-LLM baseline + candidate ablation on shared frozen V3 inputs."""
    rk = _validate_record_kind(record_kind, "record_kind")
    if rk == "formal":
        raise Invalid("shadow_comparator_cannot_write_formal_partition")
    v3_root, m_src, e_src, ev_db = _resolve_root_and_dbs(
        root,
        market_db=market_db,
        event_db=event_db,
        eval_db=eval_db,
    )
    tax = load_v2_taxonomy()
    v2_con = load_v2_contract()
    v3_con = load_v3_extension_contract(v2_contract=v2_con, v2_taxonomy=tax)
    cal = calendar if calendar is not None else load_v3_calendar()

    frozen = freeze_inputs(
        run_id=run_id,
        trade_date=trade_date,
        as_of_utc=as_of_utc,
        market_store=m_src,
        event_store=e_src,
        record_kind=rk,
        input_record_kind=input_record_kind,
        allow_backfill_replay=allow_backfill_replay,
        calendar=cal,
        v2_contract=v2_con,
        v2_taxonomy=tax,
        v3_contract=v3_con,
    )

    bundle = evaluate_all_formulas(frozen.snapshot, contract=v2_con, taxonomy=tax)
    baseline_adj = adjudicate_stage3(frozen.snapshot, bundle, contract=v2_con, taxonomy=tax)
    baseline_rows = _adjudication_to_31_rows(adj_payload=baseline_adj, frozen=frozen, taxonomy=tax)

    if candidate_fn is not None:
        cand_id = _validate_safe_id(candidate, "candidate")
        cand_adj = candidate_fn(frozen, bundle, baseline_adj)
    else:
        cand_id = candidate
        cand_adj = _apply_builtin_candidate(cand_id, baseline_adj)
    cand_rows = _adjudication_to_31_rows(adj_payload=cand_adj, frozen=frozen, taxonomy=tax)

    arms_map = {"v2_baseline": baseline_rows}
    if cand_id == "v2_baseline":
        cand_arm = "v2_baseline_copy"
    else:
        cand_arm = cand_id
    arms_map[cand_arm] = cand_rows

    rec_res = record_evaluation(
        frozen=frozen,
        arms=arms_map,
        record_kind=rk,
        llm_posts_used=0,
        baseline_arm_id="v2_baseline",
        candidate_arm_id=cand_arm,
        root=v3_root,
        eval_db=ev_db,
        calendar=cal,
        v2_taxonomy=tax,
        v3_contract=v3_con,
    )
    return {
        **rec_res,
        "candidate_arm_id": cand_arm,
        "llm_posts_used": 0,
        "summary": summarize_evaluation(
            root=v3_root,
            record_kind=rk,
            run_id=frozen.run_id,
            eval_db=ev_db,
            as_of_utc=frozen.as_of_utc,
        ),
    }


def _confusion_cell(predicted: bool, truth: bool) -> str:
    if predicted and truth:
        return "TP"
    if predicted and not truth:
        return "FP"
    if (not predicted) and (not truth):
        return "TN"
    return "FN"


def settle_outcomes(
    *,
    run_id: str,
    as_of_utc: str,
    record_kind: str = "shadow",
    root: str | Path | None = None,
    market_db: str | Path | V3MarketStore | None = None,
    eval_db: str | Path | None = None,
    allow_backfill_replay: bool = False,
    calendar: TradingCalendar | None = None,
) -> dict[str, Any]:
    """Settle T+1/T+3/T+5 objective excess-return outcomes under lock with idempotent available protection."""
    rk = _validate_record_kind(record_kind, "record_kind")
    rid = _validate_safe_id(run_id, "run_id")
    cutoff_utc = normalize_utc_key(as_of_utc)
    if type(allow_backfill_replay) is not bool:
        raise Invalid("allow_backfill_replay_must_be_bool")
    if allow_backfill_replay and rk != "replay":
        raise Invalid(f"backfill_replay_requires_replay_record_kind:{rk}")

    tax = load_v2_taxonomy()
    v3_con = load_v3_extension_contract(v2_taxonomy=tax)
    cal = calendar if calendar is not None else load_v3_calendar()
    bench_sym = str(v3_con.evaluation["benchmark_symbol"])
    buy_min = Decimal(str(v3_con.evaluation["truth_buy_excess_min"]))
    sell_max = Decimal(str(v3_con.evaluation["truth_sell_excess_max"]))
    horizons = tuple(int(h) for h in v3_con.evaluation["horizons"])
    v3_root, m_src, _, ev_db = _resolve_root_and_dbs(root, market_db=market_db, eval_db=eval_db)

    lock_p = _eval_lock_path(v3_root, rk, rid)
    with _eval_advisory_lock(lock_p):
        with V3EvaluationStore(ev_db) as store:
            store._assert_capacity()
            run_row = store.db.execute(
                f"SELECT * FROM {rk}_eval_runs WHERE run_id = ?",
                (rid,),
            ).fetchone()
            if run_row is None:
                raise Invalid(f"eval_run_not_found:{rk}:{rid}")

            eval_path = _eval_run_dir(v3_root, rk, rid) / "run.eval.json"
            expected_sha = str(run_row["eval_artifact_sha256"])
            if eval_path.exists():
                if hashlib.sha256(eval_path.read_bytes()).hexdigest() != expected_sha:
                    raise Invalid(f"eval_artifact_tampered_or_conflict:{eval_path}")

            run_as_of = normalize_utc_key(str(run_row["as_of_utc"]))
            if cutoff_utc < run_as_of:
                raise Invalid(f"settle_cutoff_before_run_freeze:{cutoff_utc}<{run_as_of}")

            anchor_td = str(run_row["trade_date"])
            if not cal.covers_date(anchor_td):
                raise Invalid(f"calendar_out_of_bounds:{anchor_td}")
            in_rk = str(run_row["input_record_kind"])
            run_replay_tag = str(run_row["replay_tag"])
            if allow_backfill_replay and run_replay_tag != "backfill_assisted_replay":
                raise Invalid(f"replay_mode_not_pinned_at_freeze:{rid}:{run_replay_tag}")
            anchor_eligible = bool(run_row["anchor_eligible_for_forward_stats"])
            effective_replay = run_replay_tag == "backfill_assisted_replay"
            tax_ver = str(run_row["taxonomy_version"])
            if tax_ver != tax.taxonomy_version:
                raise Invalid(f"taxonomy_version_mismatch:{tax_ver}!={tax.taxonomy_version}")

            future_days = sorted(d for d in cal.trading_days if d > anchor_td)
            expected_targets = {h: (future_days[h - 1] if len(future_days) >= h else None) for h in horizons}

            sector_rows = store.db.execute(
                f"SELECT * FROM {rk}_eval_sector_rows WHERE run_id = ?",
                (rid,),
            ).fetchall()
            sector_meta: dict[tuple[str, str], sqlite3.Row] = {
                (str(r["arm_id"]), str(r["sector_code"])): r for r in sector_rows
            }
            outcome_rows = store.db.execute(
                f"SELECT * FROM {rk}_eval_outcomes WHERE run_id = ? ORDER BY arm_id ASC, horizon ASC, sector_code ASC",
                (rid,),
            ).fetchall()
            settled_times = [
                normalize_utc_key(str(r["settled_at_utc"]))
                for r in outcome_rows
                if str(r["status"]) == "available" and r["settled_at_utc"] is not None
            ]
            if settled_times:
                max_settled = max(settled_times)
                if cutoff_utc < max_settled:
                    raise Invalid(f"settle_cutoff_regression:{cutoff_utc}<{max_settled}")

            snap_cache: dict[str, dict[str, Any] | None] = {}
            updates: list[tuple[dict[str, Any], str, str, int]] = []
            counts = {"available_settled": 0, "available_idempotent": 0, "pending": 0, "unavailable": 0}

            with _open_market_ro(m_src, taxonomy=tax, contract=v3_con) as m_store:
                for cur in outcome_rows:
                    arm_id = str(cur["arm_id"])
                    sc = str(cur["sector_code"])
                    h = int(cur["horizon"])
                    cur_status = str(cur["status"])
                    pinned_target = cur["target_trade_date"]
                    computed_target = expected_targets[h]
                    if pinned_target != computed_target:
                        raise Invalid(f"eval_target_calendar_mismatch:{rid}:{arm_id}:{sc}:T+{h}")

                    if cur_status == "available":
                        settled_str = cur["settled_at_utc"]
                        if (computed_target is not None and cutoff_utc < session_close_utc(computed_target)) or (
                            settled_str is not None and normalize_utc_key(str(settled_str)) > cutoff_utc
                        ):
                            counts["pending"] += 1
                        else:
                            counts["available_idempotent"] += 1
                        continue

                    if computed_target is None:
                        slot = _initial_outcome_slot(
                            run_id=rid,
                            arm_id=arm_id,
                            sector_code=sc,
                            horizon=h,
                            target_trade_date=None,
                        )
                        slot["observed_as_of_utc"] = cutoff_utc
                        updates.append((slot, arm_id, sc, h))
                        counts["unavailable"] += 1
                        continue

                    maturity_utc = session_close_utc(computed_target)
                    if cutoff_utc < maturity_utc:
                        slot = _initial_outcome_slot(
                            run_id=rid,
                            arm_id=arm_id,
                            sector_code=sc,
                            horizon=h,
                            target_trade_date=computed_target,
                        )
                        slot["observed_as_of_utc"] = cutoff_utc
                        updates.append((slot, arm_id, sc, h))
                        counts["pending"] += 1
                        continue

                    srow = sector_meta[(arm_id, sc)]
                    anchor_sec = _positive_decimal_opt(srow["anchor_sector_close"])
                    anchor_bench = _positive_decimal_opt(srow["anchor_bench_close"])

                    miss_reason: str | None = None
                    target_sec: Decimal | None = None
                    target_bench: Decimal | None = None
                    target_eligible = False

                    if anchor_sec is None or anchor_bench is None:
                        miss_reason = "missing_anchor_close"
                    else:
                        if computed_target not in snap_cache:
                            snap_cache[computed_target] = m_store.load_market_snapshot_as_of(
                                computed_target,
                                cutoff_utc,
                                record_kind=in_rk,
                                allow_backfill_replay=effective_replay,
                            )
                        tsnap = snap_cache[computed_target]
                        if tsnap is None:
                            miss_reason = "missing_target_market_day"
                        elif run_replay_tag == "point_in_time" and not m_store.snapshot_has_live_capture_lineage(
                            tsnap, cutoff_utc=cutoff_utc
                        ):
                            miss_reason = "target_not_live_capture"
                        else:
                            bench_row = next(
                                (b for b in tsnap.get("benchmarks", ()) if str(b["symbol"]) == bench_sym),
                                None,
                            )
                            target_bench = _positive_decimal_opt(bench_row.get("close") if bench_row else None)
                            if target_bench is None:
                                miss_reason = "missing_target_benchmark_close"
                            else:
                                sec_item = next(
                                    (s for s in tsnap.get("sectors", ()) if str(s["sector_code"]) == sc),
                                    None,
                                )
                                if sec_item is None or not sec_item.get("is_valid_for_coverage"):
                                    miss_reason = "missing_target_sector_close"
                                elif str(sec_item.get("taxonomy_version") or tax_ver) != tax_ver:
                                    miss_reason = "taxonomy_version_mismatch"
                                else:
                                    target_sec = _positive_decimal_opt(sec_item.get("close"))
                                    if target_sec is None:
                                        miss_reason = "missing_target_sector_close"
                                    else:
                                        target_eligible = bool(
                                            rk == "formal"
                                            and run_replay_tag == "point_in_time"
                                            and tsnap.get("replay_tag") == "point_in_time"
                                            and tsnap.get("eligible_for_forward_stats")
                                        )

                    if miss_reason is not None:
                        slot = {
                            "run_id": rid,
                            "arm_id": arm_id,
                            "sector_code": sc,
                            "horizon": h,
                            "target_trade_date": computed_target,
                            "status": "unavailable",
                            "reason": miss_reason,
                            "sector_return": None,
                            "benchmark_return": None,
                            "excess_return": None,
                            "truth_buy": None,
                            "truth_sell": None,
                            "buy_confusion": None,
                            "sell_confusion": None,
                            "buy_fn_bucket": None,
                            "sell_fn_bucket": None,
                            "eligible_for_forward_stats": False,
                            "settled_at_utc": None,
                            "observed_as_of_utc": cutoff_utc,
                        }
                        updates.append((slot, arm_id, sc, h))
                        counts["unavailable"] += 1
                        continue

                    assert anchor_sec is not None and anchor_bench is not None
                    assert target_sec is not None and target_bench is not None
                    sec_f = (Fraction(target_sec) / Fraction(anchor_sec)) - 1
                    bench_f = (Fraction(target_bench) / Fraction(anchor_bench)) - 1
                    excess_f = sec_f - bench_f

                    truth_buy = excess_f >= Fraction(buy_min)
                    truth_sell = excess_f <= Fraction(sell_max)

                    in_top3 = bool(srow["in_top3"])
                    dir_side = str(srow["directional_side"])
                    pred_buy = in_top3 and dir_side == "buy"
                    pred_sell = in_top3 and dir_side == "sell"

                    buy_conf = _confusion_cell(pred_buy, truth_buy)
                    sell_conf = _confusion_cell(pred_sell, truth_sell)

                    buy_fn_bucket: str | None = None
                    if buy_conf == "FN":
                        buy_stage = str(srow["buy_gate_stage"])
                        if buy_stage not in _FN_BUCKET_SET:
                            raise Invalid(f"invalid_buy_fn_bucket:{rid}:{arm_id}:{sc}:{buy_stage}")
                        buy_fn_bucket = buy_stage

                    sell_fn_bucket: str | None = None
                    if sell_conf == "FN":
                        sell_stage = str(srow["sell_gate_stage"])
                        if sell_stage not in _FN_BUCKET_SET:
                            raise Invalid(f"invalid_sell_fn_bucket:{rid}:{arm_id}:{sc}:{sell_stage}")
                        sell_fn_bucket = sell_stage

                    forward_elig = bool(rk == "formal" and anchor_eligible and target_eligible)
                    slot = {
                        "run_id": rid,
                        "arm_id": arm_id,
                        "sector_code": sc,
                        "horizon": h,
                        "target_trade_date": computed_target,
                        "status": "available",
                        "reason": None,
                        "sector_return": _fmt_fraction(sec_f),
                        "benchmark_return": _fmt_fraction(bench_f),
                        "excess_return": _fmt_fraction(excess_f),
                        "truth_buy": truth_buy,
                        "truth_sell": truth_sell,
                        "buy_confusion": buy_conf,
                        "sell_confusion": sell_conf,
                        "buy_fn_bucket": buy_fn_bucket,
                        "sell_fn_bucket": sell_fn_bucket,
                        "eligible_for_forward_stats": forward_elig,
                        "settled_at_utc": cutoff_utc,
                        "observed_as_of_utc": cutoff_utc,
                    }
                    updates.append((slot, arm_id, sc, h))
                    counts["available_settled"] += 1

            store.db.execute("BEGIN IMMEDIATE")
            try:
                for slot, arm_id, sc, h in updates:
                    store.db.execute(
                        f"""
                        UPDATE {rk}_eval_outcomes
                        SET target_trade_date = ?, status = ?, reason = ?,
                            sector_return = ?, benchmark_return = ?, excess_return = ?,
                            truth_buy = ?, truth_sell = ?, buy_confusion = ?, sell_confusion = ?,
                            buy_fn_bucket = ?, sell_fn_bucket = ?, eligible_for_forward_stats = ?,
                            settled_at_utc = ?, observed_as_of_utc = ?, outcome_json = ?
                        WHERE run_id = ? AND arm_id = ? AND sector_code = ? AND horizon = ?
                          AND status != 'available'
                        """,
                        (
                            slot["target_trade_date"],
                            slot["status"],
                            slot["reason"],
                            slot["sector_return"],
                            slot["benchmark_return"],
                            slot["excess_return"],
                            (1 if slot["truth_buy"] else 0) if slot["truth_buy"] is not None else None,
                            (1 if slot["truth_sell"] else 0) if slot["truth_sell"] is not None else None,
                            slot["buy_confusion"],
                            slot["sell_confusion"],
                            slot["buy_fn_bucket"],
                            slot["sell_fn_bucket"],
                            1 if slot["eligible_for_forward_stats"] else 0,
                            slot["settled_at_utc"],
                            slot["observed_as_of_utc"],
                            json.dumps(slot, ensure_ascii=False, sort_keys=True, allow_nan=False),
                            rid,
                            arm_id,
                            sc,
                            h,
                        ),
                    )
                store._assert_capacity()
                store.db.execute("COMMIT")
            except Exception:
                if store.db.in_transaction:
                    store.db.execute("ROLLBACK")
                raise

            eval_path, outcomes_path = _export_run_artifacts_under_lock(
                store=store,
                v3_root=v3_root,
                record_kind=rk,
                run_id=rid,
            )

    return {
        "status": "OK",
        "run_id": rid,
        "record_kind": rk,
        "replay_tag": run_replay_tag,
        "is_replay_contaminated": (run_replay_tag == "backfill_assisted_replay"),
        "as_of_utc": cutoff_utc,
        "counts": counts,
        "eval_json_path": str(eval_path),
        "outcomes_json_path": str(outcomes_path),
        "summary": summarize_evaluation(
            root=v3_root,
            record_kind=rk,
            run_id=rid,
            eval_db=ev_db,
            as_of_utc=cutoff_utc,
        ),
    }


def _rate_str_or_none(num: int, den: int) -> str | None:
    if den <= 0:
        return None
    return str((Decimal(num) / Decimal(den)).quantize(_RATE_QUANT, rounding=ROUND_HALF_UP))


def _is_outcome_available_as_of(row: sqlite3.Row, cutoff_key: str | None) -> bool:
    if str(row["status"]) != "available":
        return False
    if cutoff_key is None:
        return True
    t_date = row["target_trade_date"]
    if t_date and cutoff_key < session_close_utc(str(t_date)):
        return False
    s_at = row["settled_at_utc"]
    if not s_at:
        return False
    return normalize_utc_key(str(s_at)) <= cutoff_key


def _is_outcome_unavailable_as_of(row: sqlite3.Row, cutoff_key: str | None) -> bool:
    if str(row["status"]) != "unavailable":
        return False
    if cutoff_key is None:
        return True
    obs = row["observed_as_of_utc"]
    if not obs:
        return False
    return normalize_utc_key(str(obs)) <= cutoff_key


def _compute_summary_from_store(
    store: V3EvaluationStore,
    *,
    record_kind: str,
    run_id: str,
    as_of_utc: str | None = None,
) -> dict[str, Any]:
    cutoff_key = normalize_utc_key(as_of_utc) if as_of_utc is not None else None
    run_row = store.db.execute(
        f"SELECT * FROM {record_kind}_eval_runs WHERE run_id = ?",
        (run_id,),
    ).fetchone()
    if run_row is None:
        raise Invalid(f"eval_run_not_found:{record_kind}:{run_id}")
    run_as_of = normalize_utc_key(str(run_row["as_of_utc"]))
    if cutoff_key is not None and cutoff_key < run_as_of:
        raise Invalid(f"summary_cutoff_before_run_freeze:{cutoff_key}<{run_as_of}")

    v3_con = load_v3_extension_contract()
    universe_size = int(v3_con.evaluation["universe_size"])
    horizons = tuple(int(h) for h in v3_con.evaluation["horizons"])
    fn_buckets = tuple(str(b) for b in v3_con.evaluation["false_negative_attribution_buckets"])

    srows = store.db.execute(
        f"SELECT * FROM {record_kind}_eval_sector_rows WHERE run_id = ? ORDER BY arm_id ASC, sector_code ASC",
        (run_id,),
    ).fetchall()
    orows = store.db.execute(
        f"SELECT * FROM {record_kind}_eval_outcomes WHERE run_id = ? ORDER BY arm_id ASC, horizon ASC, sector_code ASC",
        (run_id,),
    ).fetchall()

    arms_seen: list[str] = []
    rows_by_arm: dict[str, list[sqlite3.Row]] = {}
    for r in srows:
        aid = str(r["arm_id"])
        if aid not in rows_by_arm:
            arms_seen.append(aid)
            rows_by_arm[aid] = []
        rows_by_arm[aid].append(r)

    outcomes_by_arm_h: dict[tuple[str, int], dict[str, sqlite3.Row]] = {}
    for o in orows:
        outcomes_by_arm_h.setdefault((str(o["arm_id"]), int(o["horizon"])), {})[str(o["sector_code"])] = o

    arm_summaries: dict[str, Any] = {}
    for aid in arms_seen:
        arm_rows = rows_by_arm[aid]
        selected_buy = sum(1 for r in arm_rows if r["in_top3"] and r["directional_side"] == "buy")
        selected_sell = sum(1 for r in arm_rows if r["in_top3"] and r["directional_side"] == "sell")
        per_horizon: dict[str, Any] = {}
        for h in horizons:
            omap = outcomes_by_arm_h.get((aid, h), {})
            avail = [o for o in omap.values() if _is_outcome_available_as_of(o, cutoff_key)]
            unavail_cnt = sum(1 for o in omap.values() if _is_outcome_unavailable_as_of(o, cutoff_key))
            settled_cnt = len(avail)
            pending_cnt = len(omap) - settled_cnt - unavail_cnt

            sides_out: dict[str, Any] = {}
            for side in ("buy", "sell"):
                conf_col = "buy_confusion" if side == "buy" else "sell_confusion"
                bucket_col = "buy_fn_bucket" if side == "buy" else "sell_fn_bucket"
                sel_cnt = selected_buy if side == "buy" else selected_sell
                tp = sum(1 for o in avail if o[conf_col] == "TP")
                fp = sum(1 for o in avail if o[conf_col] == "FP")
                tn = sum(1 for o in avail if o[conf_col] == "TN")
                fn = sum(1 for o in avail if o[conf_col] == "FN")
                buckets = {b: 0 for b in fn_buckets}
                for o in avail:
                    if o[conf_col] == "FN":
                        bname = str(o[bucket_col])
                        if bname not in buckets:
                            raise Invalid(f"invalid_fn_bucket_in_db:{run_id}:{aid}:{bname}")
                        buckets[bname] += 1
                if sum(buckets.values()) != fn:
                    raise Invalid(f"fn_bucket_sum_mismatch:{run_id}:{aid}:{side}:T+{h}")

                sides_out[side] = {
                    "selected_count": sel_cnt,
                    "direction_coverage": _rate_str_or_none(sel_cnt, universe_size),
                    "tp": tp,
                    "fp": fp,
                    "tn": tn,
                    "fn": fn,
                    "fpr": _rate_str_or_none(fp, fp + tn),
                    "fnr": _rate_str_or_none(fn, tp + fn),
                    "fn_attribution": buckets,
                }

            per_horizon[f"T+{h}"] = {
                "universe_size": len(arm_rows),
                "settled_count": settled_cnt,
                "pending_count": pending_cnt,
                "unavailable_count": unavail_cnt,
                "settlement_coverage": _rate_str_or_none(settled_cnt, universe_size),
                "buy": sides_out["buy"],
                "sell": sides_out["sell"],
            }

        arm_summaries[aid] = {
            "universe_row_count": len(arm_rows),
            "selected_top3": [
                {
                    "rank": int(r["top3_rank"]),
                    "sector_code": str(r["sector_code"]),
                    "final_level": str(r["final_level"]),
                    "directional_side": str(r["directional_side"]),
                }
                for r in sorted((x for x in arm_rows if x["in_top3"]), key=lambda x: int(x["top3_rank"]))
            ],
            "horizons": per_horizon,
        }

    baseline_id = str(run_row["baseline_arm_id"])
    cand_id = run_row["candidate_arm_id"]
    comparison: dict[str, Any] | None = None
    if cand_id is not None and baseline_id in rows_by_arm and cand_id in rows_by_arm:
        base_map = {str(r["sector_code"]): r for r in rows_by_arm[baseline_id]}
        cand_map = {str(r["sector_code"]): r for r in rows_by_arm[cand_id]}
        changed_sectors = [
            {
                "sector_code": sc,
                "baseline_level": str(base_map[sc]["final_level"]),
                "candidate_level": str(cand_map[sc]["final_level"]),
                "baseline_top3_rank": base_map[sc]["top3_rank"],
                "candidate_top3_rank": cand_map[sc]["top3_rank"],
            }
            for sc in sorted(base_map)
            if (
                base_map[sc]["final_level"] != cand_map[sc]["final_level"]
                or base_map[sc]["directional_side"] != cand_map[sc]["directional_side"]
                or base_map[sc]["top3_rank"] != cand_map[sc]["top3_rank"]
            )
        ]
        joint_h: dict[str, Any] = {}
        for h in horizons:
            b_o = outcomes_by_arm_h.get((baseline_id, h), {})
            c_o = outcomes_by_arm_h.get((str(cand_id), h), {})
            common_secs = sorted(
                sc
                for sc in set(b_o) & set(c_o)
                if _is_outcome_available_as_of(b_o[sc], cutoff_key) and _is_outcome_available_as_of(c_o[sc], cutoff_key)
            )
            side_comp: dict[str, Any] = {}
            for side in ("buy", "sell"):
                col = "buy_confusion" if side == "buy" else "sell_confusion"
                b_counts = {cell: sum(1 for sc in common_secs if b_o[sc][col] == cell) for cell in ("TP", "FP", "TN", "FN")}
                c_counts = {cell: sum(1 for sc in common_secs if c_o[sc][col] == cell) for cell in ("TP", "FP", "TN", "FN")}
                side_comp[side] = {
                    "common_settled_count": len(common_secs),
                    "baseline": b_counts,
                    "candidate": c_counts,
                    "delta": {cell: c_counts[cell] - b_counts[cell] for cell in ("TP", "FP", "TN", "FN")},
                }
            joint_h[f"T+{h}"] = side_comp
        comparison = {
            "baseline_arm_id": baseline_id,
            "candidate_arm_id": cand_id,
            "llm_posts_used": int(run_row["llm_posts_used"]),
            "changed_sectors": changed_sectors,
            "horizons": joint_h,
        }

    return {
        "schema_version": EVAL_SCHEMA_VERSION,
        "run_id": run_id,
        "trade_date": str(run_row["trade_date"]),
        "as_of_utc": str(run_row["as_of_utc"]),
        "summary_as_of_utc": cutoff_key,
        "record_kind": record_kind,
        "input_record_kind": str(run_row["input_record_kind"]),
        "replay_tag": str(run_row["replay_tag"]),
        "is_replay_contaminated": (str(run_row["replay_tag"]) == "backfill_assisted_replay"),
        "anchor_eligible_for_forward_stats": bool(run_row["anchor_eligible_for_forward_stats"]),
        "thresholds_sha256": str(run_row["thresholds_sha256"]),
        "v3_contract_fingerprint": str(run_row["v3_contract_fingerprint"]),
        "content_fingerprint": str(run_row["content_fingerprint"]),
        "llm_posts_used": int(run_row["llm_posts_used"]),
        "arms": arm_summaries,
        "comparison": comparison,
    }


def summarize_evaluation(
    *,
    run_id: str,
    record_kind: str = "shadow",
    root: str | Path | None = None,
    eval_db: str | Path | None = None,
    as_of_utc: str | None = None,
) -> dict[str, Any]:
    """Read-only summary report across all 31 sectors, both sides, and 4 FN buckets."""
    rk = _validate_record_kind(record_kind, "record_kind")
    rid = _validate_safe_id(run_id, "run_id")
    _, _, _, ev_db = _resolve_root_and_dbs(root, eval_db=eval_db)
    with V3EvaluationStore.open_readonly(ev_db) as store:
        return _compute_summary_from_store(store, record_kind=rk, run_id=rid, as_of_utc=as_of_utc)


def role2_hit_rates_as_of(
    *,
    as_of_utc: str,
    root: str | Path | None = None,
    eval_db: str | Path | None = None,
    horizons: Sequence[int] = (1, 3, 5),
) -> dict[str, Any]:
    """Return formal-only, settled_at <= as_of_utc, N>=15-gated hit rates for Role 2 / Block 7."""
    cutoff_utc = normalize_utc_key(as_of_utc)
    v3_con = load_v3_extension_contract()
    min_n = int(v3_con.evaluation["role2_min_bucket_samples_for_hit_rate"])
    _, _, _, ev_db = _resolve_root_and_dbs(root, eval_db=eval_db)

    def _bucket_payload(hits: int, n: int) -> dict[str, Any]:
        if n < min_n:
            return {
                "status": "insufficient_sample",
                "token": f"insufficient_sample({n})",
                "sample_count": n,
                "hit_rate": None,
            }
        return {
            "status": "sufficient",
            "token": None,
            "sample_count": n,
            "hit_count": hits,
            "hit_rate": str((Decimal(hits) / Decimal(n)).quantize(_RATE_QUANT, rounding=ROUND_HALF_UP)),
        }

    h_tuple = tuple(int(h) for h in horizons)
    by_level: dict[str, dict[str, Any]] = {}
    by_side: dict[str, dict[str, Any]] = {}

    if not ev_db.exists():
        for h in h_tuple:
            for lvl in ("L1", "L2", "L4", "L5"):
                by_level[f"T+{h}:{lvl}"] = _bucket_payload(0, 0)
            for side in ("buy", "sell"):
                by_side[f"T+{h}:{side}"] = _bucket_payload(0, 0)
        return {
            "schema_version": EVAL_SCHEMA_VERSION,
            "as_of_utc": cutoff_utc,
            "record_kind_filter": "formal",
            "min_bucket_samples": min_n,
            "total_dedup_samples": 0,
            "by_level": by_level,
            "by_side": by_side,
        }

    with V3EvaluationStore.open_readonly(ev_db) as store:
        rows = store.db.execute(
            """
            SELECT r.trade_date, r.created_at_utc, r.run_id,
                   s.arm_id, s.sector_code, s.final_level, s.directional_side,
                   o.horizon, o.buy_confusion, o.sell_confusion, o.settled_at_utc
            FROM formal_eval_outcomes AS o
            JOIN formal_eval_sector_rows AS s
              ON o.run_id = s.run_id AND o.arm_id = s.arm_id AND o.sector_code = s.sector_code
            JOIN formal_eval_runs AS r
              ON o.run_id = r.run_id
            WHERE o.status = 'available'
              AND o.eligible_for_forward_stats = 1
              AND r.replay_tag = 'point_in_time'
              AND r.anchor_eligible_for_forward_stats = 1
              AND s.in_top3 = 1
              AND s.directional_side IN ('buy', 'sell')
              AND o.settled_at_utc IS NOT NULL
              AND r.as_of_utc <= ?
              AND o.settled_at_utc >= r.as_of_utc
              AND o.settled_at_utc <= ?
            ORDER BY r.trade_date ASC, r.created_at_utc ASC, r.run_id ASC, s.arm_id ASC, o.horizon ASC, s.sector_code ASC
            """,
            (cutoff_utc, cutoff_utc),
        ).fetchall()

    dedup_seen: set[tuple[str, str, int]] = set()
    level_counts: dict[tuple[int, str], list[int]] = {(h, lvl): [0, 0] for h in h_tuple for lvl in ("L1", "L2", "L4", "L5")}
    side_counts: dict[tuple[int, str], list[int]] = {(h, side): [0, 0] for h in h_tuple for side in ("buy", "sell")}
    total_dedup = 0

    for row in rows:
        h = int(row["horizon"])
        if h not in h_tuple:
            continue
        td = str(row["trade_date"])
        sc = str(row["sector_code"])
        dkey = (td, sc, h)
        if dkey in dedup_seen:
            continue
        dedup_seen.add(dkey)
        total_dedup += 1

        side = str(row["directional_side"])
        lvl = str(row["final_level"])
        hit = (side == "buy" and row["buy_confusion"] == "TP") or (side == "sell" and row["sell_confusion"] == "TP")
        if (h, lvl) in level_counts:
            level_counts[(h, lvl)][1] += 1
            if hit:
                level_counts[(h, lvl)][0] += 1
        if (h, side) in side_counts:
            side_counts[(h, side)][1] += 1
            if hit:
                side_counts[(h, side)][0] += 1

    for (h, lvl), (hits, n) in sorted(level_counts.items()):
        by_level[f"T+{h}:{lvl}"] = _bucket_payload(hits, n)
    for (h, side), (hits, n) in sorted(side_counts.items()):
        by_side[f"T+{h}:{side}"] = _bucket_payload(hits, n)

    return {
        "schema_version": EVAL_SCHEMA_VERSION,
        "as_of_utc": cutoff_utc,
        "record_kind_filter": "formal",
        "min_bucket_samples": min_n,
        "total_dedup_samples": total_dedup,
        "by_level": by_level,
        "by_side": by_side,
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="V3 Stage 3 evaluation & 0-LLM shadow comparator CLI")
    parser.add_argument("--root", default=str(default_v3_data_dir()), help="External V3 data directory")
    parser.add_argument("--market-db", default=None)
    parser.add_argument("--event-db", default=None)
    parser.add_argument("--eval-db", default=None)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_sh = sub.add_parser("shadow", help="Run 0-LLM baseline vs candidate shadow evaluation")
    p_sh.add_argument("--run-id", required=True)
    p_sh.add_argument("--trade-date", required=True)
    p_sh.add_argument("--as-of-utc", required=True)
    p_sh.add_argument("--candidate", default="v2-no-f13-promotion")
    p_sh.add_argument("--kind", default="shadow", choices=sorted(set(ALLOWED_RECORD_KINDS) - {"formal"}))
    p_sh.add_argument("--input-kind", default="formal", choices=sorted(ALLOWED_RECORD_KINDS))
    p_sh.add_argument("--allow-backfill-replay", action="store_true")

    p_se = sub.add_parser("settle", help="Settle matured T+1/T+3/T+5 outcomes as of cutoff")
    p_se.add_argument("--kind", default="shadow", choices=sorted(ALLOWED_RECORD_KINDS))
    p_se.add_argument("--run-id", required=True)
    p_se.add_argument("--as-of-utc", required=True)
    p_se.add_argument("--allow-backfill-replay", action="store_true")

    p_rp = sub.add_parser("report", help="Print read-only evaluation summary JSON")
    p_rp.add_argument("--kind", default="shadow", choices=sorted(ALLOWED_RECORD_KINDS))
    p_rp.add_argument("--run-id", required=True)

    p_r2 = sub.add_parser("role2-summary", help="Print formal-only N>=15-gated hit rates for Role 2")
    p_r2.add_argument("--as-of-utc", required=True)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        if args.cmd == "shadow":
            out = run_shadow_evaluation(
                run_id=args.run_id,
                trade_date=args.trade_date,
                as_of_utc=args.as_of_utc,
                root=args.root,
                market_db=args.market_db,
                event_db=args.event_db,
                eval_db=args.eval_db,
                candidate=args.candidate,
                record_kind=args.kind,
                input_record_kind=args.input_kind,
                allow_backfill_replay=args.allow_backfill_replay,
            )
        elif args.cmd == "settle":
            out = settle_outcomes(
                run_id=args.run_id,
                as_of_utc=args.as_of_utc,
                record_kind=args.kind,
                root=args.root,
                market_db=args.market_db,
                eval_db=args.eval_db,
                allow_backfill_replay=args.allow_backfill_replay,
            )
        elif args.cmd == "report":
            out = summarize_evaluation(
                run_id=args.run_id,
                record_kind=args.kind,
                root=args.root,
                eval_db=args.eval_db,
            )
        elif args.cmd == "role2-summary":
            out = role2_hit_rates_as_of(
                as_of_utc=args.as_of_utc,
                root=args.root,
                eval_db=args.eval_db,
            )
        else:
            return 1
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return 0
    except Invalid as exc:
        print(json.dumps({"status": "ERROR", "error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
