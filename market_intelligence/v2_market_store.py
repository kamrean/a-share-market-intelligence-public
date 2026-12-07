"""Transactional SQLite store and audit ledger for V2 Stage 1 daily market data."""

from __future__ import annotations

from contextlib import closing
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
import uuid
from typing import Any

from .models import Invalid, stamp, text, utc_now
from .store import STORE_LIMIT, external_path
from .v2_contracts import V2Taxonomy, load_v2_taxonomy
from .v2_market_ingest import ParsedMarketBatch, decimal_to_str

APPLICATION_ID = 0x56324D31  # "V2M1"
SCHEMA_VERSION = 1
DATABASE_LIMIT = 2400 * 4096

SCHEMA = f"""
CREATE TABLE v2_market_batches (
    batch_id TEXT PRIMARY KEY,
    run_id TEXT UNIQUE NOT NULL,
    source_id TEXT NOT NULL,
    source_license TEXT NOT NULL,
    input_format TEXT NOT NULL,
    requested_date TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    received_at TEXT NOT NULL,
    taxonomy_version TEXT NOT NULL,
    valid_sector_count INTEGER NOT NULL,
    expected_sector_count INTEGER NOT NULL,
    coverage_ratio TEXT NOT NULL,
    status TEXT NOT NULL,
    is_active INTEGER NOT NULL,
    supersedes_batch_id TEXT,
    batch_digest TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX idx_v2_batches_date_active ON v2_market_batches(trade_date, is_active, status);
CREATE INDEX idx_v2_batches_idempotent ON v2_market_batches(trade_date, source_id, batch_digest, status);

CREATE TABLE v2_market_daily (
    batch_id TEXT PRIMARY KEY REFERENCES v2_market_batches(batch_id),
    trade_date TEXT NOT NULL,
    market_scope TEXT NOT NULL,
    total_turnover_cny TEXT,
    raw_turnover_unit TEXT,
    total_volume_shares TEXT,
    raw_volume_unit TEXT,
    turnover_status TEXT NOT NULL,
    volume_status TEXT NOT NULL
);

CREATE TABLE v2_benchmark_daily (
    batch_id TEXT NOT NULL REFERENCES v2_market_batches(batch_id),
    trade_date TEXT NOT NULL,
    symbol TEXT NOT NULL,
    close TEXT NOT NULL,
    prev_close TEXT,
    pct_change TEXT NOT NULL,
    turnover_cny TEXT,
    volume_shares TEXT,
    PRIMARY KEY (batch_id, symbol)
);
CREATE INDEX idx_v2_bench_symbol_date ON v2_benchmark_daily(symbol, trade_date);

CREATE TABLE v2_sector_daily (
    batch_id TEXT NOT NULL REFERENCES v2_market_batches(batch_id),
    trade_date TEXT NOT NULL,
    taxonomy_version TEXT NOT NULL,
    sector_code TEXT NOT NULL,
    close TEXT,
    pct_change TEXT,
    turnover_cny TEXT,
    volume_shares TEXT,
    is_valid_for_coverage INTEGER NOT NULL,
    PRIMARY KEY (batch_id, sector_code)
);
CREATE INDEX idx_v2_sector_tax_date ON v2_sector_daily(taxonomy_version, trade_date, sector_code);

CREATE TABLE v2_market_audit_log (
    audit_id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id TEXT NOT NULL REFERENCES v2_market_batches(batch_id),
    trade_date TEXT NOT NULL,
    event_type TEXT NOT NULL,
    detail_json TEXT NOT NULL,
    recorded_at TEXT NOT NULL
);
CREATE INDEX idx_v2_audit_date ON v2_market_audit_log(trade_date);

PRAGMA user_version={SCHEMA_VERSION};
PRAGMA application_id={APPLICATION_ID};
"""


def _schema_signature(conn: sqlite3.Connection) -> list[tuple[Any, ...]]:
    return conn.execute(
        "SELECT type,name,tbl_name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name"
    ).fetchall()


def _verify_existing_db(path: Path) -> bool:
    if not path.exists() or path.stat().st_size == 0:
        return False
    sidecars = [Path(str(path) + suffix) for suffix in ("-journal", "-wal", "-shm")]
    if sum(p.stat().st_size for p in (path, *sidecars) if p.exists()) > STORE_LIMIT:
        raise Invalid("store size limit")
    try:
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as existing:
            if (
                existing.execute("PRAGMA user_version").fetchone()[0] != SCHEMA_VERSION
                or existing.execute("PRAGMA application_id").fetchone()[0] != APPLICATION_ID
            ):
                raise Invalid("unrelated or unsupported existing v2 market database")
            with closing(sqlite3.connect(":memory:")) as ref:
                ref.executescript(SCHEMA)
                if _schema_signature(existing) != _schema_signature(ref):
                    raise Invalid("existing v2 market store schema mismatch")
            if existing.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                raise Invalid("existing v2 market store integrity failure")
    except sqlite3.Error as exc:
        raise Invalid("existing v2 market database cannot be safely opened") from exc
    return True


def _row_dict_equal(a: str | None, b: str | None) -> bool:
    if a == b:
        return True
    if a is None or b is None:
        return False
    return Decimal(a) == Decimal(b)


class V2MarketStore:
    """Persistent WAL SQLite store for V2 daily market & sector snapshots."""

    def __init__(self, path: str | Path, *, taxonomy: V2Taxonomy | None = None):
        self.path = external_path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if self.path.exists() and self.path.stat().st_size > DATABASE_LIMIT:
            raise Invalid("store size limit")
        exists = _verify_existing_db(self.path)
        self.taxonomy = taxonomy if taxonomy is not None else load_v2_taxonomy()
        self.db = sqlite3.connect(self.path, timeout=5, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.execute("PRAGMA synchronous=FULL")
        if self.db.execute("PRAGMA page_size").fetchone()[0] != 4096:
            self.close()
            raise Invalid("unsupported SQLite page size")
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA max_page_count=2400")
        if not exists:
            self.db.executescript(SCHEMA)

    def close(self) -> None:
        self.db.close()

    def __enter__(self) -> V2MarketStore:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def _snapshot_for_batch_row(self, batch_row: sqlite3.Row) -> dict[str, Any]:
        batch_id = batch_row["batch_id"]
        trade_date = batch_row["trade_date"]

        m_row = self.db.execute(
            "SELECT * FROM v2_market_daily WHERE batch_id = ?",
            (batch_id,),
        ).fetchone()
        market_summary = None
        if m_row is not None:
            market_summary = {
                "market_scope": m_row["market_scope"],
                "total_turnover_cny": m_row["total_turnover_cny"],
                "raw_turnover_unit": m_row["raw_turnover_unit"],
                "total_volume_shares": m_row["total_volume_shares"],
                "raw_volume_unit": m_row["raw_volume_unit"],
                "turnover_status": m_row["turnover_status"],
                "volume_status": m_row["volume_status"],
            }

        bench_rows = self.db.execute(
            "SELECT * FROM v2_benchmark_daily WHERE batch_id = ? ORDER BY symbol ASC",
            (batch_id,),
        ).fetchall()
        benchmarks = [
            {
                "symbol": r["symbol"],
                "close": r["close"],
                "prev_close": r["prev_close"],
                "pct_change": r["pct_change"],
                "turnover_cny": r["turnover_cny"],
                "volume_shares": r["volume_shares"],
            }
            for r in bench_rows
        ]

        sector_names = {s.sector_code: s.name_zh for s in self.taxonomy.sectors}
        sec_rows = self.db.execute(
            "SELECT * FROM v2_sector_daily WHERE batch_id = ?",
            (batch_id,),
        ).fetchall()
        sectors_list = [
            {
                "sector_code": r["sector_code"],
                "name_zh": sector_names.get(r["sector_code"], r["sector_code"]),
                "taxonomy_version": r["taxonomy_version"],
                "close": r["close"],
                "pct_change": r["pct_change"],
                "turnover_cny": r["turnover_cny"],
                "volume_shares": r["volume_shares"],
                "is_valid_for_coverage": bool(r["is_valid_for_coverage"]),
            }
            for r in sec_rows
        ]
        sectors_list.sort(
            key=lambda x: (
                x["pct_change"] is None,
                -(Decimal(x["pct_change"]) if x["pct_change"] is not None else Decimal(0)),
                x["sector_code"],
            )
        )

        valid_codes = {s["sector_code"] for s in sectors_list if s["is_valid_for_coverage"]}
        all_codes = sorted(sector_names)
        missing_codes = [c for c in all_codes if c not in valid_codes]
        missing_names = [sector_names[c] for c in missing_codes]

        audits = self.get_audit_logs(trade_date=trade_date)
        return {
            "batch": {
                "batch_id": batch_row["batch_id"],
                "run_id": batch_row["run_id"],
                "source_id": batch_row["source_id"],
                "source_license": batch_row["source_license"],
                "input_format": batch_row["input_format"],
                "requested_date": batch_row["requested_date"],
                "trade_date": batch_row["trade_date"],
                "received_at": batch_row["received_at"],
                "taxonomy_version": batch_row["taxonomy_version"],
                "valid_sector_count": batch_row["valid_sector_count"],
                "expected_sector_count": batch_row["expected_sector_count"],
                "coverage_ratio": batch_row["coverage_ratio"],
                "status": batch_row["status"],
                "is_active": bool(batch_row["is_active"]),
                "supersedes_batch_id": batch_row["supersedes_batch_id"],
                "batch_digest": batch_row["batch_digest"],
                "created_at": batch_row["created_at"],
            },
            "market_summary": market_summary,
            "benchmarks": benchmarks,
            "sectors": sectors_list,
            "missing_sectors": missing_codes,
            "missing_sector_names": missing_names,
            "audit_events": audits,
        }

    def _compute_diffs(self, existing: dict[str, Any], incoming: ParsedMarketBatch) -> dict[str, Any]:
        diffs: dict[str, Any] = {}
        old_ms = existing["market_summary"]
        new_ms = incoming.market_summary
        old_tot = old_ms["total_turnover_cny"] if old_ms else None
        new_tot = decimal_to_str(new_ms.total_turnover_cny) if new_ms else None
        if not _row_dict_equal(old_tot, new_tot):
            diffs["market_total_turnover_cny"] = {"old": old_tot, "new": new_tot}

        old_benches = {b["symbol"]: b for b in existing["benchmarks"]}
        new_benches = {b.symbol: b for b in incoming.benchmarks}
        bench_diffs = {}
        for sym in sorted(set(old_benches) | set(new_benches)):
            ob = old_benches.get(sym)
            nb = new_benches.get(sym)
            if ob is None or nb is None:
                bench_diffs[sym] = {"presence": {"old": ob is not None, "new": nb is not None}}
                continue
            item_diff = {}
            for field_name, new_val in (
                ("close", decimal_to_str(nb.close)),
                ("pct_change", decimal_to_str(nb.pct_change)),
                ("turnover_cny", decimal_to_str(nb.turnover_cny)),
            ):
                if not _row_dict_equal(ob[field_name], new_val):
                    item_diff[field_name] = {"old": ob[field_name], "new": new_val}
            if item_diff:
                bench_diffs[sym] = item_diff
        if bench_diffs:
            diffs["benchmarks"] = bench_diffs

        old_secs = {s["sector_code"]: s for s in existing["sectors"]}
        new_secs = {s.sector_code: s for s in incoming.sectors}
        sec_diffs = {}
        for code in sorted(set(old_secs) | set(new_secs)):
            os_row = old_secs.get(code)
            ns_row = new_secs.get(code)
            if os_row is None or ns_row is None:
                sec_diffs[code] = {"presence": {"old": os_row is not None, "new": ns_row is not None}}
                continue
            item_diff = {}
            for field_name, new_val in (
                ("close", decimal_to_str(ns_row.close)),
                ("pct_change", decimal_to_str(ns_row.pct_change)),
                ("turnover_cny", decimal_to_str(ns_row.turnover_cny)),
            ):
                if not _row_dict_equal(os_row[field_name], new_val):
                    item_diff[field_name] = {"old": os_row[field_name], "new": new_val}
            if item_diff:
                sec_diffs[code] = item_diff
        if sec_diffs:
            diffs["sectors"] = sec_diffs
        return diffs

    def _insert_audit(self, batch_id: str, trade_date: str, event_type: str, detail: dict[str, Any], now_iso: str) -> None:
        self.db.execute(
            "INSERT INTO v2_market_audit_log (batch_id, trade_date, event_type, detail_json, recorded_at) VALUES (?, ?, ?, ?, ?)",
            (batch_id, trade_date, event_type, json.dumps(detail, ensure_ascii=False, sort_keys=True), now_iso),
        )

    def ingest_batch(
        self,
        batch: ParsedMarketBatch,
        *,
        promote_active: bool = False,
    ) -> dict[str, Any]:
        """Atomically persist a validated market batch while protecting qualified snapshots."""
        now_iso = stamp(utc_now())
        batch_id = str(uuid.uuid4())
        cov_str = decimal_to_str(batch.coverage_ratio) or "0"

        self.db.execute("BEGIN IMMEDIATE")
        try:
            existing_run = self.db.execute(
                "SELECT batch_id, status FROM v2_market_batches WHERE run_id = ?",
                (batch.run_id,),
            ).fetchone()

            if not batch.meets_coverage_floor:
                if existing_run is not None:
                    raise Invalid("duplicate_run_id")
                self.db.execute(
                    """
                    INSERT INTO v2_market_batches (
                        batch_id, run_id, source_id, source_license, input_format,
                        requested_date, trade_date, received_at, taxonomy_version,
                        valid_sector_count, expected_sector_count, coverage_ratio,
                        status, is_active, supersedes_batch_id, batch_digest, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'REJECTED_LOW_COVERAGE', 0, NULL, ?, ?)
                    """,
                    (
                        batch_id,
                        batch.run_id,
                        batch.source_id,
                        batch.source_license,
                        batch.input_format,
                        batch.requested_date,
                        batch.trade_date,
                        batch.received_at,
                        batch.taxonomy_version,
                        batch.valid_sector_count,
                        batch.expected_sector_count,
                        cov_str,
                        batch.batch_digest,
                        now_iso,
                    ),
                )
                self._insert_audit(
                    batch_id,
                    batch.trade_date,
                    "rejected_low_coverage",
                    {
                        "source_id": batch.source_id,
                        "valid_sector_count": batch.valid_sector_count,
                        "expected_sector_count": batch.expected_sector_count,
                        "coverage_ratio": cov_str,
                        "missing_sectors": list(batch.missing_sectors),
                    },
                    now_iso,
                )
                self.db.execute("COMMIT")
                return {
                    "status": "REJECTED_LOW_COVERAGE",
                    "written": False,
                    "batch_id": batch_id,
                    "trade_date": batch.trade_date,
                    "valid_sector_count": batch.valid_sector_count,
                    "expected_sector_count": batch.expected_sector_count,
                    "coverage_ratio": cov_str,
                    "missing_sectors": list(batch.missing_sectors),
                }

            idem_row = self.db.execute(
                """
                SELECT batch_id, is_active
                FROM v2_market_batches
                WHERE trade_date = ? AND source_id = ? AND batch_digest = ? AND status = 'ACCEPTED'
                ORDER BY created_at DESC LIMIT 1
                """,
                (batch.trade_date, batch.source_id, batch.batch_digest),
            ).fetchone()
            if idem_row is not None:
                self.db.execute("ROLLBACK")
                return {
                    "status": "IDEMPOTENT_SKIP",
                    "written": False,
                    "existing_batch_id": idem_row["batch_id"],
                    "trade_date": batch.trade_date,
                    "source_id": batch.source_id,
                    "batch_digest": batch.batch_digest,
                    "is_active": bool(idem_row["is_active"]),
                }

            if existing_run is not None:
                raise Invalid("duplicate_run_id")

            active_row = self.db.execute(
                "SELECT * FROM v2_market_batches WHERE trade_date = ? AND is_active = 1 AND status = 'ACCEPTED'",
                (batch.trade_date,),
            ).fetchone()

            is_active = 1
            supersedes_id: str | None = None
            audit_queue: list[tuple[str, dict[str, Any]]] = []

            if batch.requested_date != batch.trade_date:
                audit_queue.append(
                    (
                        "date_drift",
                        {
                            "requested_date": batch.requested_date,
                            "resolved_trade_date": batch.trade_date,
                            "source_id": batch.source_id,
                        },
                    )
                )

            if active_row is not None:
                existing_snap = self._snapshot_for_batch_row(active_row)
                diffs = self._compute_diffs(existing_snap, batch)
                if active_row["source_id"] == batch.source_id:
                    self.db.execute(
                        "UPDATE v2_market_batches SET is_active = 0 WHERE batch_id = ?",
                        (active_row["batch_id"],),
                    )
                    is_active = 1
                    supersedes_id = active_row["batch_id"]
                    if diffs:
                        audit_queue.append(
                            (
                                "close_revision_drift",
                                {
                                    "source_id": batch.source_id,
                                    "superseded_batch_id": active_row["batch_id"],
                                    "diffs": diffs,
                                },
                            )
                        )
                else:
                    if promote_active:
                        self.db.execute(
                            "UPDATE v2_market_batches SET is_active = 0 WHERE batch_id = ?",
                            (active_row["batch_id"],),
                        )
                        is_active = 1
                        supersedes_id = active_row["batch_id"]
                    else:
                        is_active = 0
                        supersedes_id = None
                    audit_queue.append(
                        (
                            "cross_source_overlap_diff",
                            {
                                "existing_batch_id": active_row["batch_id"],
                                "existing_source_id": active_row["source_id"],
                                "incoming_source_id": batch.source_id,
                                "promoted_to_active": bool(promote_active),
                                "diffs": diffs,
                            },
                        )
                    )

            self.db.execute(
                """
                INSERT INTO v2_market_batches (
                    batch_id, run_id, source_id, source_license, input_format,
                    requested_date, trade_date, received_at, taxonomy_version,
                    valid_sector_count, expected_sector_count, coverage_ratio,
                    status, is_active, supersedes_batch_id, batch_digest, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'ACCEPTED', ?, ?, ?, ?)
                """,
                (
                    batch_id,
                    batch.run_id,
                    batch.source_id,
                    batch.source_license,
                    batch.input_format,
                    batch.requested_date,
                    batch.trade_date,
                    batch.received_at,
                    batch.taxonomy_version,
                    batch.valid_sector_count,
                    batch.expected_sector_count,
                    cov_str,
                    is_active,
                    supersedes_id,
                    batch.batch_digest,
                    now_iso,
                ),
            )

            if batch.market_summary is not None:
                ms = batch.market_summary
                self.db.execute(
                    """
                    INSERT INTO v2_market_daily (
                        batch_id, trade_date, market_scope, total_turnover_cny, raw_turnover_unit,
                        total_volume_shares, raw_volume_unit, turnover_status, volume_status
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        batch_id,
                        ms.trade_date,
                        ms.market_scope,
                        decimal_to_str(ms.total_turnover_cny),
                        ms.raw_turnover_unit,
                        decimal_to_str(ms.total_volume_shares),
                        ms.raw_volume_unit,
                        ms.turnover_status,
                        ms.volume_status,
                    ),
                )

            for bench in batch.benchmarks:
                self.db.execute(
                    """
                    INSERT INTO v2_benchmark_daily (
                        batch_id, trade_date, symbol, close, prev_close,
                        pct_change, turnover_cny, volume_shares
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        batch_id,
                        bench.trade_date,
                        bench.symbol,
                        decimal_to_str(bench.close),
                        decimal_to_str(bench.prev_close),
                        decimal_to_str(bench.pct_change),
                        decimal_to_str(bench.turnover_cny),
                        decimal_to_str(bench.volume_shares),
                    ),
                )

            for sec in batch.sectors:
                self.db.execute(
                    """
                    INSERT INTO v2_sector_daily (
                        batch_id, trade_date, taxonomy_version, sector_code,
                        close, pct_change, turnover_cny, volume_shares, is_valid_for_coverage
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        batch_id,
                        sec.trade_date,
                        sec.taxonomy_version,
                        sec.sector_code,
                        decimal_to_str(sec.close),
                        decimal_to_str(sec.pct_change),
                        decimal_to_str(sec.turnover_cny),
                        decimal_to_str(sec.volume_shares),
                        1 if sec.is_valid_for_coverage else 0,
                    ),
                )

            for ev_type, ev_detail in audit_queue:
                self._insert_audit(batch_id, batch.trade_date, ev_type, ev_detail, now_iso)

            self.db.execute("COMMIT")
            return {
                "status": "ACCEPTED",
                "written": True,
                "batch_id": batch_id,
                "trade_date": batch.trade_date,
                "source_id": batch.source_id,
                "is_active": bool(is_active),
                "supersedes_batch_id": supersedes_id,
                "valid_sector_count": batch.valid_sector_count,
                "expected_sector_count": batch.expected_sector_count,
                "coverage_ratio": cov_str,
                "missing_sectors": list(batch.missing_sectors),
                "batch_digest": batch.batch_digest,
                "audit_events_recorded": [e[0] for e in audit_queue],
            }
        except Exception:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    def get_daily_snapshot(self, trade_date: str) -> dict[str, Any] | None:
        """Return the active accepted snapshot for trade_date, or None."""
        row = self.db.execute(
            "SELECT * FROM v2_market_batches WHERE trade_date = ? AND is_active = 1 AND status = 'ACCEPTED'",
            (trade_date,),
        ).fetchone()
        if row is None:
            return None
        return self._snapshot_for_batch_row(row)

    def get_audit_logs(self, trade_date: str | None = None) -> list[dict[str, Any]]:
        """Return chronological audit records optionally filtered by trade_date."""
        if trade_date is None:
            rows = self.db.execute(
                "SELECT * FROM v2_market_audit_log ORDER BY audit_id ASC"
            ).fetchall()
        else:
            rows = self.db.execute(
                "SELECT * FROM v2_market_audit_log WHERE trade_date = ? ORDER BY audit_id ASC",
                (trade_date,),
            ).fetchall()
        return [
            {
                "audit_id": r["audit_id"],
                "batch_id": r["batch_id"],
                "trade_date": r["trade_date"],
                "event_type": r["event_type"],
                "detail": json.loads(r["detail_json"]),
                "recorded_at": r["recorded_at"],
            }
            for r in rows
        ]

    def load_benchmark_series(self, end_date: str, limit: int, symbol: str) -> list[dict[str, Any]]:
        """Load ascending active benchmark bars up to end_date (S3 read interface)."""
        text(symbol, "symbol", 40)
        if type(limit) is not int or limit < 1:
            raise Invalid("invalid limit")
        rows = self.db.execute(
            """
            SELECT b.trade_date, b.symbol, b.close, b.prev_close, b.pct_change,
                   b.turnover_cny, b.volume_shares, m.batch_id, m.source_id
            FROM v2_benchmark_daily b
            JOIN v2_market_batches m ON b.batch_id = m.batch_id
            WHERE m.is_active = 1 AND m.status = 'ACCEPTED'
              AND b.symbol = ? AND b.trade_date <= ?
            ORDER BY b.trade_date DESC
            LIMIT ?
            """,
            (symbol, end_date, limit),
        ).fetchall()
        out = [dict(r) for r in rows]
        out.reverse()
        return out

    def load_market_series(self, end_date: str, limit: int) -> list[dict[str, Any]]:
        """Load ascending active full-market turnover series up to end_date."""
        if type(limit) is not int or limit < 1:
            raise Invalid("invalid limit")
        rows = self.db.execute(
            """
            SELECT md.trade_date, md.market_scope, md.total_turnover_cny, md.raw_turnover_unit,
                   md.total_volume_shares, md.raw_volume_unit, md.turnover_status, md.volume_status,
                   m.batch_id, m.source_id
            FROM v2_market_daily md
            JOIN v2_market_batches m ON md.batch_id = m.batch_id
            WHERE m.is_active = 1 AND m.status = 'ACCEPTED'
              AND md.trade_date <= ?
            ORDER BY md.trade_date DESC
            LIMIT ?
            """,
            (end_date, limit),
        ).fetchall()
        out = [dict(r) for r in rows]
        out.reverse()
        return out

    def load_sector_series(self, end_date: str, limit: int, taxonomy_version: str) -> list[dict[str, Any]]:
        """Load ascending active sector panels bound strictly to taxonomy_version."""
        text(taxonomy_version, "taxonomy_version", 80)
        if type(limit) is not int or limit < 1:
            raise Invalid("invalid limit")
        batch_rows = self.db.execute(
            """
            SELECT batch_id, trade_date, source_id, valid_sector_count, expected_sector_count, coverage_ratio
            FROM v2_market_batches
            WHERE is_active = 1 AND status = 'ACCEPTED'
              AND taxonomy_version = ? AND trade_date <= ?
            ORDER BY trade_date DESC
            LIMIT ?
            """,
            (taxonomy_version, end_date, limit),
        ).fetchall()
        result = []
        for br in reversed(batch_rows):
            sec_rows = self.db.execute(
                """
                SELECT sector_code, close, pct_change, turnover_cny, volume_shares, is_valid_for_coverage
                FROM v2_sector_daily
                WHERE batch_id = ?
                ORDER BY sector_code ASC
                """,
                (br["batch_id"],),
            ).fetchall()
            result.append(
                {
                    "trade_date": br["trade_date"],
                    "taxonomy_version": taxonomy_version,
                    "batch_id": br["batch_id"],
                    "source_id": br["source_id"],
                    "valid_sector_count": br["valid_sector_count"],
                    "expected_sector_count": br["expected_sector_count"],
                    "coverage_ratio": br["coverage_ratio"],
                    "sectors": [
                        {
                            "sector_code": sr["sector_code"],
                            "close": sr["close"],
                            "pct_change": sr["pct_change"],
                            "turnover_cny": sr["turnover_cny"],
                            "volume_shares": sr["volume_shares"],
                            "is_valid_for_coverage": bool(sr["is_valid_for_coverage"]),
                        }
                        for sr in sec_rows
                    ],
                }
            )
        return result
