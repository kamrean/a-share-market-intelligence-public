"""Transactional WAL SQLite store for V2 Stage 2 events, reminders, and cold archive."""

from __future__ import annotations

from contextlib import closing
from dataclasses import dataclass
from datetime import date, timedelta
import json
from pathlib import Path
import sqlite3
from typing import Any, Callable, Sequence
import uuid

from .models import Invalid, instant, stamp, text, utc_now
from .store import STORE_LIMIT, external_path
from .v2_contracts import V2Contract, load_v2_contract
from .v2_event_ingest import SHANGHAI_TZ, NormalizedEventCandidate

APPLICATION_ID = 0x56324532  # "V2E2"
SCHEMA_VERSION = 2
DATABASE_LIMIT = 2400 * 4096

ALLOWED_FINAL_STATUSES = frozenset({"confirmed", "cancelled"})
ALLOWED_RESOLVE_IMPACTS = frozenset({"high", "medium", "low"})

_BASE_SCHEMA_SQL = """
CREATE TABLE v2_events (
    event_id TEXT PRIMARY KEY,
    canonical_key TEXT UNIQUE NOT NULL,
    subject TEXT,
    action TEXT,
    object_name TEXT,
    report_period TEXT,
    title TEXT NOT NULL,
    summary TEXT NOT NULL,
    impact_sectors_json TEXT NOT NULL,
    impact_level TEXT NOT NULL,
    date_precision TEXT NOT NULL,
    event_date TEXT,
    event_date_end TEXT,
    raw_time_span TEXT,
    status TEXT NOT NULL,
    revision INTEGER NOT NULL,
    has_conflict INTEGER NOT NULL,
    needs_verification INTEGER NOT NULL,
    resonance_eligible INTEGER NOT NULL,
    is_active INTEGER NOT NULL,
    first_received_at TEXT NOT NULL,
    last_updated_at TEXT NOT NULL,
    referenced_run_ids_json TEXT NOT NULL
);
CREATE INDEX idx_v2_events_active_status ON v2_events(is_active, status, event_date);

CREATE TABLE v2_event_evidence (
    link_id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL REFERENCES v2_events(event_id),
    evidence_id TEXT NOT NULL,
    source_id TEXT NOT NULL,
    source_license TEXT NOT NULL,
    locator TEXT NOT NULL,
    title TEXT NOT NULL,
    summary TEXT NOT NULL,
    raw_time_span TEXT,
    source_timezone TEXT NOT NULL,
    published_at TEXT NOT NULL,
    received_at TEXT NOT NULL,
    parsed_event_date TEXT,
    parsed_date_precision TEXT NOT NULL,
    run_id TEXT NOT NULL,
    ingested_at TEXT NOT NULL,
    UNIQUE(event_id, evidence_id)
);
CREATE INDEX idx_v2_ev_received ON v2_event_evidence(event_id, received_at);

CREATE TABLE v2_event_revisions (
    rev_row_id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL REFERENCES v2_events(event_id),
    revision INTEGER NOT NULL,
    change_type TEXT NOT NULL,
    old_event_date TEXT,
    new_event_date TEXT,
    old_status TEXT,
    new_status TEXT NOT NULL,
    effective_received_at TEXT NOT NULL,
    detail_json TEXT NOT NULL,
    recorded_at TEXT NOT NULL
);
CREATE INDEX idx_v2_rev_event ON v2_event_revisions(event_id, revision);

CREATE TABLE v2_event_reminder_acks (
    ack_id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL REFERENCES v2_events(event_id),
    revision INTEGER NOT NULL,
    broadcast_date TEXT NOT NULL,
    reminder_key TEXT NOT NULL,
    run_id TEXT NOT NULL,
    trigger_reasons_json TEXT NOT NULL,
    acked_at TEXT NOT NULL,
    UNIQUE(event_id, revision, broadcast_date),
    UNIQUE(event_id, revision, reminder_key)
);

CREATE TABLE v2_cold_archive (
    archive_id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT UNIQUE NOT NULL,
    canonical_key TEXT NOT NULL,
    archived_revision INTEGER NOT NULL,
    final_status TEXT NOT NULL,
    impact_level TEXT NOT NULL,
    summary TEXT NOT NULL,
    impact_sectors_json TEXT NOT NULL,
    evidence_fingerprints_json TEXT NOT NULL,
    source_licenses_json TEXT NOT NULL,
    referenced_run_ids_json TEXT NOT NULL,
    archived_at TEXT NOT NULL
);
CREATE INDEX idx_v2_archive_key ON v2_cold_archive(canonical_key);
""".strip()

_BRIEF_PUBLICATIONS_TABLE_SQL = """
CREATE TABLE v2_brief_publications (
    run_id TEXT PRIMARY KEY,
    trade_date TEXT NOT NULL,
    as_of_utc TEXT NOT NULL,
    taxonomy_version TEXT NOT NULL,
    contract_version TEXT NOT NULL,
    execution_mode TEXT NOT NULL,
    input_fingerprint TEXT NOT NULL,
    stage4_fingerprint TEXT NOT NULL,
    markdown_sha256 TEXT NOT NULL,
    private_json_sha256 TEXT NOT NULL,
    eval_json_sha256 TEXT NOT NULL,
    markdown_path TEXT NOT NULL,
    private_json_path TEXT NOT NULL,
    eval_json_path TEXT NOT NULL,
    markdown_snapshot TEXT NOT NULL,
    acked_reminders_json TEXT NOT NULL,
    referenced_event_ids_json TEXT NOT NULL,
    published_at TEXT NOT NULL
)
""".strip()

_BRIEF_PUBLICATIONS_INDEX_SQL = (
    "CREATE INDEX idx_v2_brief_pub_date ON v2_brief_publications(trade_date, published_at)"
)

SCHEMA_V1 = f"""
{_BASE_SCHEMA_SQL}

PRAGMA user_version=1;
PRAGMA application_id={APPLICATION_ID};
"""

SCHEMA = f"""
{_BASE_SCHEMA_SQL}

{_BRIEF_PUBLICATIONS_TABLE_SQL};
{_BRIEF_PUBLICATIONS_INDEX_SQL};

PRAGMA user_version={SCHEMA_VERSION};
PRAGMA application_id={APPLICATION_ID};
"""


def _parse_date(val: Any, label: str = "date") -> date:
    if type(val) is not str or len(val) != 10:
        raise Invalid(f"invalid_{label}")
    try:
        parsed = date.fromisoformat(val)
    except ValueError as exc:
        raise Invalid(f"invalid_{label}") from exc
    if parsed.isoformat() != val:
        raise Invalid(f"invalid_{label}")
    return parsed


@dataclass(frozen=True)
class TradingCalendar:
    """Explicit bounded A-share exchange calendar with zero holiday guessing."""

    start_date: str
    end_date: str
    trading_days: frozenset[str]

    def __post_init__(self) -> None:
        sd = _parse_date(self.start_date, "calendar_start_date")
        ed = _parse_date(self.end_date, "calendar_end_date")
        if sd > ed:
            raise Invalid("calendar_start_after_end")
        for item in self.trading_days:
            d = _parse_date(item, "trading_day")
            if not sd <= d <= ed:
                raise Invalid(f"trading_day_outside_calendar_bounds:{item}")

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TradingCalendar:
        if not isinstance(data, dict):
            raise Invalid("calendar must be JSON object")
        days = data.get("trading_days")
        if not isinstance(days, list):
            raise Invalid("trading_days must be a list")
        return cls(
            start_date=str(data.get("start_date", "")),
            end_date=str(data.get("end_date", "")),
            trading_days=frozenset(str(x) for x in days),
        )

    @classmethod
    def from_json(cls, path_or_dict: str | Path | dict[str, Any]) -> TradingCalendar:
        if isinstance(path_or_dict, dict):
            return cls.from_dict(path_or_dict)
        p = Path(path_or_dict)
        try:
            raw = p.read_text(encoding="utf-8")
        except OSError as exc:
            raise Invalid(f"unreadable_calendar_file:{p}") from exc
        try:
            data = json.loads(raw)
        except ValueError as exc:
            raise Invalid("invalid_calendar_json") from exc
        return cls.from_dict(data)

    def covers_date(self, day: str) -> bool:
        _parse_date(day, "date")
        return self.start_date <= day <= self.end_date

    def covers_range(self, d1: str, d2: str) -> bool:
        _parse_date(d1, "date")
        _parse_date(d2, "date")
        low, high = (d1, d2) if d1 <= d2 else (d2, d1)
        return self.start_date <= low and high <= self.end_date

    def is_trading_day(self, day: str) -> bool:
        return self.covers_date(day) and day in self.trading_days

    def last_trading_day_before(self, target_date: str) -> tuple[str | None, bool]:
        """Return (last_trading_day_before_target, calendar_gap)."""
        target = _parse_date(target_date, "target_date")
        if not self.covers_date(target_date):
            return None, True
        prior_days = sorted(d for d in self.trading_days if d < target_date)
        if not prior_days:
            return None, True
        candidate = prior_days[-1]
        return candidate, False

    def trading_days_after(self, event_date: str, as_of_date: str) -> tuple[int | None, bool]:
        """Count A-share trading days strictly after event_date up to as_of_date."""
        _parse_date(event_date, "event_date")
        _parse_date(as_of_date, "as_of_date")
        if not self.covers_range(event_date, as_of_date):
            return None, True
        if as_of_date <= event_date:
            return 0, False
        count = sum(1 for d in self.trading_days if event_date < d <= as_of_date)
        return count, False


def _schema_signature(conn: sqlite3.Connection) -> list[tuple[Any, ...]]:
    return conn.execute(
        "SELECT type,name,tbl_name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name"
    ).fetchall()


def _verify_existing_db(path: Path) -> int:
    if not path.exists() or path.stat().st_size == 0:
        return 0
    sidecars = [Path(str(path) + suffix) for suffix in ("-journal", "-wal", "-shm")]
    if sum(p.stat().st_size for p in (path, *sidecars) if p.exists()) > STORE_LIMIT:
        raise Invalid("store size limit")
    try:
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as existing:
            user_ver = existing.execute("PRAGMA user_version").fetchone()[0]
            app_id = existing.execute("PRAGMA application_id").fetchone()[0]
            if app_id != APPLICATION_ID or user_ver not in (1, SCHEMA_VERSION):
                raise Invalid("unrelated or unsupported existing v2 event database")
            ref_sql = SCHEMA_V1 if user_ver == 1 else SCHEMA
            with closing(sqlite3.connect(":memory:")) as ref:
                ref.executescript(ref_sql)
                if _schema_signature(existing) != _schema_signature(ref):
                    raise Invalid("existing v2 event store schema mismatch")
            if existing.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                raise Invalid("existing v2 event store integrity failure")
            return int(user_ver)
    except sqlite3.Error as exc:
        raise Invalid("existing v2 event database cannot be safely opened") from exc


class ReminderConflictError(Invalid):
    """Raised when one or more reminders were already acked by another run_id."""

    def __init__(self, conflicting_event_ids: Sequence[str], detail: str = ""):
        self.conflicting_event_ids = tuple(sorted(set(str(x) for x in conflicting_event_ids)))
        msg = "reminder_conflict_with_other_run:" + ",".join(self.conflicting_event_ids)
        if detail:
            msg = f"{msg}:{detail}"
        super().__init__(msg)


def _merge_impact_level(old_level: str, new_level: str) -> str:
    rank = {"high": 3, "medium": 2, "low": 1, "unknown": 0}
    return new_level if rank.get(new_level, 0) > rank.get(old_level, 0) else old_level


class V2EventStore:
    """Persistent WAL SQLite store for V2 dual-timeline events, reminders, and archive."""

    def __init__(self, path: str | Path, *, contract: V2Contract | None = None):
        self.path = external_path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if self.path.exists() and self.path.stat().st_size > DATABASE_LIMIT:
            raise Invalid("store size limit")
        existing_version = _verify_existing_db(self.path)
        self.contract = contract if contract is not None else load_v2_contract()
        self.cooldown_days = int(self.contract.events_and_archive["cooldown_calendar_days"])
        self.max_awaiting_trading_days = int(
            self.contract.events_and_archive["awaiting_verification_max_trading_days"]
        )
        self.db = sqlite3.connect(self.path, timeout=5, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.execute("PRAGMA synchronous=FULL")
        if self.db.execute("PRAGMA page_size").fetchone()[0] != 4096:
            self.close()
            raise Invalid("unsupported SQLite page size")
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA max_page_count=2400")
        if existing_version == 0:
            self.db.executescript(SCHEMA)
        elif existing_version == 1:
            self.db.execute("BEGIN IMMEDIATE")
            try:
                self.db.execute(_BRIEF_PUBLICATIONS_TABLE_SQL)
                self.db.execute(_BRIEF_PUBLICATIONS_INDEX_SQL)
                self.db.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
                self.db.execute("COMMIT")
            except Exception:
                if self.db.in_transaction:
                    self.db.execute("ROLLBACK")
                self.close()
                raise

    def close(self) -> None:
        self.db.close()

    def __enter__(self) -> V2EventStore:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def _insert_revision(
        self,
        event_id: str,
        revision: int,
        change_type: str,
        old_event_date: str | None,
        new_event_date: str | None,
        old_status: str | None,
        new_status: str,
        effective_received_at: str,
        detail: dict[str, Any],
        now_iso: str,
    ) -> None:
        self.db.execute(
            """
            INSERT INTO v2_event_revisions (
                event_id, revision, change_type, old_event_date, new_event_date,
                old_status, new_status, effective_received_at, detail_json, recorded_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event_id,
                revision,
                change_type,
                old_event_date,
                new_event_date,
                old_status,
                new_status,
                effective_received_at,
                json.dumps(detail, ensure_ascii=False, sort_keys=True),
                now_iso,
            ),
        )

    def _archive_event_in_tx(
        self,
        ev_row: sqlite3.Row,
        *,
        final_status: str,
        impact_level: str,
        revision: int,
        referenced_runs: list[str],
        now_iso: str,
    ) -> None:
        ev_rows = self.db.execute(
            "SELECT evidence_id, source_license FROM v2_event_evidence WHERE event_id = ? ORDER BY link_id ASC",
            (ev_row["event_id"],),
        ).fetchall()
        fingerprints = [r["evidence_id"] for r in ev_rows]
        licenses = sorted({r["source_license"] for r in ev_rows})
        self.db.execute(
            """
            INSERT INTO v2_cold_archive (
                event_id, canonical_key, archived_revision, final_status, impact_level,
                summary, impact_sectors_json, evidence_fingerprints_json, source_licenses_json,
                referenced_run_ids_json, archived_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(event_id) DO UPDATE SET
                archived_revision = excluded.archived_revision,
                final_status = excluded.final_status,
                impact_level = excluded.impact_level,
                evidence_fingerprints_json = excluded.evidence_fingerprints_json,
                source_licenses_json = excluded.source_licenses_json,
                referenced_run_ids_json = excluded.referenced_run_ids_json,
                archived_at = excluded.archived_at
            """,
            (
                ev_row["event_id"],
                ev_row["canonical_key"],
                revision,
                final_status,
                impact_level,
                ev_row["summary"],
                ev_row["impact_sectors_json"],
                json.dumps(fingerprints, ensure_ascii=False),
                json.dumps(licenses, ensure_ascii=False),
                json.dumps(referenced_runs, ensure_ascii=False),
                now_iso,
            ),
        )

    def ingest_candidates(self, candidates: Sequence[NormalizedEventCandidate]) -> dict[str, Any]:
        """Deduplicate, merge by 4-tuple canonical key, and persist evidence atomically."""
        now_iso = stamp(utc_now())
        created_events = 0
        merged_evidence = 0
        duplicate_evidence_skipped = 0
        conflicts_flagged = 0
        rescheduled_count = 0
        touched_ids: list[str] = []

        self.db.execute("BEGIN IMMEDIATE")
        try:
            for cand in candidates:
                existing = self.db.execute(
                    "SELECT * FROM v2_events WHERE canonical_key = ?",
                    (cand.canonical_key,),
                ).fetchone()

                if existing is None:
                    event_id = str(uuid.uuid4())
                    resonance = (
                        1
                        if (cand.date_precision == "exact_day" and not cand.needs_verification)
                        else 0
                    )
                    self.db.execute(
                        """
                        INSERT INTO v2_events (
                            event_id, canonical_key, subject, action, object_name, report_period,
                            title, summary, impact_sectors_json, impact_level,
                            date_precision, event_date, event_date_end, raw_time_span,
                            status, revision, has_conflict, needs_verification, resonance_eligible,
                            is_active, first_received_at, last_updated_at, referenced_run_ids_json
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'upcoming', 1, 0, ?, ?, 1, ?, ?, '[]')
                        """,
                        (
                            event_id,
                            cand.canonical_key,
                            cand.subject,
                            cand.action,
                            cand.object_name,
                            cand.report_period,
                            cand.title,
                            cand.summary,
                            json.dumps(list(cand.impact_sectors), ensure_ascii=False),
                            cand.impact_level,
                            cand.date_precision,
                            cand.event_date,
                            cand.event_date_end,
                            cand.raw_time_span,
                            1 if cand.needs_verification else 0,
                            resonance,
                            cand.received_at,
                            now_iso,
                        ),
                    )
                    self.db.execute(
                        """
                        INSERT INTO v2_event_evidence (
                            event_id, evidence_id, source_id, source_license, locator, title, summary,
                            raw_time_span, source_timezone, published_at, received_at,
                            parsed_event_date, parsed_date_precision, run_id, ingested_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            event_id,
                            cand.evidence_id,
                            cand.source_id,
                            cand.source_license,
                            cand.locator,
                            cand.title,
                            cand.summary,
                            cand.raw_time_span,
                            cand.source_timezone,
                            cand.published_at,
                            cand.received_at,
                            cand.event_date,
                            cand.date_precision,
                            cand.run_id,
                            now_iso,
                        ),
                    )
                    self._insert_revision(
                        event_id,
                        1,
                        "created",
                        None,
                        cand.event_date,
                        None,
                        "upcoming",
                        cand.received_at,
                        {"source_id": cand.source_id, "date_precision": cand.date_precision},
                        now_iso,
                    )
                    created_events += 1
                    touched_ids.append(event_id)
                    continue

                event_id = existing["event_id"]
                dup = self.db.execute(
                    "SELECT link_id FROM v2_event_evidence WHERE event_id = ? AND evidence_id = ?",
                    (event_id, cand.evidence_id),
                ).fetchone()
                if dup is not None:
                    duplicate_evidence_skipped += 1
                    continue

                self.db.execute(
                    """
                    INSERT INTO v2_event_evidence (
                        event_id, evidence_id, source_id, source_license, locator, title, summary,
                        raw_time_span, source_timezone, published_at, received_at,
                        parsed_event_date, parsed_date_precision, run_id, ingested_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        event_id,
                        cand.evidence_id,
                        cand.source_id,
                        cand.source_license,
                        cand.locator,
                        cand.title,
                        cand.summary,
                        cand.raw_time_span,
                        cand.source_timezone,
                        cand.published_at,
                        cand.received_at,
                        cand.event_date,
                        cand.date_precision,
                        cand.run_id,
                        now_iso,
                    ),
                )
                merged_evidence += 1
                if event_id not in touched_ids:
                    touched_ids.append(event_id)

                old_sectors = set(json.loads(existing["impact_sectors_json"]))
                new_sectors = sorted(old_sectors | set(cand.impact_sectors))
                merged_impact = _merge_impact_level(existing["impact_level"], cand.impact_level)
                first_rec = min(existing["first_received_at"], cand.received_at)

                old_rev = int(existing["revision"])
                old_prec = existing["date_precision"]
                old_date = existing["event_date"]
                old_status = existing["status"]
                new_rev = old_rev
                new_prec = old_prec
                new_date = old_date
                new_raw_span = existing["raw_time_span"]
                new_status = old_status
                has_conflict = int(existing["has_conflict"])
                needs_verif = int(existing["needs_verification"])
                resonance_elig = int(existing["resonance_eligible"])
                change_rec: tuple[str, dict[str, Any]] | None = None

                if cand.date_precision == "exact_day" and cand.event_date is not None:
                    if cand.is_official_reschedule:
                        new_rev += 1
                        new_status = "rescheduled"
                        new_prec = "exact_day"
                        new_date = cand.event_date
                        new_raw_span = cand.raw_time_span
                        has_conflict = 0
                        needs_verif = 0
                        resonance_elig = 1
                        rescheduled_count += 1
                        change_rec = (
                            "rescheduled",
                            {"source_id": cand.source_id, "evidence_id": cand.evidence_id},
                        )
                    elif has_conflict:
                        pass
                    elif old_prec != "exact_day":
                        new_rev += 1
                        new_prec = "exact_day"
                        new_date = cand.event_date
                        new_raw_span = cand.raw_time_span
                        needs_verif = 0
                        resonance_elig = 1
                        change_rec = (
                            "date_upgraded",
                            {"source_id": cand.source_id, "evidence_id": cand.evidence_id},
                        )
                    elif old_date == cand.event_date:
                        pass
                    else:
                        new_rev += 1
                        has_conflict = 1
                        needs_verif = 1
                        resonance_elig = 0
                        conflicts_flagged += 1
                        change_rec = (
                            "conflict_flagged",
                            {
                                "source_id": cand.source_id,
                                "existing_date": old_date,
                                "conflicting_date": cand.event_date,
                                "evidence_id": cand.evidence_id,
                            },
                        )
                elif old_prec != "exact_day" and new_raw_span is None and cand.raw_time_span is not None:
                    new_raw_span = cand.raw_time_span

                self.db.execute(
                    """
                    UPDATE v2_events
                    SET impact_sectors_json = ?, impact_level = ?, date_precision = ?,
                        event_date = ?, raw_time_span = ?, status = ?, revision = ?,
                        has_conflict = ?, needs_verification = ?, resonance_eligible = ?,
                        first_received_at = ?, last_updated_at = ?
                    WHERE event_id = ?
                    """,
                    (
                        json.dumps(new_sectors, ensure_ascii=False),
                        merged_impact,
                        new_prec,
                        new_date,
                        new_raw_span,
                        new_status,
                        new_rev,
                        has_conflict,
                        needs_verif,
                        resonance_elig,
                        first_rec,
                        now_iso,
                        event_id,
                    ),
                )
                if change_rec is not None:
                    self._insert_revision(
                        event_id,
                        new_rev,
                        change_rec[0],
                        old_date,
                        new_date,
                        old_status,
                        new_status,
                        cand.received_at,
                        change_rec[1],
                        now_iso,
                    )

            self.db.execute("COMMIT")
            return {
                "status": "OK",
                "created_events": created_events,
                "merged_evidence": merged_evidence,
                "duplicate_evidence_skipped": duplicate_evidence_skipped,
                "conflicts_flagged": conflicts_flagged,
                "rescheduled_count": rescheduled_count,
                "touched_event_ids": touched_ids,
            }
        except Exception:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    def query_due_reminders(
        self,
        as_of_date: str,
        calendar: TradingCalendar,
        *,
        as_of_utc: str | None = None,
    ) -> dict[str, Any]:
        """Strictly read-only query returning due cooldown/fallback reminders and verification buckets."""
        as_of_d = _parse_date(as_of_date, "as_of_date")
        cutoff_utc = stamp(instant(as_of_utc)) if as_of_utc is not None else None
        cal_covered = calendar.covers_date(as_of_date)
        is_td = calendar.is_trading_day(as_of_date)

        rows = self.db.execute("SELECT * FROM v2_events ORDER BY event_date ASC, event_id ASC").fetchall()

        due_reminders: list[dict[str, Any]] = []
        due_today_verification: list[dict[str, Any]] = []
        needs_verification: list[dict[str, Any]] = []
        overdue_pending_lifecycle: list[dict[str, Any]] = []

        for row in rows:
            event_id = row["event_id"]
            if cutoff_utc is not None:
                visible = self.db.execute(
                    "SELECT COUNT(*) FROM v2_event_evidence WHERE event_id = ? AND received_at <= ?",
                    (event_id, cutoff_utc),
                ).fetchone()[0]
                if visible == 0:
                    continue
            else:
                rec_sh_date = instant(row["first_received_at"]).astimezone(SHANGHAI_TZ).date().isoformat()
                if rec_sh_date > as_of_date:
                    continue

            if not row["is_active"] or row["status"] in ("confirmed", "cancelled", "expired_unverified", "pruned"):
                continue

            sectors = json.loads(row["impact_sectors_json"])
            base_item = {
                "event_id": event_id,
                "revision": int(row["revision"]),
                "title": row["title"],
                "summary": row["summary"],
                "status": row["status"],
                "date_precision": row["date_precision"],
                "event_date": row["event_date"],
                "event_date_end": row["event_date_end"],
                "raw_time_span": row["raw_time_span"],
                "impact_sectors": sectors,
                "impact_level": row["impact_level"],
                "has_conflict": bool(row["has_conflict"]),
            }

            if row["has_conflict"] or row["needs_verification"] or row["date_precision"] != "exact_day" or row["event_date"] is None:
                reason = "conflict" if row["has_conflict"] else row["date_precision"]
                needs_verification.append({**base_item, "reason": reason})
                continue

            ev_date = row["event_date"]
            if ev_date == as_of_date:
                due_today_verification.append(base_item)
                continue

            if ev_date < as_of_date:
                overdue_pending_lifecycle.append(base_item)
                continue

            # Future exact_day event (ev_date > as_of_date)
            if not cal_covered:
                needs_verification.append({**base_item, "reason": "calendar_gap_as_of_date"})
                continue

            if not is_td:
                # Defer future reminders on non-trading days without resetting cooldown.
                continue

            rev = int(row["revision"])
            already_acked = self.db.execute(
                "SELECT 1 FROM v2_event_reminder_acks WHERE event_id = ? AND revision = ? AND broadcast_date = ?",
                (event_id, rev, as_of_date),
            ).fetchone()
            if already_acked is not None:
                continue

            last_ack = self.db.execute(
                "SELECT MAX(broadcast_date) AS last_bd FROM v2_event_reminder_acks WHERE event_id = ? AND revision = ?",
                (event_id, rev),
            ).fetchone()["last_bd"]

            triggers: list[str] = []
            if last_ack is None:
                triggers.append("initial_broadcast")
            else:
                days_since = (as_of_d - _parse_date(last_ack, "last_broadcast_date")).days
                if days_since >= self.cooldown_days:
                    triggers.append("cooldown_3d")

            last_td, gap = calendar.last_trading_day_before(ev_date)
            if gap:
                needs_verification.append({**base_item, "reason": "calendar_gap_target_fallback"})
                continue
            if last_td == as_of_date:
                triggers.append("last_trading_day_fallback")

            if triggers:
                days_left = (_parse_date(ev_date, "event_date") - as_of_d).days
                due_reminders.append(
                    {
                        **base_item,
                        "days_remaining": days_left,
                        "trigger_reasons": triggers,
                    }
                )

        return {
            "as_of_date": as_of_date,
            "is_trading_day": is_td,
            "calendar_covered": cal_covered,
            "due_reminders": due_reminders,
            "due_today_verification": due_today_verification,
            "needs_verification": needs_verification,
            "overdue_pending_lifecycle": overdue_pending_lifecycle,
        }

    def _ack_reminder_in_tx(
        self,
        event_id: str,
        revision: int,
        broadcast_date: str,
        run_id: str,
        *,
        reminder_key: str,
        trigger_reasons: Sequence[str],
        now_iso: str,
    ) -> dict[str, Any]:
        ev = self.db.execute(
            "SELECT event_id, revision FROM v2_events WHERE event_id = ?",
            (event_id,),
        ).fetchone()
        if ev is None:
            raise Invalid(f"unknown_event_id:{event_id}")
        if int(ev["revision"]) != revision:
            raise Invalid(f"stale_revision_for_ack:{revision}!={ev['revision']}")

        existing = self.db.execute(
            """
            SELECT ack_id, broadcast_date, reminder_key, run_id
            FROM v2_event_reminder_acks
            WHERE event_id = ? AND revision = ? AND (broadcast_date = ? OR reminder_key = ?)
            """,
            (event_id, revision, broadcast_date, reminder_key),
        ).fetchone()
        if existing is not None:
            return {
                "status": "IDEMPOTENT_SKIP",
                "written": False,
                "ack_id": existing["ack_id"],
                "existing_run_id": existing["run_id"],
                "event_id": event_id,
                "revision": revision,
                "broadcast_date": existing["broadcast_date"],
                "reminder_key": existing["reminder_key"],
            }

        cur = self.db.execute(
            """
            INSERT INTO v2_event_reminder_acks (
                event_id, revision, broadcast_date, reminder_key,
                run_id, trigger_reasons_json, acked_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event_id,
                revision,
                broadcast_date,
                reminder_key,
                run_id,
                json.dumps(list(trigger_reasons), ensure_ascii=False),
                now_iso,
            ),
        )
        return {
            "status": "ACKED",
            "written": True,
            "ack_id": cur.lastrowid,
            "event_id": event_id,
            "revision": revision,
            "broadcast_date": broadcast_date,
            "reminder_key": reminder_key,
        }

    def ack_reminder(
        self,
        event_id: str,
        revision: int,
        broadcast_date: str,
        run_id: str,
        *,
        reminder_key: str | None = None,
        trigger_reasons: Sequence[str] = (),
    ) -> dict[str, Any]:
        """Idempotently persist reminder broadcast acknowledgement after real delivery."""
        text(event_id, "event_id", 80)
        if type(revision) is not int or revision < 1:
            raise Invalid("invalid_revision")
        _parse_date(broadcast_date, "broadcast_date")
        text(run_id, "run_id", 120)
        r_key = reminder_key or f"{broadcast_date}:{run_id}"
        now_iso = stamp(utc_now())

        self.db.execute("BEGIN IMMEDIATE")
        try:
            res = self._ack_reminder_in_tx(
                event_id,
                revision,
                broadcast_date,
                run_id,
                reminder_key=r_key,
                trigger_reasons=trigger_reasons,
                now_iso=now_iso,
            )
            if not res["written"]:
                self.db.execute("ROLLBACK")
                res.pop("existing_run_id", None)
                res.pop("reminder_key", None)
                return res
            self.db.execute("COMMIT")
            return res
        except Exception:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    def _mark_event_referenced_in_tx(self, event_id: str, run_id: str, now_iso: str) -> dict[str, Any]:
        row = self.db.execute("SELECT * FROM v2_events WHERE event_id = ?", (event_id,)).fetchone()
        if row is None:
            raise Invalid(f"unknown_event_id:{event_id}")
        refs = json.loads(row["referenced_run_ids_json"])
        if run_id not in refs:
            refs.append(run_id)
            self.db.execute(
                "UPDATE v2_events SET referenced_run_ids_json = ?, last_updated_at = ? WHERE event_id = ?",
                (json.dumps(refs, ensure_ascii=False), now_iso, event_id),
            )
        return {"event_id": event_id, "referenced_run_ids": refs}

    def mark_event_referenced(self, event_id: str, run_id: str) -> dict[str, Any]:
        """Bind a historical brief/decision run_id so pruning preserves archive provenance."""
        text(event_id, "event_id", 80)
        text(run_id, "run_id", 120)
        now_iso = stamp(utc_now())

        self.db.execute("BEGIN IMMEDIATE")
        try:
            res = self._mark_event_referenced_in_tx(event_id, run_id, now_iso)
            self.db.execute("COMMIT")
            return res
        except Exception:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    @staticmethod
    def _row_to_publication_dict(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "run_id": row["run_id"],
            "trade_date": row["trade_date"],
            "as_of_utc": row["as_of_utc"],
            "taxonomy_version": row["taxonomy_version"],
            "contract_version": row["contract_version"],
            "execution_mode": row["execution_mode"],
            "input_fingerprint": row["input_fingerprint"],
            "stage4_fingerprint": row["stage4_fingerprint"],
            "markdown_sha256": row["markdown_sha256"],
            "private_json_sha256": row["private_json_sha256"],
            "eval_json_sha256": row["eval_json_sha256"],
            "markdown_path": row["markdown_path"],
            "private_json_path": row["private_json_path"],
            "eval_json_path": row["eval_json_path"],
            "markdown_snapshot": row["markdown_snapshot"],
            "acked_reminders": json.loads(row["acked_reminders_json"]),
            "referenced_event_ids": json.loads(row["referenced_event_ids_json"]),
            "published_at": row["published_at"],
        }

    def get_brief_publication(self, run_id: str) -> dict[str, Any] | None:
        """Read-only lookup of a committed Stage 5 publication record by run_id."""
        text(run_id, "run_id", 120)
        row = self.db.execute(
            "SELECT * FROM v2_brief_publications WHERE run_id = ?",
            (run_id,),
        ).fetchone()
        return self._row_to_publication_dict(row) if row is not None else None

    def list_brief_publications(self, trade_date: str | None = None) -> list[dict[str, Any]]:
        """List committed Stage 5 publications ordered chronologically."""
        if trade_date is not None:
            _parse_date(trade_date, "trade_date")
            rows = self.db.execute(
                "SELECT * FROM v2_brief_publications WHERE trade_date = ? ORDER BY published_at ASC, run_id ASC",
                (trade_date,),
            ).fetchall()
        else:
            rows = self.db.execute(
                "SELECT * FROM v2_brief_publications ORDER BY published_at ASC, run_id ASC"
            ).fetchall()
        return [self._row_to_publication_dict(r) for r in rows]

    def commit_brief_publication(
        self,
        *,
        run_id: str,
        trade_date: str,
        as_of_utc: str,
        taxonomy_version: str,
        contract_version: str,
        execution_mode: str,
        input_fingerprint: str,
        stage4_fingerprint: str,
        markdown_sha256: str,
        private_json_sha256: str,
        eval_json_sha256: str,
        markdown_path: str,
        private_json_path: str,
        eval_json_path: str,
        markdown_snapshot: str,
        reminders_to_ack: Sequence[dict[str, Any]] = (),
        referenced_event_ids: Sequence[str] = (),
        fault_hook: Callable[[str], None] | None = None,
    ) -> dict[str, Any]:
        """Atomically record brief publication, referenced events, and reminder ACKs in one S2 transaction."""
        clean_run_id = text(run_id, "run_id", 120)
        _parse_date(trade_date, "trade_date")
        clean_as_of = stamp(instant(as_of_utc))
        clean_tax = text(taxonomy_version, "taxonomy_version", 80)
        clean_con = text(contract_version, "contract_version", 40)
        clean_mode = text(execution_mode, "execution_mode", 64)
        clean_in_fp = text(input_fingerprint, "input_fingerprint", 128)
        clean_s4_fp = text(stage4_fingerprint, "stage4_fingerprint", 128)
        clean_md_sha = text(markdown_sha256, "markdown_sha256", 128)
        clean_json_sha = text(private_json_sha256, "private_json_sha256", 128)
        clean_eval_sha = text(eval_json_sha256, "eval_json_sha256", 128)
        clean_md_path = text(markdown_path, "markdown_path", 512)
        clean_json_path = text(private_json_path, "private_json_path", 512)
        clean_eval_path = text(eval_json_path, "eval_json_path", 512)
        clean_md = text(markdown_snapshot, "markdown_snapshot", 65536)

        norm_reminders: list[dict[str, Any]] = []
        seen_rem_keys: set[tuple[str, int, str]] = set()
        for item in reminders_to_ack:
            if not isinstance(item, dict):
                raise Invalid("reminder_ack_item_must_be_object")
            eid = text(item.get("event_id"), "event_id", 80)
            rev = item.get("revision")
            if type(rev) is not int or rev < 1:
                raise Invalid("invalid_revision")
            bd = _parse_date(item.get("broadcast_date", trade_date), "broadcast_date").isoformat()
            r_key = text(item.get("reminder_key") or f"{bd}:{clean_run_id}", "reminder_key", 160)
            reasons = list(item.get("trigger_reasons", ()))
            uniq = (eid, rev, bd)
            if uniq in seen_rem_keys:
                raise Invalid(f"duplicate_reminder_in_batch:{eid}:{rev}:{bd}")
            seen_rem_keys.add(uniq)
            norm_reminders.append(
                {
                    "event_id": eid,
                    "revision": rev,
                    "broadcast_date": bd,
                    "reminder_key": r_key,
                    "trigger_reasons": reasons,
                }
            )

        norm_refs = sorted({text(eid, "event_id", 80) for eid in referenced_event_ids})
        now_iso = stamp(utc_now())

        self.db.execute("BEGIN IMMEDIATE")
        try:
            existing_pub = self.db.execute(
                "SELECT * FROM v2_brief_publications WHERE run_id = ?",
                (clean_run_id,),
            ).fetchone()
            if existing_pub is not None:
                matches = (
                    existing_pub["trade_date"] == trade_date
                    and existing_pub["as_of_utc"] == clean_as_of
                    and existing_pub["taxonomy_version"] == clean_tax
                    and existing_pub["contract_version"] == clean_con
                    and existing_pub["execution_mode"] == clean_mode
                    and existing_pub["input_fingerprint"] == clean_in_fp
                    and existing_pub["stage4_fingerprint"] == clean_s4_fp
                    and existing_pub["markdown_sha256"] == clean_md_sha
                    and existing_pub["private_json_sha256"] == clean_json_sha
                )
                self.db.execute("ROLLBACK")
                if not matches:
                    raise Invalid("run_id_conflict_payload_mismatch")
                return {
                    "status": "IDEMPOTENT_REPLAY",
                    "committed": False,
                    "publication": self._row_to_publication_dict(existing_pub),
                }

            conflicting_eids: list[str] = []
            for rem in norm_reminders:
                ev = self.db.execute(
                    "SELECT event_id, revision FROM v2_events WHERE event_id = ?",
                    (rem["event_id"],),
                ).fetchone()
                if ev is None:
                    raise Invalid(f"unknown_event_id:{rem['event_id']}")
                if int(ev["revision"]) != rem["revision"]:
                    raise Invalid(f"stale_revision_for_ack:{rem['revision']}!={ev['revision']}")
                conflict_row = self.db.execute(
                    """
                    SELECT ack_id, run_id
                    FROM v2_event_reminder_acks
                    WHERE event_id = ? AND revision = ? AND (broadcast_date = ? OR reminder_key = ?)
                    """,
                    (rem["event_id"], rem["revision"], rem["broadcast_date"], rem["reminder_key"]),
                ).fetchone()
                if conflict_row is not None and conflict_row["run_id"] != clean_run_id:
                    conflicting_eids.append(rem["event_id"])

            if conflicting_eids:
                self.db.execute("ROLLBACK")
                raise ReminderConflictError(conflicting_eids)

            for eid in norm_refs:
                self._mark_event_referenced_in_tx(eid, clean_run_id, now_iso)
            if fault_hook is not None:
                fault_hook("after_refs")

            acked_summary: list[dict[str, Any]] = []
            for idx, rem in enumerate(norm_reminders):
                res = self._ack_reminder_in_tx(
                    rem["event_id"],
                    rem["revision"],
                    rem["broadcast_date"],
                    clean_run_id,
                    reminder_key=rem["reminder_key"],
                    trigger_reasons=rem["trigger_reasons"],
                    now_iso=now_iso,
                )
                acked_summary.append(
                    {
                        "event_id": rem["event_id"],
                        "revision": rem["revision"],
                        "broadcast_date": rem["broadcast_date"],
                        "reminder_key": rem["reminder_key"],
                        "trigger_reasons": rem["trigger_reasons"],
                        "ack_id": res["ack_id"],
                    }
                )
                if idx == 0 and len(norm_reminders) > 1 and fault_hook is not None:
                    fault_hook("between_reminder_acks")

            self.db.execute(
                """
                INSERT INTO v2_brief_publications (
                    run_id, trade_date, as_of_utc, taxonomy_version, contract_version,
                    execution_mode, input_fingerprint, stage4_fingerprint,
                    markdown_sha256, private_json_sha256, eval_json_sha256,
                    markdown_path, private_json_path, eval_json_path,
                    markdown_snapshot, acked_reminders_json, referenced_event_ids_json, published_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    clean_run_id,
                    trade_date,
                    clean_as_of,
                    clean_tax,
                    clean_con,
                    clean_mode,
                    clean_in_fp,
                    clean_s4_fp,
                    clean_md_sha,
                    clean_json_sha,
                    clean_eval_sha,
                    clean_md_path,
                    clean_json_path,
                    clean_eval_path,
                    clean_md,
                    json.dumps(acked_summary, ensure_ascii=False),
                    json.dumps(norm_refs, ensure_ascii=False),
                    now_iso,
                ),
            )
            if fault_hook is not None:
                fault_hook("before_commit")

            self.db.execute("COMMIT")
            if fault_hook is not None:
                fault_hook("after_commit_before_return")

            pub_row = self.db.execute(
                "SELECT * FROM v2_brief_publications WHERE run_id = ?",
                (clean_run_id,),
            ).fetchone()
            assert pub_row is not None
            return {
                "status": "COMMITTED",
                "committed": True,
                "publication": self._row_to_publication_dict(pub_row),
            }
        except Exception:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    def advance_lifecycle(self, as_of_date: str, calendar: TradingCalendar) -> dict[str, Any]:
        """Move due events to awaiting_verification and expire unverified zombies after 5 trading days."""
        _parse_date(as_of_date, "as_of_date")
        now_iso = stamp(utc_now())
        as_of_cutoff_utc = stamp(instant(f"{as_of_date}T15:00:00+08:00"))
        moved_to_awaiting: list[str] = []
        expired_ids: list[str] = []
        archived_ids: list[str] = []
        calendar_gaps: list[dict[str, Any]] = []

        self.db.execute("BEGIN IMMEDIATE")
        try:
            rows = self.db.execute(
                "SELECT * FROM v2_events WHERE is_active = 1 AND date_precision = 'exact_day' AND event_date IS NOT NULL"
            ).fetchall()

            for row in rows:
                event_id = row["event_id"]
                ev_date = row["event_date"]
                status = row["status"]
                rev = int(row["revision"])

                if ev_date <= as_of_date and status in ("upcoming", "rescheduled"):
                    new_rev = rev + 1
                    self.db.execute(
                        "UPDATE v2_events SET status = 'awaiting_verification', revision = ?, last_updated_at = ? WHERE event_id = ?",
                        (new_rev, now_iso, event_id),
                    )
                    self._insert_revision(
                        event_id,
                        new_rev,
                        "status_changed",
                        ev_date,
                        ev_date,
                        status,
                        "awaiting_verification",
                        as_of_cutoff_utc,
                        {"as_of_date": as_of_date},
                        now_iso,
                    )
                    status = "awaiting_verification"
                    rev = new_rev
                    moved_to_awaiting.append(event_id)

                if status == "awaiting_verification":
                    td_after, gap = calendar.trading_days_after(ev_date, as_of_date)
                    if gap or td_after is None:
                        calendar_gaps.append({"event_id": event_id, "event_date": ev_date, "as_of_date": as_of_date})
                        continue
                    if td_after > self.max_awaiting_trading_days:
                        new_rev = rev + 1
                        self.db.execute(
                            """
                            UPDATE v2_events
                            SET status = 'expired_unverified', revision = ?, is_active = 0, last_updated_at = ?
                            WHERE event_id = ?
                            """,
                            (new_rev, now_iso, event_id),
                        )
                        self._insert_revision(
                            event_id,
                            new_rev,
                            "expired_unverified",
                            ev_date,
                            ev_date,
                            "awaiting_verification",
                            "expired_unverified",
                            as_of_cutoff_utc,
                            {"trading_days_after": td_after, "as_of_date": as_of_date},
                            now_iso,
                        )
                        expired_ids.append(event_id)
                        refs = json.loads(row["referenced_run_ids_json"])
                        if refs:
                            self._archive_event_in_tx(
                                row,
                                final_status="expired_unverified",
                                impact_level=row["impact_level"],
                                revision=new_rev,
                                referenced_runs=refs,
                                now_iso=now_iso,
                            )
                            archived_ids.append(event_id)

            self.db.execute("COMMIT")
            return {
                "as_of_date": as_of_date,
                "moved_to_awaiting": moved_to_awaiting,
                "expired_unverified": expired_ids,
                "cold_archived": archived_ids,
                "calendar_gaps": calendar_gaps,
            }
        except Exception:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    def resolve_event(
        self,
        event_id: str,
        *,
        final_status: str,
        impact_level: str,
        note: str = "",
        run_id: str | None = None,
        effective_at: str | None = None,
    ) -> dict[str, Any]:
        """Resolve an event as confirmed/cancelled, prune low-impact/cancelled, and preserve archive if referenced."""
        text(event_id, "event_id", 80)
        if final_status not in ALLOWED_FINAL_STATUSES:
            raise Invalid(f"invalid_final_status:{final_status}")
        if impact_level not in ALLOWED_RESOLVE_IMPACTS:
            raise Invalid(f"invalid_impact_level:{impact_level}")
        now_iso = stamp(utc_now())
        eff_iso = stamp(instant(effective_at)) if effective_at is not None else now_iso

        self.db.execute("BEGIN IMMEDIATE")
        try:
            row = self.db.execute("SELECT * FROM v2_events WHERE event_id = ?", (event_id,)).fetchone()
            if row is None:
                raise Invalid(f"unknown_event_id:{event_id}")

            refs = json.loads(row["referenced_run_ids_json"])
            if run_id is not None:
                text(run_id, "run_id", 120)
                if run_id not in refs:
                    refs.append(run_id)

            should_prune = final_status == "cancelled" or (
                final_status == "confirmed" and impact_level == "low"
            )
            new_rev = int(row["revision"]) + 1
            stored_status = "pruned" if (should_prune and final_status == "confirmed") else final_status
            new_active = 0 if should_prune else 1

            self.db.execute(
                """
                UPDATE v2_events
                SET status = ?, impact_level = ?, revision = ?, is_active = ?,
                    needs_verification = 0, last_updated_at = ?, referenced_run_ids_json = ?
                WHERE event_id = ?
                """,
                (
                    stored_status,
                    impact_level,
                    new_rev,
                    new_active,
                    now_iso,
                    json.dumps(refs, ensure_ascii=False),
                    event_id,
                ),
            )
            self._insert_revision(
                event_id,
                new_rev,
                "pruned" if should_prune else "status_changed",
                row["event_date"],
                row["event_date"],
                row["status"],
                stored_status,
                eff_iso,
                {"final_status": final_status, "impact_level": impact_level, "note": note},
                now_iso,
            )

            archived = False
            if should_prune and refs:
                self._archive_event_in_tx(
                    row,
                    final_status=final_status,
                    impact_level=impact_level,
                    revision=new_rev,
                    referenced_runs=refs,
                    now_iso=now_iso,
                )
                archived = True

            self.db.execute("COMMIT")
            return {
                "event_id": event_id,
                "status": stored_status,
                "final_status": final_status,
                "impact_level": impact_level,
                "is_active": bool(new_active),
                "cold_archived": archived,
                "revision": new_rev,
            }
        except Exception:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    def list_active_events(self) -> list[dict[str, Any]]:
        """List currently active events (pruned and expired items excluded)."""
        rows = self.db.execute(
            "SELECT * FROM v2_events WHERE is_active = 1 ORDER BY event_date ASC, event_id ASC"
        ).fetchall()
        return [self._row_to_event_dict(r) for r in rows]

    def lookup_archive(
        self,
        event_id: str | None = None,
        *,
        run_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """Query cold-archived historical evidence records by event_id or referenced run_id."""
        if event_id is not None:
            rows = self.db.execute(
                "SELECT * FROM v2_cold_archive WHERE event_id = ? ORDER BY archive_id ASC",
                (event_id,),
            ).fetchall()
        else:
            rows = self.db.execute("SELECT * FROM v2_cold_archive ORDER BY archive_id ASC").fetchall()

        results = []
        for r in rows:
            ref_runs = json.loads(r["referenced_run_ids_json"])
            if run_id is not None and run_id not in ref_runs:
                continue
            ev_details = [
                dict(er)
                for er in self.db.execute(
                    """
                    SELECT evidence_id, source_id, source_license, locator, title,
                           raw_time_span, source_timezone, published_at, received_at
                    FROM v2_event_evidence
                    WHERE event_id = ?
                    ORDER BY link_id ASC
                    """,
                    (r["event_id"],),
                ).fetchall()
            ]
            results.append(
                {
                    "event_id": r["event_id"],
                    "canonical_key": r["canonical_key"],
                    "archived_revision": int(r["archived_revision"]),
                    "final_status": r["final_status"],
                    "impact_level": r["impact_level"],
                    "summary": r["summary"],
                    "impact_sectors": json.loads(r["impact_sectors_json"]),
                    "evidence_fingerprints": json.loads(r["evidence_fingerprints_json"]),
                    "source_licenses": json.loads(r["source_licenses_json"]),
                    "referenced_run_ids": ref_runs,
                    "archived_at": r["archived_at"],
                    "evidence_records": ev_details,
                }
            )
        return results

    def load_events_as_of(self, as_of_utc: str, *, active_only: bool = False) -> list[dict[str, Any]]:
        """Point-in-time replay reader exposing strictly evidence with received_at <= as_of_utc."""
        cutoff = stamp(instant(as_of_utc))
        events = self.db.execute(
            "SELECT * FROM v2_events ORDER BY first_received_at ASC, event_id ASC"
        ).fetchall()

        out: list[dict[str, Any]] = []
        for ev in events:
            ev_rows = self.db.execute(
                """
                SELECT * FROM v2_event_evidence
                WHERE event_id = ? AND received_at <= ?
                ORDER BY received_at ASC, link_id ASC
                """,
                (ev["event_id"], cutoff),
            ).fetchall()
            if not ev_rows:
                continue

            revs = self.db.execute(
                """
                SELECT * FROM v2_event_revisions
                WHERE event_id = ? AND effective_received_at <= ?
                ORDER BY rev_row_id ASC
                """,
                (ev["event_id"], cutoff),
            ).fetchall()

            eff_date = ev_rows[0]["parsed_event_date"]
            eff_prec = ev_rows[0]["parsed_date_precision"]
            eff_status = "upcoming"
            eff_conflict = False
            for rv in revs:
                if rv["new_event_date"] is not None:
                    eff_date = rv["new_event_date"]
                if rv["new_status"]:
                    eff_status = rv["new_status"]
                if rv["change_type"] == "conflict_flagged":
                    eff_conflict = True
                elif rv["change_type"] == "rescheduled":
                    eff_conflict = False
                    eff_prec = "exact_day"
                elif rv["change_type"] == "date_upgraded":
                    eff_prec = "exact_day"

            if active_only and eff_status in ("expired_unverified", "pruned", "cancelled"):
                continue

            out.append(
                {
                    "event_id": ev["event_id"],
                    "canonical_key": ev["canonical_key"],
                    "title": ev["title"],
                    "summary": ev["summary"],
                    "impact_sectors": json.loads(ev["impact_sectors_json"]),
                    "impact_level": ev["impact_level"],
                    "effective_date_precision": eff_prec,
                    "effective_event_date": eff_date,
                    "effective_status": eff_status,
                    "effective_conflict": eff_conflict,
                    "first_received_at": ev_rows[0]["received_at"],
                    "evidence_count_as_of": len(ev_rows),
                    "evidence": [dict(r) for r in ev_rows],
                }
            )
        return out

    def _row_to_event_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        ev_cnt = self.db.execute(
            "SELECT COUNT(*) FROM v2_event_evidence WHERE event_id = ?",
            (row["event_id"],),
        ).fetchone()[0]
        return {
            "event_id": row["event_id"],
            "canonical_key": row["canonical_key"],
            "subject": row["subject"],
            "action": row["action"],
            "object_name": row["object_name"],
            "report_period": row["report_period"],
            "title": row["title"],
            "summary": row["summary"],
            "impact_sectors": json.loads(row["impact_sectors_json"]),
            "impact_level": row["impact_level"],
            "date_precision": row["date_precision"],
            "event_date": row["event_date"],
            "event_date_end": row["event_date_end"],
            "raw_time_span": row["raw_time_span"],
            "status": row["status"],
            "revision": int(row["revision"]),
            "has_conflict": bool(row["has_conflict"]),
            "needs_verification": bool(row["needs_verification"]),
            "resonance_eligible": bool(row["resonance_eligible"]),
            "is_active": bool(row["is_active"]),
            "first_received_at": row["first_received_at"],
            "last_updated_at": row["last_updated_at"],
            "referenced_run_ids": json.loads(row["referenced_run_ids_json"]),
            "evidence_count": int(ev_cnt),
        }
