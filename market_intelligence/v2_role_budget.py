"""Dual-role WAL SQLite budget reservation, concurrency claims, and <=3 POST circuit breaker."""

from __future__ import annotations

from contextlib import closing
from datetime import date
import os
from pathlib import Path
import sqlite3
from typing import Any

from .gemini_brief import _usage_counts
from .models import Invalid, digest, stamp, text, utc_now
from .store import STORE_LIMIT, external_path

APPLICATION_ID = 0x56324234  # "V2B4"
SCHEMA_VERSION = 1
DATABASE_LIMIT = 1200 * 4096
MAX_TOTAL_POSTS_PER_RUN = 3
ALLOWED_ROLES = ("role1_analyst_llm", "role2_risk_reviewer_llm")
ALLOWED_ATTEMPT_STATUSES = frozenset(
    {"in_progress", "completed", "failed_known_usage", "failed_unbilled", "unknown_usage"}
)
ALLOWED_FINAL_RUN_STATUSES = frozenset({"completed", "aborted_circuit_open"})

SCHEMA = f"""
CREATE TABLE v2_budget_runs (
    run_id TEXT PRIMARY KEY,
    day TEXT NOT NULL,
    model TEXT NOT NULL,
    input_digest TEXT NOT NULL,
    status TEXT NOT NULL,
    max_total_posts INTEGER NOT NULL,
    posts_claimed INTEGER NOT NULL,
    r1_reserved INTEGER NOT NULL,
    r2_reserved INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX idx_v2_budget_runs_day ON v2_budget_runs(day, status);

CREATE TABLE v2_budget_attempts (
    attempt_row_id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL REFERENCES v2_budget_runs(run_id),
    role TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    day TEXT NOT NULL,
    status TEXT NOT NULL,
    prompt_tokens INTEGER,
    completion_tokens INTEGER,
    total_tokens INTEGER,
    finish_reason TEXT,
    reason TEXT,
    claimed_at TEXT NOT NULL,
    settled_at TEXT,
    UNIQUE(run_id, role, attempt)
);
CREATE INDEX idx_v2_budget_attempts_day ON v2_budget_attempts(day, status);

PRAGMA user_version={SCHEMA_VERSION};
PRAGMA application_id={APPLICATION_ID};
"""


class V2BudgetDenied(Invalid):
    """Raised atomically when daily quota, upfront dual reserve, concurrency, or circuit breaker blocks dispatch."""


def _schema_signature(conn: sqlite3.Connection) -> list[tuple[Any, ...]]:
    return conn.execute(
        "SELECT type,name,tbl_name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name"
    ).fetchall()


def _verify_existing_db(path: Path) -> bool:
    if not path.exists() or path.stat().st_size == 0:
        return False
    sidecars = [Path(str(path) + suffix) for suffix in ("-journal", "-wal", "-shm")]
    if sum(p.stat().st_size for p in (path, *sidecars) if p.exists()) > STORE_LIMIT:
        raise Invalid("budget store size limit")
    try:
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as existing:
            if (
                existing.execute("PRAGMA user_version").fetchone()[0] != SCHEMA_VERSION
                or existing.execute("PRAGMA application_id").fetchone()[0] != APPLICATION_ID
            ):
                raise Invalid("unrelated or unsupported v2 budget database")
            with closing(sqlite3.connect(":memory:")) as ref:
                ref.executescript(SCHEMA)
                if _schema_signature(existing) != _schema_signature(ref):
                    raise Invalid("existing v2 budget store schema mismatch")
            if existing.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                raise Invalid("existing v2 budget store integrity failure")
    except sqlite3.Error as exc:
        raise Invalid("existing v2 budget database cannot be safely opened") from exc
    return True


def _validate_day(day: str) -> str:
    if type(day) is not str or len(day) != 10:
        raise Invalid("invalid_budget_day")
    try:
        parsed = date.fromisoformat(day)
    except ValueError as exc:
        raise Invalid("invalid_budget_day") from exc
    if parsed.isoformat() != day:
        raise Invalid("invalid_budget_day")
    return day


class V2RoleBudgetStore:
    """Transactional dual-role budget & concurrency gate for V2 Stage 4."""

    def __init__(self, path: str | Path, *, clock=None):
        self.path = external_path(path)
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        if self.path.exists() and self.path.stat().st_size > DATABASE_LIMIT:
            raise Invalid("budget store size limit")
        exists = _verify_existing_db(self.path)
        self.clock = clock or utc_now
        self.db = sqlite3.connect(self.path, timeout=5, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.execute("PRAGMA synchronous=FULL")
        if self.db.execute("PRAGMA page_size").fetchone()[0] != 4096:
            self.close()
            raise Invalid("unsupported SQLite page size")
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA max_page_count=1200")
        if not exists:
            self.db.executescript(SCHEMA)

    def close(self) -> None:
        self.db.close()

    def __enter__(self) -> V2RoleBudgetStore:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def _committed_and_reserved_slots_for_day(self, day: str) -> tuple[int, int]:
        """Return (claimed_attempts_today, unspent_reserved_base_slots_today)."""
        attempts_used = int(
            self.db.execute(
                "SELECT COUNT(*) FROM v2_budget_attempts WHERE day = ?",
                (day,),
            ).fetchone()[0]
        )
        open_runs = self.db.execute(
            "SELECT run_id FROM v2_budget_runs WHERE day = ? AND status = 'reserved'",
            (day,),
        ).fetchall()
        reserved_pending = 0
        for row in open_runs:
            rid = row["run_id"]
            for role in ALLOWED_ROLES:
                cnt = int(
                    self.db.execute(
                        "SELECT COUNT(*) FROM v2_budget_attempts WHERE run_id = ? AND role = ?",
                        (rid, role),
                    ).fetchone()[0]
                )
                if cnt == 0:
                    reserved_pending += 1
        return attempts_used, reserved_pending

    def reserve_run_upfront(
        self,
        *,
        run_id: str,
        day: str,
        model: str,
        input_digest: str,
        max_calls_per_day: int,
    ) -> dict[str, Any]:
        """Atomically reserve base slots for BOTH Role 1 and Role 2 before dispatching any request."""
        clean_run = text(run_id, "run_id", 120).strip()
        clean_day = _validate_day(day)
        clean_model = text(model, "model", 80).strip()
        clean_dig = text(input_digest, "input_digest", 128).strip()
        if type(max_calls_per_day) is not int or max_calls_per_day < 1:
            raise Invalid("invalid_daily_budget")

        now_iso = stamp(self.clock())
        self.db.execute("BEGIN IMMEDIATE")
        try:
            unresolved = self.db.execute(
                """
                SELECT COUNT(*) FROM v2_budget_attempts
                WHERE day = ? AND status IN ('in_progress', 'unknown_usage')
                """,
                (clean_day,),
            ).fetchone()[0]
            if unresolved:
                raise V2BudgetDenied("unresolved_model_usage")

            aborted = self.db.execute(
                "SELECT run_id FROM v2_budget_runs WHERE run_id = ?",
                (clean_run,),
            ).fetchone()
            if aborted is not None:
                raise V2BudgetDenied("duplicate_or_existing_run_id")

            used_today, pending_reserved = self._committed_and_reserved_slots_for_day(clean_day)
            remaining = max_calls_per_day - (used_today + pending_reserved)
            if remaining < 2:
                raise V2BudgetDenied("insufficient_dual_role_budget")

            self.db.execute(
                """
                INSERT INTO v2_budget_runs (
                    run_id, day, model, input_digest, status,
                    max_total_posts, posts_claimed, r1_reserved, r2_reserved,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, 'reserved', ?, 0, 1, 1, ?, ?)
                """,
                (
                    clean_run,
                    clean_day,
                    clean_model,
                    clean_dig,
                    MAX_TOTAL_POSTS_PER_RUN,
                    now_iso,
                    now_iso,
                ),
            )
            self.db.execute("COMMIT")
            return {
                "run_id": clean_run,
                "day": clean_day,
                "status": "reserved",
                "max_total_posts": MAX_TOTAL_POSTS_PER_RUN,
                "r1_reserved": 1,
                "r2_reserved": 1,
                "remaining_after_reserve": remaining - 2,
            }
        except Exception:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    def claim_attempt(
        self,
        *,
        run_id: str,
        role: str,
        attempt: int,
        max_calls_per_day: int,
    ) -> dict[str, Any]:
        """Claim a unique persistent attempt gate under the <=3 POST cap before HTTP dispatch."""
        if role not in ALLOWED_ROLES:
            raise Invalid(f"invalid_model_role:{role}")
        if type(attempt) is not int or attempt not in (1, 2):
            raise Invalid("invalid_attempt_number")
        if type(max_calls_per_day) is not int or max_calls_per_day < 1:
            raise Invalid("invalid_daily_budget")

        now_iso = stamp(self.clock())
        self.db.execute("BEGIN IMMEDIATE")
        try:
            run = self.db.execute(
                "SELECT * FROM v2_budget_runs WHERE run_id = ?",
                (run_id,),
            ).fetchone()
            if run is None:
                raise V2BudgetDenied("run_not_reserved")
            if run["status"] != "reserved":
                raise V2BudgetDenied(f"run_not_active:{run['status']}")

            day = run["day"]
            unresolved = self.db.execute(
                "SELECT COUNT(*) FROM v2_budget_attempts WHERE day = ? AND status IN ('in_progress', 'unknown_usage')",
                (day,),
            ).fetchone()[0]
            if unresolved:
                raise V2BudgetDenied("unresolved_model_usage")

            dup = self.db.execute(
                "SELECT 1 FROM v2_budget_attempts WHERE run_id = ? AND role = ? AND attempt = ?",
                (run_id, role, attempt),
            ).fetchone()
            if dup is not None:
                raise V2BudgetDenied("duplicate_attempt_claim")

            posts_claimed = int(run["posts_claimed"])
            if posts_claimed >= int(run["max_total_posts"]):
                raise V2BudgetDenied("run_post_cap_reached")

            if attempt == 2:
                # Enforce shared single-retry cap across the entire run.
                retries_used = int(
                    self.db.execute(
                        "SELECT COUNT(*) FROM v2_budget_attempts WHERE run_id = ? AND attempt > 1",
                        (run_id,),
                    ).fetchone()[0]
                )
                if retries_used >= 1:
                    raise V2BudgetDenied("run_shared_retry_exhausted")

                prev = self.db.execute(
                    "SELECT status FROM v2_budget_attempts WHERE run_id = ? AND role = ? AND attempt = 1",
                    (run_id, role),
                ).fetchone()
                if prev is None or prev["status"] not in ("failed_known_usage", "failed_unbilled"):
                    raise V2BudgetDenied("retry_requires_settled_known_or_unbilled_failure")

                # Extra slot beyond base 2 reservations: ensure daily cap permits +1 AND never starves R2.
                used_today, pending_reserved = self._committed_and_reserved_slots_for_day(day)
                if used_today + pending_reserved + 1 > max_calls_per_day:
                    raise V2BudgetDenied("daily_budget_exhausted_for_retry")

            self.db.execute(
                """
                INSERT INTO v2_budget_attempts (
                    run_id, role, attempt, day, status, claimed_at
                ) VALUES (?, ?, ?, ?, 'in_progress', ?)
                """,
                (run_id, role, attempt, day, now_iso),
            )
            self.db.execute(
                "UPDATE v2_budget_runs SET posts_claimed = posts_claimed + 1, updated_at = ? WHERE run_id = ?",
                (now_iso, run_id),
            )
            self.db.execute("COMMIT")
            return {
                "run_id": run_id,
                "role": role,
                "attempt": attempt,
                "posts_claimed": posts_claimed + 1,
                "status": "in_progress",
            }
        except Exception:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    def settle_attempt(
        self,
        *,
        run_id: str,
        role: str,
        attempt: int,
        status: str,
        usage: dict[str, Any] | None = None,
        finish_reason: str | None = None,
        reason: str | None = None,
    ) -> dict[str, Any]:
        """Settle a claimed attempt; missing/invalid usage on a billed failure forces unknown_usage latch."""
        if status not in ALLOWED_ATTEMPT_STATUSES or status == "in_progress":
            raise Invalid(f"invalid_settle_status:{status}")
        counts = _usage_counts(usage, provider="deepseek")
        final_status = status
        final_reason = reason
        if final_status in ("completed", "failed_known_usage") and counts is None:
            final_status = "unknown_usage"
            final_reason = reason or "unknown_model_usage"

        now_iso = stamp(self.clock())
        in_tok, out_tok, tot_tok = counts if counts is not None else (None, None, None)

        self.db.execute("BEGIN IMMEDIATE")
        try:
            cur = self.db.execute(
                """
                UPDATE v2_budget_attempts
                SET status = ?, prompt_tokens = ?, completion_tokens = ?, total_tokens = ?,
                    finish_reason = ?, reason = ?, settled_at = ?
                WHERE run_id = ? AND role = ? AND attempt = ? AND status = 'in_progress'
                """,
                (
                    final_status,
                    in_tok,
                    out_tok,
                    tot_tok,
                    finish_reason,
                    final_reason,
                    now_iso,
                    run_id,
                    role,
                    attempt,
                ),
            )
            if cur.rowcount != 1:
                raise Invalid("no_pending_attempt_to_settle")
            if final_status == "unknown_usage":
                self.db.execute(
                    "UPDATE v2_budget_runs SET status = 'aborted_circuit_open', updated_at = ? WHERE run_id = ?",
                    (now_iso, run_id),
                )
            self.db.execute("COMMIT")
            return {
                "run_id": run_id,
                "role": role,
                "attempt": attempt,
                "status": final_status,
                "usage": (
                    {"prompt_tokens": in_tok, "completion_tokens": out_tok, "total_tokens": tot_tok}
                    if counts is not None
                    else None
                ),
                "finish_reason": finish_reason,
                "reason": final_reason,
            }
        except Exception:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    def finalize_run(self, *, run_id: str, final_status: str) -> dict[str, Any]:
        if final_status not in ALLOWED_FINAL_RUN_STATUSES:
            raise Invalid(f"invalid_final_run_status:{final_status}")
        now_iso = stamp(self.clock())
        self.db.execute("BEGIN IMMEDIATE")
        try:
            self.db.execute(
                "UPDATE v2_budget_runs SET status = ?, updated_at = ? WHERE run_id = ?",
                (final_status, now_iso, run_id),
            )
            self.db.execute("COMMIT")
            return self.get_run_summary(run_id)
        except Exception:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    def get_run_summary(self, run_id: str) -> dict[str, Any]:
        run = self.db.execute(
            "SELECT * FROM v2_budget_runs WHERE run_id = ?",
            (run_id,),
        ).fetchone()
        if run is None:
            return {"run_id": run_id, "status": "not_started", "posts_claimed": 0, "attempts": []}
        attempts = [
            dict(r)
            for r in self.db.execute(
                "SELECT * FROM v2_budget_attempts WHERE run_id = ? ORDER BY attempt_row_id ASC",
                (run_id,),
            ).fetchall()
        ]
        return {
            "run_id": run["run_id"],
            "day": run["day"],
            "model": run["model"],
            "status": run["status"],
            "max_total_posts": int(run["max_total_posts"]),
            "posts_claimed": int(run["posts_claimed"]),
            "r1_reserved": int(run["r1_reserved"]),
            "r2_reserved": int(run["r2_reserved"]),
            "attempts": attempts,
        }
