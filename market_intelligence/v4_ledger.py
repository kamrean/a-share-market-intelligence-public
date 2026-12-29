"""V4 Layer 1 research ledger: immutable snapshots, atomic judgment settlement, M3 chain, PIT watchlist & feedback."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from fractions import Fraction
import json
from pathlib import Path
import sqlite3
from typing import Any, Mapping, Sequence

from .models import Invalid, digest
from .v3_transport import advisory_file_lock, normalize_utc_key
from .v4_contracts import EXPECTED_THEME_SECTOR_CANDIDATES
from .v4_snapshot import (
    _TRUE_RUMOR_RE,
    recompute_snapshot_identity,
    v4_paths,
    validate_record_kind,
)

MAX_RESEARCH_DB_BYTES = 268435456  # 256 MiB initial guard; never auto-deletes history
MAX_DAILY_CORE_JUDGMENTS = 3
MAX_ACTIVE_TRACKED_EVENTS = 10

ALLOWED_JUDGMENT_TYPES = frozenset({"event_realization", "sector_performance", "fundamental_realization"})
ALLOWED_SETTLEMENT_STATES = frozenset({"realized", "pending", "invalidated", "expired_insufficient_evidence"})
ALLOWED_FEEDBACK_ACTIONS = frozenset(
    {"useful", "already_known", "irrelevant", "questionable", "missed_important", "keep_tracking"}
)
ALLOWED_TRACKED_THEMES = frozenset(set(EXPECTED_THEME_SECTOR_CANDIDATES.keys()) | {"general"})
ALLOWED_TRACKED_STATUSES = frozenset({"active", "realized", "delayed", "invalidated", "archived"})
ALLOWED_CORRECTION_TARGET_KINDS = frozenset({"snapshot", "judgment"})

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS v4_snapshots (
    record_kind TEXT NOT NULL,
    snapshot_id TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    as_of_utc TEXT NOT NULL,
    replay_tag TEXT NOT NULL,
    eligible_for_forward_stats INTEGER NOT NULL,
    prior_snapshot_id TEXT,
    v4_contract_fingerprint TEXT NOT NULL,
    snapshot_digest TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_at_utc TEXT NOT NULL,
    PRIMARY KEY (record_kind, snapshot_id)
);
CREATE INDEX IF NOT EXISTS idx_v4_snap_date ON v4_snapshots(record_kind, trade_date, as_of_utc);

CREATE TABLE IF NOT EXISTS v4_sector_state_history (
    record_kind TEXT NOT NULL,
    snapshot_id TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    sector_code TEXT NOT NULL,
    confirmed_group TEXT NOT NULL,
    confirmed_state TEXT,
    pending_candidate_state TEXT,
    pending_candidate_key TEXT,
    pending_streak INTEGER NOT NULL,
    immediate_downgraded INTEGER NOT NULL,
    is_confirmed INTEGER NOT NULL,
    updated_at_utc TEXT NOT NULL,
    PRIMARY KEY (record_kind, snapshot_id, sector_code)
);
CREATE INDEX IF NOT EXISTS idx_v4_sec_state_date ON v4_sector_state_history(record_kind, trade_date, snapshot_id);

CREATE TABLE IF NOT EXISTS v4_event_evaluations (
    record_kind TEXT NOT NULL,
    snapshot_id TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    event_id TEXT NOT NULL,
    canonical_key TEXT NOT NULL,
    c_score INTEGER NOT NULL,
    time_bucket TEXT NOT NULL,
    a_score INTEGER NOT NULL,
    n_score INTEGER NOT NULL,
    p_score INTEGER NOT NULL,
    b_score INTEGER NOT NULL,
    bucket_score INTEGER NOT NULL,
    decision TEXT NOT NULL,
    filter_reason TEXT,
    payload_json TEXT NOT NULL,
    PRIMARY KEY (record_kind, snapshot_id, event_id)
);
CREATE INDEX IF NOT EXISTS idx_v4_ev_eval_date ON v4_event_evaluations(record_kind, trade_date, decision);

CREATE TABLE IF NOT EXISTS v4_judgments (
    record_kind TEXT NOT NULL,
    judgment_id TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    created_at_utc TEXT NOT NULL,
    judgment_type TEXT NOT NULL,
    subject_id TEXT NOT NULL,
    statement TEXT NOT NULL,
    evidence_refs_json TEXT NOT NULL,
    counter_evidence TEXT NOT NULL,
    direction_hypothesis TEXT NOT NULL,
    watch_indicators_json TEXT NOT NULL,
    realization_condition TEXT NOT NULL,
    invalidation_condition TEXT NOT NULL,
    verification_deadline TEXT NOT NULL,
    settlement_rule_json TEXT NOT NULL,
    parent_judgment_id TEXT,
    judgment_digest TEXT NOT NULL,
    PRIMARY KEY (record_kind, judgment_id)
);
CREATE INDEX IF NOT EXISTS idx_v4_judg_date ON v4_judgments(record_kind, trade_date);

CREATE TABLE IF NOT EXISTS v4_judgment_settlements (
    record_kind TEXT NOT NULL,
    judgment_id TEXT NOT NULL,
    status TEXT NOT NULL,
    settled_trade_date TEXT NOT NULL,
    settled_at_utc TEXT NOT NULL,
    evidence_refs_json TEXT NOT NULL,
    error_reason TEXT,
    detail_json TEXT NOT NULL,
    PRIMARY KEY (record_kind, judgment_id),
    FOREIGN KEY (record_kind, judgment_id) REFERENCES v4_judgments(record_kind, judgment_id)
);

CREATE TABLE IF NOT EXISTS v4_corrections (
    record_kind TEXT NOT NULL,
    correction_id TEXT NOT NULL,
    target_kind TEXT NOT NULL,
    root_id TEXT NOT NULL,
    supersedes_id TEXT NOT NULL,
    created_at_utc TEXT NOT NULL,
    error_reason TEXT NOT NULL,
    affected_objects_json TEXT NOT NULL,
    evidence_changes_json TEXT NOT NULL,
    corrected_summary TEXT NOT NULL,
    skip_reminder_ack INTEGER NOT NULL DEFAULT 1,
    original_eval_preserved INTEGER NOT NULL DEFAULT 1,
    correction_digest TEXT NOT NULL,
    PRIMARY KEY (record_kind, correction_id),
    UNIQUE (record_kind, root_id, supersedes_id)
);
CREATE INDEX IF NOT EXISTS idx_v4_corr_root ON v4_corrections(record_kind, root_id, created_at_utc);

CREATE TABLE IF NOT EXISTS v4_tracked_events (
    tracked_id TEXT PRIMARY KEY,
    theme_id TEXT NOT NULL,
    title TEXT NOT NULL,
    reason TEXT NOT NULL,
    key_variables TEXT NOT NULL,
    next_verification_node TEXT NOT NULL,
    last_change_summary TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at_utc TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS v4_tracked_event_versions (
    version_id INTEGER PRIMARY KEY AUTOINCREMENT,
    tracked_id TEXT NOT NULL,
    theme_id TEXT NOT NULL,
    title TEXT NOT NULL,
    reason TEXT NOT NULL,
    key_variables TEXT NOT NULL,
    next_verification_node TEXT NOT NULL,
    last_change_summary TEXT NOT NULL,
    status TEXT NOT NULL,
    effective_at_utc TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_v4_trk_ver_eff ON v4_tracked_event_versions(tracked_id, effective_at_utc, version_id);

CREATE TABLE IF NOT EXISTS v4_user_feedback (
    feedback_id TEXT PRIMARY KEY,
    record_kind TEXT NOT NULL,
    target_kind TEXT NOT NULL,
    target_id TEXT NOT NULL,
    action TEXT NOT NULL,
    note TEXT NOT NULL,
    created_at_utc TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_v4_fb_target ON v4_user_feedback(record_kind, target_kind, target_id);
"""


def _parse_iso_date(val: str, label: str) -> str:
    if type(val) is not str or len(val) != 10:
        raise Invalid(f"v4_{label}_invalid_date")
    try:
        date.fromisoformat(val)
    except ValueError as exc:
        raise Invalid(f"v4_{label}_invalid_date") from exc
    return val


def _require_nonempty_str(val: Any, label: str) -> str:
    if type(val) is not str or not val.strip():
        raise Invalid(f"v4_{label}_required")
    return val.strip()


def _to_exact_fraction(val: Any) -> Fraction:
    if isinstance(val, Fraction):
        return val
    if isinstance(val, Decimal):
        return Fraction(val)
    s = str(val).strip()
    if "/" in s:
        return Fraction(s)
    return Fraction(Decimal(s))


def _compare_exact(val: Any, op: str, threshold: Any) -> bool:
    v_f = _to_exact_fraction(val)
    t_f = _to_exact_fraction(threshold)
    if op == ">=":
        return v_f >= t_f
    if op == ">":
        return v_f > t_f
    if op == "<=":
        return v_f <= t_f
    if op == "<":
        return v_f < t_f
    if op == "==":
        return v_f == t_f
    raise Invalid(f"v4_unsupported_comparator:{op}")


def _validate_registry_entry_pit(
    ref: str,
    meta: Any,
    *,
    as_of_utc: str,
    allow_backfill_market: bool = False,
) -> None:
    """Strictly verify a single evidence_registry entry has mapping shape, local_storage=True, and valid PIT timestamps (R3-P0-03)."""
    if not isinstance(meta, Mapping):
        raise Invalid(f"v4_snapshot_evidence_entry_not_mapping:{ref}")
    perms = meta.get("permissions")
    if not isinstance(perms, Mapping) or perms.get("local_storage") is not True:
        raise Invalid(f"v4_snapshot_contains_unpermitted_storage_evidence:{ref}")
    pub_raw = meta.get("published_at_utc")
    rec_raw = meta.get("received_at_utc")
    if type(pub_raw) is not str or not pub_raw.strip() or type(rec_raw) is not str or not rec_raw.strip():
        raise Invalid(f"v4_snapshot_evidence_missing_pit_timestamps:{ref}")
    pub_utc = normalize_utc_key(pub_raw)
    rec_utc = normalize_utc_key(rec_raw)
    is_bf_market = bool(
        allow_backfill_market
        and meta.get("evidence_kind") == "market"
        and meta.get("backfill_assisted") is True
    )
    # R4-P1-04: Legitimate historical backfill market snapshots without explicit published_at mirror received_at;
    # explicit post-cutoff published_at or non-backfill / settlement refs remain strictly rejected!
    is_implicit_bf_pub = bool(is_bf_market and meta.get("has_explicit_published_at") is False)
    if pub_utc > as_of_utc and not is_implicit_bf_pub:
        raise Invalid(f"v4_snapshot_evidence_published_after_cutoff:{ref}")
    if rec_utc > as_of_utc and not is_bf_market:
        raise Invalid(f"v4_snapshot_evidence_received_after_cutoff:{ref}")


def _verify_snapshot_for_storage(snapshot: Mapping[str, Any]) -> tuple[str, str, str]:
    """Recompute digest & snapshot_id and strictly verify evidence_registry shape, local_storage & PIT timestamps (R3-P0-03)."""
    expected_id, expected_digest = recompute_snapshot_identity(snapshot)
    if str(snapshot.get("snapshot_id") or "") != expected_id:
        raise Invalid(f"v4_snapshot_id_mismatch:{snapshot.get('snapshot_id')}!={expected_id}")
    if str(snapshot.get("snapshot_digest") or "") != expected_digest:
        raise Invalid("v4_snapshot_digest_mismatch")

    as_of = normalize_utc_key(str(snapshot["as_of_utc"]))
    allow_bf_mkt = str(snapshot.get("replay_tag") or "") == "backfill_assisted_replay"

    # R3-P0-03: evidence_registry MUST be a Mapping and EVERY entry MUST have local_storage=True and valid PIT timestamps <= as_of!
    ev_reg = snapshot.get("evidence_registry")
    if not isinstance(ev_reg, Mapping):
        raise Invalid("v4_snapshot_evidence_registry_must_be_mapping")
    for ref, meta in ev_reg.items():
        _validate_registry_entry_pit(str(ref), meta, as_of_utc=as_of, allow_backfill_market=allow_bf_mkt)

    payload_json = json.dumps(snapshot, ensure_ascii=False, sort_keys=True)
    return expected_id, expected_digest, payload_json


class V4ResearchLedger:
    """SQLite WAL ledger for V4 Layer 1 research artifacts, judgments, M3 corrections, PIT watchlist & feedback."""

    def __init__(
        self,
        data_dir: str | Path | None = None,
        *,
        v3_data_dir: str | Path | None = None,
        max_db_bytes: int = MAX_RESEARCH_DB_BYTES,
        readonly: bool = False,
    ) -> None:
        self.paths = v4_paths(data_dir, v3_data_dir=v3_data_dir)
        self.max_db_bytes = int(max_db_bytes)
        if self.max_db_bytes <= 0:
            raise Invalid("v4_max_db_bytes_must_be_positive")
        self.readonly = bool(readonly)
        self.db_path = self.paths.research_db
        self.lock_path = self.paths.lock_path
        self.db: sqlite3.Connection | None = None

        if self.readonly:
            if self.db_path.is_file():
                wal_path = Path(str(self.db_path) + "-wal")
                shm_path = Path(str(self.db_path) + "-shm")
                # Use immutable=1 when no WAL sidecar exists so SQLite NEVER creates -shm on a closed WAL DB!
                if not wal_path.exists() and not shm_path.exists():
                    uri = f"file:{self.db_path.resolve().as_posix()}?mode=ro&immutable=1"
                else:
                    uri = f"file:{self.db_path.resolve().as_posix()}?mode=ro"
                self.db = sqlite3.connect(uri, uri=True)
                self.db.row_factory = sqlite3.Row
            return

        self.paths.root.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(str(self.db_path))
        self.db.row_factory = sqlite3.Row
        with advisory_file_lock(self.lock_path):
            self.db.execute("PRAGMA page_size = 4096;")
            self.db.execute("PRAGMA journal_mode = WAL;")
            self.db.execute("PRAGMA synchronous = NORMAL;")
            self.db.execute("PRAGMA foreign_keys = ON;")
            self.db.executescript(_SCHEMA_SQL)
            self.db.commit()

    @classmethod
    def open_readonly(
        cls,
        data_dir: str | Path | None = None,
        *,
        v3_data_dir: str | Path | None = None,
    ) -> "V4ResearchLedger":
        """Open ledger strictly read-only without creating directories, DBs, or WAL files."""
        return cls(data_dir=data_dir, v3_data_dir=v3_data_dir, readonly=True)

    def close(self) -> None:
        if self.db is not None:
            self.db.close()
            self.db = None

    def __enter__(self) -> "V4ResearchLedger":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def _require_writable(self) -> sqlite3.Connection:
        if self.readonly or self.db is None:
            raise Invalid("v4_ledger_is_readonly")
        return self.db

    def _check_capacity_before_write(self) -> None:
        if self.db_path.exists() and self.db_path.stat().st_size >= self.max_db_bytes:
            raise Invalid("v4_research_db_capacity_limit_reached_refuse_write")

    def verify_integrity(self) -> str:
        if self.db is None:
            return "empty_readonly"
        row = self.db.execute("PRAGMA quick_check;").fetchone()
        return str(row[0]) if row is not None else "unknown"

    # ---------------- Snapshots & Sector State History ----------------

    def commit_snapshot_and_settlements(
        self,
        snapshot: Mapping[str, Any],
        settlements: Sequence[Mapping[str, Any]] | None = None,
        *,
        created_at_utc: str | None = None,
    ) -> dict[str, Any]:
        """Atomically verify digest/permissions/bindings and persist snapshot, sector states, event denominator & settlements."""
        db = self._require_writable()
        rk = validate_record_kind(str(snapshot["record_kind"]))
        td = _parse_iso_date(str(snapshot["trade_date"]), "trade_date")
        as_of = normalize_utc_key(str(snapshot["as_of_utc"]))
        created = normalize_utc_key(created_at_utc if created_at_utc is not None else as_of)
        snap_id, snap_digest, payload_json = _verify_snapshot_for_storage(snapshot)

        # P0-01 / P0-07 / P1-03: Settlements MUST match snapshot['judgment_settlements'] exactly!
        snap_settlements = list(snapshot.get("judgment_settlements") or [])
        effective_settlements = snap_settlements if settlements is None else list(settlements)
        if json.dumps(effective_settlements, ensure_ascii=False, sort_keys=True) != json.dumps(
            snap_settlements, ensure_ascii=False, sort_keys=True
        ):
            raise Invalid("v4_settlements_must_match_snapshot_judgment_settlements")

        # Formal backfill-contaminated snapshots MUST NEVER commit formal judgment settlements!
        if rk == "formal" and str(snapshot.get("replay_tag", "")) == "backfill_assisted_replay" and effective_settlements:
            raise Invalid("v4_formal_backfill_cannot_commit_settlements")

        ev_reg = snapshot.get("evidence_registry") or {}

        with advisory_file_lock(self.lock_path):
            self._check_capacity_before_write()
            existing = db.execute(
                "SELECT snapshot_digest, payload_json FROM v4_snapshots WHERE record_kind = ? AND snapshot_id = ?",
                (rk, snap_id),
            ).fetchone()
            if existing is not None:
                if str(existing["snapshot_digest"]) == snap_digest and str(existing["payload_json"]) == payload_json:
                    return {
                        "snapshot_id": snap_id,
                        "status": "already_exists_identical",
                        "snapshot_digest": snap_digest,
                        "settlements_written": 0,
                    }
                raise Invalid(f"v4_snapshot_immutable_conflict:{snap_id}")

            # Build snapshot event index for R3-P1-02/P1-07 event_realization commit verification
            snap_events_by_id: dict[str, Mapping[str, Any]] = {}
            snap_events_by_key: dict[str, Mapping[str, Any]] = {}
            ev_eval_blk = snapshot.get("events_analysis") or {}
            if isinstance(ev_eval_blk, Mapping):
                for cand in (ev_eval_blk.get("all_candidates") or []):
                    if isinstance(cand, Mapping) and cand.get("event_id"):
                        snap_events_by_id[str(cand["event_id"])] = cand
                        for mid in (cand.get("merged_event_ids") or []):
                            if mid:
                                snap_events_by_id[str(mid)] = cand
                        if cand.get("canonical_key"):
                            snap_events_by_key[str(cand["canonical_key"])] = cand

            # Pre-validate every settlement against ledger judgment creation/deadline/type, PIT cutoff & verified evidence
            for st in effective_settlements:
                new_status = str(st.get("new_status") or "")
                if new_status not in ALLOWED_SETTLEMENT_STATES or new_status == "pending":
                    raise Invalid(f"v4_invalid_settlement_transition:{new_status}")
                jid = str(st.get("judgment_id") or "")
                j_row = db.execute(
                    """
                    SELECT judgment_type, trade_date, created_at_utc, verification_deadline, settlement_rule_json
                    FROM v4_judgments WHERE record_kind = ? AND judgment_id = ?
                    """,
                    (rk, jid),
                ).fetchone()
                if j_row is None:
                    raise Invalid(f"v4_settlement_judgment_not_found:{jid}")
                j_trade_date = str(j_row["trade_date"])
                j_created = normalize_utc_key(str(j_row["created_at_utc"]))
                j_deadline = str(j_row["verification_deadline"])
                st_td = _parse_iso_date(str(st.get("settled_trade_date") or ""), "settled_trade_date")
                st_at = normalize_utc_key(str(st.get("settled_at_utc") or as_of))
                # R3-P1-01 & R5-P1-02: Enforce settled_trade_date == snapshot.trade_date >= judgment.trade_date,
                # j_created <= st_at <= as_of, and expired_insufficient_evidence strictly requires st_td >= j_deadline!
                if st_td != td or st_td < j_trade_date:
                    raise Invalid(f"v4_settlement_trade_date_invalid:{jid}:{st_td}")
                if st_at < j_created or as_of < j_created or st_at > as_of:
                    raise Invalid(f"v4_settlement_timestamp_out_of_bounds:{jid}")
                if new_status == "expired_insufficient_evidence" and st_td < j_deadline:
                    raise Invalid(f"v4_settlement_expired_before_deadline:{jid}:{st_td}<{j_deadline}")
                st_refs = list(st.get("evidence_refs") or [])
                if not st_refs or not all(isinstance(r, str) and bool(r.strip()) for r in st_refs):
                    raise Invalid(f"v4_settlement_missing_evidence_refs:{jid}")
                jtype = str(j_row["judgment_type"])
                j_rule = json.loads(j_row["settlement_rule_json"]) if j_row["settlement_rule_json"] else {}
                expected_expiry_ref = f"deadline_expired:{jid}:{j_deadline}"

                # R4-P0-01, R5-P0-01 & R5-P1-03: Enforce strict PIT (bounded by settled_at_utc) & non-market/non-backfill checks!
                if jtype in ("fundamental_realization", "event_realization"):
                    if not isinstance(ev_reg, Mapping):
                        raise Invalid("v4_snapshot_evidence_registry_must_be_mapping")
                    for ref in st_refs:
                        ref_clean = ref.strip()
                        if new_status == "expired_insufficient_evidence" and ref_clean == expected_expiry_ref:
                            continue
                        if ref_clean.startswith("mkt:"):
                            raise Invalid(f"v4_non_market_settlement_forbids_market_ref:{ref_clean}")
                        if ref_clean not in ev_reg:
                            raise Invalid(f"v4_settlement_ref_not_in_registry:{ref_clean}")
                        meta = ev_reg[ref_clean]
                        if not isinstance(meta, Mapping):
                            raise Invalid(f"v4_snapshot_evidence_entry_not_mapping:{ref_clean}")
                        if (
                            meta.get("evidence_kind") == "market"
                            or str(meta.get("evidence_ref") or "").strip().startswith("mkt:")
                            or meta.get("backfill_assisted") is True
                            or str(meta.get("replay_tag") or "") == "backfill_assisted_replay"
                        ):
                            raise Invalid(f"v4_non_market_settlement_forbids_market_or_backfill_entry:{ref_clean}")
                        _validate_registry_entry_pit(
                            ref_clean, meta, as_of_utc=st_at, allow_backfill_market=False
                        )
                elif jtype == "sector_performance" and isinstance(ev_reg, Mapping):
                    allow_bf_sec = rk != "formal" and str(snapshot.get("replay_tag") or "") == "backfill_assisted_replay"
                    for ref in st_refs:
                        ref_clean = ref.strip()
                        if new_status == "expired_insufficient_evidence" and ref_clean == expected_expiry_ref:
                            continue
                        if ref_clean in ev_reg:
                            meta = ev_reg[ref_clean]
                            if not allow_bf_sec and isinstance(meta, Mapping) and (
                                meta.get("backfill_assisted") is True
                                or str(meta.get("replay_tag") or "") == "backfill_assisted_replay"
                            ):
                                raise Invalid(f"v4_formal_sector_settlement_forbids_backfill_entry:{ref_clean}")
                            _validate_registry_entry_pit(
                                ref_clean, meta, as_of_utc=st_at, allow_backfill_market=allow_bf_sec
                            )

                if jtype == "event_realization" and new_status == "realized":
                    # R3-P1-02, R3-P1-07, R4-P1-02 & R5-P1-01: Independently verify event eligibility AND bound Tier A evidence!
                    target_eid = str(j_rule.get("event_id") or "")
                    target_ckey = str(j_rule.get("canonical_key") or "")
                    cand = snap_events_by_id.get(target_eid) or snap_events_by_key.get(target_ckey)
                    if cand is None:
                        raise Invalid(f"v4_event_settlement_event_not_in_snapshot:{jid}")
                    ev_c = int((cand.get("scores_6d") or {}).get("C", 0))
                    actual_d = cand.get("actual_event_date")
                    max_allowed_d = min(td, j_deadline)
                    if (
                        str(cand.get("effective_status") or "") != "confirmed"
                        or str(cand.get("decision") or "") == "unverified_queue"
                        or cand.get("effective_conflict")
                        or cand.get("has_tier_a_evidence") is not True
                        or cand.get("has_tier_a_confirmation") is not True
                        or ev_c < 2
                        or type(actual_d) is not str
                        or len(actual_d) != 10
                        or actual_d > max_allowed_d
                    ):
                        raise Invalid(f"v4_event_settlement_unverified_or_ineligible:{jid}")
                    cand_ids = {str(cand["event_id"])} | {
                        str(m) for m in (cand.get("merged_event_ids") or []) if m
                    }
                    has_registered_tier_a_ref = False
                    for ref in st_refs:
                        ref_clean = ref.strip()
                        meta = ev_reg[ref_clean]
                        if meta.get("evidence_kind") != "event":
                            raise Invalid(f"v4_event_settlement_non_event_ref:{ref_clean}")
                        meta_eid = meta.get("event_id")
                        if type(meta_eid) is not str or not meta_eid.strip() or meta_eid.strip() not in cand_ids:
                            raise Invalid(f"v4_event_settlement_ref_event_mismatch:{ref_clean}")
                        if "evidence_ref" in meta:
                            meta_ref = meta.get("evidence_ref")
                            if type(meta_ref) is not str or meta_ref.strip() != ref_clean:
                                raise Invalid(f"v4_event_settlement_ref_alias_mismatch:{ref_clean}")
                        if (
                            str(meta.get("source_tier") or "") == "tier_a_official"
                            and not _TRUE_RUMOR_RE.search(str(meta.get("title") or ""))
                        ):
                            has_registered_tier_a_ref = True
                    if not has_registered_tier_a_ref:
                        raise Invalid(f"v4_event_settlement_missing_registered_tier_a_ref:{jid}")

            with db:
                db.execute(
                    """
                    INSERT INTO v4_snapshots (
                        record_kind, snapshot_id, trade_date, as_of_utc, replay_tag,
                        eligible_for_forward_stats, prior_snapshot_id, v4_contract_fingerprint,
                        snapshot_digest, payload_json, created_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        rk,
                        snap_id,
                        td,
                        as_of,
                        str(snapshot["replay_tag"]),
                        1 if snapshot.get("eligible_for_forward_stats") else 0,
                        snapshot.get("prior_snapshot_id"),
                        str(snapshot["v4_contract_fingerprint"]),
                        snap_digest,
                        payload_json,
                        created,
                    ),
                )

                mkt = snapshot.get("market_analysis") or {}
                for sec in mkt.get("sectors") or []:
                    db.execute(
                        """
                        INSERT INTO v4_sector_state_history (
                            record_kind, snapshot_id, trade_date, sector_code,
                            confirmed_group, confirmed_state, pending_candidate_state,
                            pending_candidate_key, pending_streak, immediate_downgraded,
                            is_confirmed, updated_at_utc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            rk,
                            snap_id,
                            td,
                            str(sec["sector_code"]),
                            str(sec["confirmed_group"]),
                            sec.get("confirmed_state"),
                            sec.get("pending_candidate_state"),
                            sec.get("pending_candidate_key"),
                            int(sec.get("pending_streak", 0)),
                            1 if sec.get("immediate_downgraded") else 0,
                            1 if sec.get("is_confirmed") else 0,
                            as_of,
                        ),
                    )

                ev_eval = snapshot.get("events_analysis") or {}
                for cand in ev_eval.get("all_candidates") or []:
                    sc = cand["scores_6d"]
                    db.execute(
                        """
                        INSERT INTO v4_event_evaluations (
                            record_kind, snapshot_id, trade_date, event_id, canonical_key,
                            c_score, time_bucket, a_score, n_score, p_score, b_score,
                            bucket_score, decision, filter_reason, payload_json
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            rk,
                            snap_id,
                            td,
                            str(cand["event_id"]),
                            str(cand["canonical_key"]),
                            int(sc["C"]),
                            str(cand["time_bucket"]),
                            int(sc["A"]),
                            int(sc["N"]),
                            int(sc["P"]),
                            int(sc["B"]),
                            int(cand["bucket_score"]),
                            str(cand["decision"]),
                            cand.get("filter_reason"),
                            json.dumps(cand, ensure_ascii=False, sort_keys=True),
                        ),
                    )

                written_settlements = 0
                for st in effective_settlements:
                    db.execute(
                        """
                        INSERT INTO v4_judgment_settlements (
                            record_kind, judgment_id, status, settled_trade_date,
                            settled_at_utc, evidence_refs_json, error_reason, detail_json
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            rk,
                            str(st["judgment_id"]),
                            str(st["new_status"]),
                            str(st["settled_trade_date"]),
                            normalize_utc_key(str(st.get("settled_at_utc") or as_of)),
                            json.dumps(list(st["evidence_refs"]), ensure_ascii=False),
                            st.get("error_reason"),
                            json.dumps(st.get("detail") or {}, ensure_ascii=False, sort_keys=True),
                        ),
                    )
                    written_settlements += 1

        return {
            "snapshot_id": snap_id,
            "status": "saved",
            "snapshot_digest": snap_digest,
            "settlements_written": written_settlements,
        }

    def save_snapshot(self, snapshot: Mapping[str, Any], *, created_at_utc: str | None = None) -> dict[str, Any]:
        """Persist an immutable ResearchSnapshot (and its bound settlements) after digest/ID & permission verification."""
        return self.commit_snapshot_and_settlements(snapshot, None, created_at_utc=created_at_utc)

    def get_snapshot(self, snapshot_id: str, *, record_kind: str = "formal") -> dict[str, Any] | None:
        rk = validate_record_kind(record_kind)
        if self.db is None:
            return None
        row = self.db.execute(
            "SELECT payload_json FROM v4_snapshots WHERE record_kind = ? AND snapshot_id = ?",
            (rk, snapshot_id),
        ).fetchone()
        return json.loads(row["payload_json"]) if row is not None else None

    def get_snapshot_by_date_and_cutoff(
        self, trade_date: str, as_of_utc: str, *, record_kind: str = "formal"
    ) -> dict[str, Any] | None:
        rk = validate_record_kind(record_kind)
        if self.db is None:
            return None
        td = _parse_iso_date(trade_date, "trade_date")
        cutoff = normalize_utc_key(as_of_utc)
        row = self.db.execute(
            """
            SELECT payload_json FROM v4_snapshots
            WHERE record_kind = ? AND trade_date = ? AND as_of_utc = ?
            ORDER BY created_at_utc ASC, snapshot_id ASC
            LIMIT 1
            """,
            (rk, td, cutoff),
        ).fetchone()
        return json.loads(row["payload_json"]) if row is not None else None

    def load_latest_snapshot_before(
        self, trade_date: str, as_of_utc: str, *, record_kind: str = "formal"
    ) -> dict[str, Any] | None:
        """Select unique prior snapshot strictly bounded by trade_date < target AND as_of_utc <= cutoff (P0-06)."""
        rk = validate_record_kind(record_kind)
        if self.db is None:
            return None
        td = _parse_iso_date(trade_date, "trade_date")
        cutoff = normalize_utc_key(as_of_utc)
        row = self.db.execute(
            """
            SELECT payload_json FROM v4_snapshots
            WHERE record_kind = ? AND trade_date < ? AND as_of_utc <= ?
            ORDER BY trade_date DESC, as_of_utc DESC, snapshot_id DESC
            LIMIT 1
            """,
            (rk, td, cutoff),
        ).fetchone()
        return json.loads(row["payload_json"]) if row is not None else None

    def load_sector_states_for_snapshot(
        self, snapshot_id: str, *, record_kind: str = "formal"
    ) -> dict[str, dict[str, Any]]:
        """Load sector hysteresis states strictly bound to one specific snapshot_id (P1-15)."""
        rk = validate_record_kind(record_kind)
        if self.db is None:
            return {}
        rows = self.db.execute(
            """
            SELECT * FROM v4_sector_state_history
            WHERE record_kind = ? AND snapshot_id = ?
            """,
            (rk, snapshot_id),
        ).fetchall()
        return {
            str(r["sector_code"]): {
                "confirmed_group": str(r["confirmed_group"]),
                "confirmed_state": r["confirmed_state"],
                "pending_candidate_state": r["pending_candidate_state"],
                "pending_candidate_key": r["pending_candidate_key"],
                "pending_streak": int(r["pending_streak"]),
                "immediate_downgraded": bool(r["immediate_downgraded"]),
                "is_confirmed": bool(r["is_confirmed"]),
            }
            for r in rows
        }

    # ---------------- Core Judgment Ledger & Automatic 4-State Settlement ----------------

    def register_judgment(
        self,
        *,
        record_kind: str = "formal",
        trade_date: str,
        created_at_utc: str,
        judgment_type: str,
        subject_id: str,
        statement: str,
        evidence_refs: Sequence[str],
        counter_evidence: str,
        direction_hypothesis: str,
        watch_indicators: Sequence[str],
        realization_condition: str,
        invalidation_condition: str,
        verification_deadline: str,
        settlement_rule: Mapping[str, Any],
        parent_judgment_id: str | None = None,
    ) -> dict[str, Any]:
        """Freeze and register a high-value core judgment (<=3 per trade_date per record_kind)."""
        db = self._require_writable()
        rk = validate_record_kind(record_kind)
        td = _parse_iso_date(trade_date, "trade_date")
        deadline = _parse_iso_date(verification_deadline, "verification_deadline")
        if deadline < td:
            raise Invalid("v4_judgment_deadline_before_trade_date")
        created = normalize_utc_key(created_at_utc)
        if type(judgment_type) is not str or judgment_type not in ALLOWED_JUDGMENT_TYPES:
            raise Invalid(f"v4_invalid_judgment_type:{judgment_type}")
        subj = _require_nonempty_str(subject_id, "subject_id")
        stmt = _require_nonempty_str(statement, "statement")
        cnt = _require_nonempty_str(counter_evidence, "counter_evidence")
        dir_hyp = _require_nonempty_str(direction_hypothesis, "direction_hypothesis")
        real_cond = _require_nonempty_str(realization_condition, "realization_condition")
        inv_cond = _require_nonempty_str(invalidation_condition, "invalidation_condition")
        if isinstance(evidence_refs, (str, bytes)) or not isinstance(evidence_refs, Sequence) or not evidence_refs:
            raise Invalid("v4_judgment_evidence_refs_required")
        refs = [_require_nonempty_str(r, "evidence_ref") for r in evidence_refs]
        if isinstance(watch_indicators, (str, bytes)) or not isinstance(watch_indicators, Sequence) or not watch_indicators:
            raise Invalid("v4_judgment_watch_indicators_required")
        indicators = [_require_nonempty_str(i, "watch_indicator") for i in watch_indicators]
        if not isinstance(settlement_rule, Mapping) or not settlement_rule:
            raise Invalid("v4_judgment_settlement_rule_required")

        core = {
            "record_kind": rk,
            "trade_date": td,
            "created_at_utc": created,
            "judgment_type": judgment_type,
            "subject_id": subj,
            "statement": stmt,
            "evidence_refs": refs,
            "counter_evidence": cnt,
            "direction_hypothesis": dir_hyp,
            "watch_indicators": indicators,
            "realization_condition": real_cond,
            "invalidation_condition": inv_cond,
            "verification_deadline": deadline,
            "settlement_rule": dict(settlement_rule),
            "parent_judgment_id": parent_judgment_id,
        }
        j_digest = digest(core)
        jid = f"jdg_{td.replace('-', '')}_{j_digest[:12]}"

        with advisory_file_lock(self.lock_path):
            self._check_capacity_before_write()
            if parent_judgment_id is not None:
                parent_row = db.execute(
                    "SELECT judgment_id FROM v4_judgments WHERE record_kind = ? AND judgment_id = ?",
                    (rk, parent_judgment_id),
                ).fetchone()
                if parent_row is None:
                    raise Invalid(f"v4_parent_judgment_not_found:{parent_judgment_id}")

            cnt_row = db.execute(
                "SELECT COUNT(*) AS c FROM v4_judgments WHERE record_kind = ? AND trade_date = ?",
                (rk, td),
            ).fetchone()
            if int(cnt_row["c"]) >= MAX_DAILY_CORE_JUDGMENTS:
                raise Invalid(f"v4_daily_judgment_limit_exceeded:{MAX_DAILY_CORE_JUDGMENTS}")

            with db:
                db.execute(
                    """
                    INSERT INTO v4_judgments (
                        record_kind, judgment_id, trade_date, created_at_utc, judgment_type,
                        subject_id, statement, evidence_refs_json, counter_evidence,
                        direction_hypothesis, watch_indicators_json, realization_condition,
                        invalidation_condition, verification_deadline, settlement_rule_json,
                        parent_judgment_id, judgment_digest
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        rk,
                        jid,
                        td,
                        created,
                        judgment_type,
                        subj,
                        stmt,
                        json.dumps(refs, ensure_ascii=False),
                        cnt,
                        dir_hyp,
                        json.dumps(indicators, ensure_ascii=False),
                        real_cond,
                        inv_cond,
                        deadline,
                        json.dumps(dict(settlement_rule), ensure_ascii=False, sort_keys=True),
                        parent_judgment_id,
                        j_digest,
                    ),
                )
        return {"judgment_id": jid, "judgment_digest": j_digest, "status": "pending", **core}

    def list_judgments(
        self, *, record_kind: str = "formal", include_settled: bool = True
    ) -> list[dict[str, Any]]:
        rk = validate_record_kind(record_kind)
        if self.db is None:
            return []
        rows = self.db.execute(
            """
            SELECT j.*, s.status AS settled_status, s.settled_trade_date, s.settled_at_utc,
                   s.error_reason, s.detail_json AS settlement_detail_json
            FROM v4_judgments j
            LEFT JOIN v4_judgment_settlements s
              ON j.record_kind = s.record_kind AND j.judgment_id = s.judgment_id
            WHERE j.record_kind = ?
            ORDER BY j.trade_date ASC, j.created_at_utc ASC, j.judgment_id ASC
            """,
            (rk,),
        ).fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            st = str(r["settled_status"]) if r["settled_status"] is not None else "pending"
            if not include_settled and st != "pending":
                continue
            out.append(
                {
                    "judgment_id": str(r["judgment_id"]),
                    "record_kind": rk,
                    "trade_date": str(r["trade_date"]),
                    "created_at_utc": str(r["created_at_utc"]),
                    "judgment_type": str(r["judgment_type"]),
                    "subject_id": str(r["subject_id"]),
                    "statement": str(r["statement"]),
                    "evidence_refs": json.loads(r["evidence_refs_json"]),
                    "counter_evidence": str(r["counter_evidence"]),
                    "direction_hypothesis": str(r["direction_hypothesis"]),
                    "watch_indicators": json.loads(r["watch_indicators_json"]),
                    "realization_condition": str(r["realization_condition"]),
                    "invalidation_condition": str(r["invalidation_condition"]),
                    "verification_deadline": str(r["verification_deadline"]),
                    "settlement_rule": json.loads(r["settlement_rule_json"]),
                    "parent_judgment_id": r["parent_judgment_id"],
                    "judgment_digest": str(r["judgment_digest"]),
                    "status": st,
                    "settled_trade_date": r["settled_trade_date"],
                    "settled_at_utc": r["settled_at_utc"],
                    "error_reason": r["error_reason"],
                    "settlement_detail": json.loads(r["settlement_detail_json"]) if r["settlement_detail_json"] else None,
                }
            )
        return out

    def evaluate_due_judgments(
        self,
        *,
        trade_date: str,
        as_of_utc: str,
        market_analysis: Mapping[str, Any],
        events_analysis: Mapping[str, Any],
        evidence_registry: Mapping[str, Mapping[str, Any]] | None = None,
        market_analysis_by_date: Mapping[str, Mapping[str, Any]] | None = None,
        verified_fundamental_facts: Mapping[str, Mapping[str, Any]] | None = None,
        record_kind: str = "formal",
    ) -> list[dict[str, Any]]:
        """Pure, side-effect-free judgment settlement evaluation enforcing PIT, primary evidence, registry & exact math."""
        rk = validate_record_kind(record_kind)
        td = _parse_iso_date(trade_date, "trade_date")
        cutoff = normalize_utc_key(as_of_utc)
        pending = self.list_judgments(record_kind=rk, include_settled=False)

        # P1-10: Index events by primary event_id AND all merged_event_ids from 4-tuple dedup!
        events_by_id: dict[str, Mapping[str, Any]] = {}
        events_by_key: dict[str, Mapping[str, Any]] = {}
        for e in (events_analysis.get("all_candidates") or []):
            events_by_id[str(e["event_id"])] = e
            for mid in (e.get("merged_event_ids") or []):
                events_by_id[str(mid)] = e
            events_by_key[str(e["canonical_key"])] = e
        fund_facts = verified_fundamental_facts or {}

        # Build date -> market_analysis lookup for deadline-bounded replay if deadline session was skipped (P1-02)
        by_date_mkt: dict[str, Mapping[str, Any]] = {}
        if market_analysis_by_date:
            for d_k, m_v in market_analysis_by_date.items():
                by_date_mkt[str(d_k)] = m_v
        by_date_mkt[td] = market_analysis

        settled_changes: list[dict[str, Any]] = []

        for j in pending:
            # P0-07: Judgment CANNOT settle before it was created!
            if td < j["trade_date"] or cutoff < normalize_utc_key(str(j["created_at_utc"])):
                continue

            jtype = j["judgment_type"]
            rule = j["settlement_rule"]
            deadline = j["verification_deadline"]
            is_overdue = td > deadline

            realized_hit = False
            invalidated_hit = False
            error_reason: str | None = None
            ev_refs: list[str] = []
            detail: dict[str, Any] = {"judgment_type": jtype, "overdue_run": is_overdue}

            if jtype == "sector_performance":
                # P1-02: If overdue (td > deadline), NEVER use post-deadline market data! Only use <= deadline analysis if present.
                target_mkt: Mapping[str, Any] | None = None
                if not is_overdue:
                    target_mkt = market_analysis
                else:
                    eligible_dates = [d for d in sorted(by_date_mkt.keys()) if j["trade_date"] <= d <= deadline]
                    if eligible_dates:
                        target_mkt = by_date_mkt[eligible_dates[-1]]
                        detail["deadline_bounded_eval_date"] = eligible_dates[-1]

                if target_mkt is not None:
                    sector_by_code = {str(s["sector_code"]): s for s in (target_mkt.get("sectors") or [])}
                    sc = str(rule.get("sector_code") or j["subject_id"])
                    metric = str(rule.get("metric") or "r5_pct")
                    sec_row = sector_by_code.get(sc)
                    if sec_row is not None:
                        # P1-09: ALWAYS prefer exact unrounded Decimal metric over rounded display string!
                        exact_key = f"{metric}_exact"
                        raw_val = sec_row.get(exact_key) if sec_row.get(exact_key) is not None else sec_row.get(metric)
                        if raw_val is not None:
                            ev_refs = [str(target_mkt.get("market_evidence_ref") or f"mkt:{target_mkt.get('trade_date', td)}")]
                            detail["observed_metric"] = metric
                            detail["observed_value"] = raw_val
                            if metric == "confirmed_state":
                                if raw_val == rule.get("realize_state"):
                                    realized_hit = True
                                if raw_val == rule.get("invalidate_state"):
                                    invalidated_hit = True
                                    error_reason = f"行业状态触发证伪条件（观测状态={raw_val}）"
                            else:
                                if "realize_op" in rule and "realize_threshold" in rule:
                                    if _compare_exact(raw_val, str(rule["realize_op"]), rule["realize_threshold"]):
                                        realized_hit = True
                                if "invalidate_op" in rule and "invalidate_threshold" in rule:
                                    if _compare_exact(raw_val, str(rule["invalidate_op"]), rule["invalidate_threshold"]):
                                        invalidated_hit = True
                                        error_reason = (
                                            f"行业指标{metric}={raw_val}触发预设证伪条件"
                                            f"({rule['invalidate_op']}{rule['invalidate_threshold']})"
                                        )

            elif jtype == "event_realization":
                # R3-P1-02 & R3-P1-07: STRICTLY require Tier A confirmation fact, C>=2, and decision != unverified_queue!
                target_eid = str(rule.get("event_id") or "")
                target_ckey = str(rule.get("canonical_key") or "")
                ev = events_by_id.get(target_eid) or events_by_key.get(target_ckey)
                if ev is not None:
                    raw_ev_refs = [str(r).strip() for r in (ev.get("evidence_refs") or []) if isinstance(r, str) and r.strip()]
                    if isinstance(evidence_registry, Mapping):
                        # Mirror commit-time guard so evaluate_due_judgments never emits market/backfill/unpermitted refs!
                        filtered_ev_refs: list[str] = []
                        for r_clean in raw_ev_refs:
                            if r_clean.startswith("mkt:"):
                                continue
                            reg_entry = evidence_registry.get(r_clean)
                            if not isinstance(reg_entry, Mapping):
                                continue
                            if (
                                reg_entry.get("evidence_kind") == "market"
                                or str(reg_entry.get("evidence_ref") or "").strip().startswith("mkt:")
                                or reg_entry.get("backfill_assisted") is True
                                or str(reg_entry.get("replay_tag") or "") == "backfill_assisted_replay"
                            ):
                                continue
                            perms = reg_entry.get("permissions")
                            if not isinstance(perms, Mapping) or perms.get("local_storage") is not True:
                                continue
                            rp_raw = reg_entry.get("published_at_utc")
                            rr_raw = reg_entry.get("received_at_utc")
                            if type(rp_raw) is not str or not rp_raw.strip() or type(rr_raw) is not str or not rr_raw.strip():
                                continue
                            try:
                                if normalize_utc_key(rp_raw) > cutoff or normalize_utc_key(rr_raw) > cutoff:
                                    continue
                            except Invalid:
                                continue
                            filtered_ev_refs.append(r_clean)
                        ev_refs = filtered_ev_refs
                    else:
                        ev_refs = [r for r in raw_ev_refs if not r.startswith("mkt:")]
                    ev_st = str(ev.get("effective_status") or "")
                    ev_decision = str(ev.get("decision") or "")
                    ev_c_score = int((ev.get("scores_6d") or {}).get("C", 0))
                    actual_d = ev.get("actual_event_date")
                    has_primary_confirm = bool(ev.get("has_tier_a_confirmation") is True)
                    max_allowed_d = min(td, deadline)
                    detail["observed_event_status"] = ev_st
                    detail["observed_event_decision"] = ev_decision
                    detail["actual_event_date"] = actual_d
                    detail["has_primary_evidence"] = has_primary_confirm

                    if not ev_refs:
                        detail["rejected_unverified_or_backfill_event_refs"] = True
                    elif ev.get("effective_conflict"):
                        detail["conflict_detected"] = True
                        realized_hit = False
                        if rule.get("conflict_policy") == "invalidate":
                            invalidated_hit = True
                            error_reason = "出现相互冲突的一手证据，按冻结规则判失效"
                    else:
                        if (
                            ev_st == "confirmed"
                            and ev_decision != "unverified_queue"
                            and ev_c_score >= 2
                            and has_primary_confirm
                            and isinstance(actual_d, str)
                            and len(actual_d) == 10
                            and actual_d <= max_allowed_d
                        ):
                            realized_hit = True
                        if ev_st in ("cancelled", "expired_unverified"):
                            invalidated_hit = True
                            error_reason = f"目标事件未兑现（状态={ev_st}）"
                        elif rule.get("invalidate_on_rescheduled") is True and ev_st == "rescheduled":
                            invalidated_hit = True
                            error_reason = "目标事件官方宣布延期"

            elif jtype == "fundamental_realization":
                # R3-P0-02: NEVER bypass evidence_registry verification when evidence_registry is omitted or non-Mapping!
                fact_key = str(rule.get("fact_key") or j["subject_id"])
                fact = fund_facts.get(fact_key)
                if isinstance(fact, Mapping):
                    raw_refs = fact.get("evidence_refs")
                    pub_raw = fact.get("published_at_utc")
                    rec_raw = fact.get("received_at_utc")
                    fact_date = fact.get("fact_date") or (
                        str(pub_raw)[:10] if isinstance(pub_raw, str) and len(pub_raw) >= 10 else None
                    )
                    explicit_denied = (
                        fact.get("local_storage") is False
                        or (isinstance(fact.get("permissions"), Mapping) and fact["permissions"].get("local_storage") is False)
                    )
                    refs_valid = (
                        not explicit_denied
                        and isinstance(evidence_registry, Mapping)
                        and isinstance(raw_refs, Sequence)
                        and not isinstance(raw_refs, (str, bytes))
                        and len(raw_refs) > 0
                        and all(
                            isinstance(r, str) and bool(r.strip()) and not r.strip().startswith("mkt:")
                            for r in raw_refs
                        )
                    )
                    if refs_valid:
                        assert isinstance(evidence_registry, Mapping)
                        for r in raw_refs:
                            reg_entry = evidence_registry.get(str(r).strip())
                            if not isinstance(reg_entry, Mapping):
                                refs_valid = False
                                break
                            if (
                                reg_entry.get("evidence_kind") == "market"
                                or str(reg_entry.get("evidence_ref") or "").strip().startswith("mkt:")
                                or reg_entry.get("backfill_assisted") is True
                                or str(reg_entry.get("replay_tag") or "") == "backfill_assisted_replay"
                            ):
                                refs_valid = False
                                break
                            perms = reg_entry.get("permissions")
                            if not isinstance(perms, Mapping) or perms.get("local_storage") is not True:
                                refs_valid = False
                                break
                            rp_raw = reg_entry.get("published_at_utc")
                            rr_raw = reg_entry.get("received_at_utc")
                            if type(rp_raw) is not str or not rp_raw.strip() or type(rr_raw) is not str or not rr_raw.strip():
                                refs_valid = False
                                break
                            try:
                                rp = normalize_utc_key(rp_raw)
                                rr = normalize_utc_key(rr_raw)
                                if rp > cutoff or rr > cutoff:
                                    refs_valid = False
                                    break
                            except Invalid:
                                refs_valid = False
                                break
                    ts_valid = False
                    if pub_raw is not None and rec_raw is not None:
                        try:
                            p_utc = normalize_utc_key(str(pub_raw))
                            r_utc = normalize_utc_key(str(rec_raw))
                            ts_valid = p_utc <= cutoff and r_utc <= cutoff
                        except Invalid:
                            ts_valid = False
                    within_deadline = not is_overdue or (isinstance(fact_date, str) and fact_date <= deadline)

                    if refs_valid and ts_valid and within_deadline:
                        ev_refs = [str(r).strip() for r in raw_refs]
                        outcome = str(fact.get("outcome") or "")
                        detail["observed_fundamental_outcome"] = outcome
                        if outcome == "realized":
                            realized_hit = True
                        elif outcome == "invalidated":
                            invalidated_hit = True
                            error_reason = str(fact.get("error_reason") or "经营/财报核验证据推翻原假设")
                        elif outcome == "conflict":
                            detail["conflict_detected"] = True
                            realized_hit = False
                    else:
                        detail["rejected_unverified_or_unpermitted_fundamental_fact"] = True

            # Conflict adjudication: never cherry-pick realized when both realized and invalidated fire!
            new_status: str | None = None
            if realized_hit and invalidated_hit:
                new_status = "invalidated"
                error_reason = error_reason or "成立条件与证伪条件同时触发，按冻结冲突裁决禁止择优，判为已失效"
                detail["conflict_adjudication"] = "forbid_cherry_picking_invalidated"
            elif invalidated_hit:
                new_status = "invalidated"
                error_reason = error_reason or "预设证伪条件触发"
            elif realized_hit:
                new_status = "realized"
            elif td >= deadline:
                new_status = "expired_insufficient_evidence"
                detail["expired_on_deadline"] = deadline

            if new_status is not None:
                if new_status not in ALLOWED_SETTLEMENT_STATES or new_status == "pending":
                    raise Invalid(f"v4_invalid_settlement_transition:{new_status}")
                # Never fabricate a market ref for a fundamental judgment; expired judgments may record explicit expiry ref
                final_refs = ev_refs if ev_refs else [f"deadline_expired:{j['judgment_id']}:{deadline}"]
                settled_changes.append(
                    {
                        "judgment_id": j["judgment_id"],
                        "judgment_type": jtype,
                        "subject_id": j["subject_id"],
                        "statement": j["statement"],
                        "prior_status": "pending",
                        "new_status": new_status,
                        "settled_trade_date": td,
                        "settled_at_utc": cutoff,
                        "error_reason": error_reason,
                        "evidence_refs": final_refs,
                        "detail": detail,
                    }
                )

        return settled_changes

    def settle_due_judgments(
        self,
        *,
        trade_date: str,
        as_of_utc: str,
        market_analysis: Mapping[str, Any],
        events_analysis: Mapping[str, Any],
        evidence_registry: Mapping[str, Mapping[str, Any]] | None = None,
        market_analysis_by_date: Mapping[str, Mapping[str, Any]] | None = None,
        verified_fundamental_facts: Mapping[str, Mapping[str, Any]] | None = None,
        record_kind: str = "formal",
    ) -> list[dict[str, Any]]:
        """Evaluate and atomically persist settlements for all due pending judgments."""
        db = self._require_writable()
        rk = validate_record_kind(record_kind)
        settled_changes = self.evaluate_due_judgments(
            trade_date=trade_date,
            as_of_utc=as_of_utc,
            market_analysis=market_analysis,
            events_analysis=events_analysis,
            evidence_registry=evidence_registry,
            market_analysis_by_date=market_analysis_by_date,
            verified_fundamental_facts=verified_fundamental_facts,
            record_kind=rk,
        )
        if not settled_changes:
            return []
        with advisory_file_lock(self.lock_path):
            self._check_capacity_before_write()
            with db:
                for st in settled_changes:
                    db.execute(
                        """
                        INSERT INTO v4_judgment_settlements (
                            record_kind, judgment_id, status, settled_trade_date,
                            settled_at_utc, evidence_refs_json, error_reason, detail_json
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            rk,
                            str(st["judgment_id"]),
                            str(st["new_status"]),
                            str(st["settled_trade_date"]),
                            normalize_utc_key(str(st["settled_at_utc"])),
                            json.dumps(list(st["evidence_refs"]), ensure_ascii=False),
                            st.get("error_reason"),
                            json.dumps(st.get("detail") or {}, ensure_ascii=False, sort_keys=True),
                        ),
                    )
        return settled_changes

    # ---------------- M3 Supersedes Append-Only Correction Chain (N09 + P2-1 Monotonicity) ----------------

    def record_m3_correction(
        self,
        *,
        record_kind: str = "formal",
        target_kind: str,
        root_id: str,
        supersedes_id: str,
        created_at_utc: str,
        error_reason: str,
        affected_objects: Sequence[str],
        evidence_changes: Sequence[str],
        corrected_summary: str,
    ) -> dict[str, Any]:
        """Append an immutable M3 supersedes correction enforcing no-fork & timestamp monotonicity."""
        db = self._require_writable()
        rk = validate_record_kind(record_kind)
        if type(target_kind) is not str or target_kind not in ALLOWED_CORRECTION_TARGET_KINDS:
            raise Invalid(f"v4_invalid_correction_target_kind:{target_kind}")
        rid = _require_nonempty_str(root_id, "root_id")
        sup_id = _require_nonempty_str(supersedes_id, "supersedes_id")
        created = normalize_utc_key(created_at_utc)
        reason = _require_nonempty_str(error_reason, "error_reason")
        summary = _require_nonempty_str(corrected_summary, "corrected_summary")
        if isinstance(affected_objects, (str, bytes)) or not isinstance(affected_objects, Sequence) or not affected_objects:
            raise Invalid("v4_correction_affected_objects_required")
        aff = [_require_nonempty_str(a, "affected_object") for a in affected_objects]
        if isinstance(evidence_changes, (str, bytes)) or not isinstance(evidence_changes, Sequence) or not evidence_changes:
            raise Invalid("v4_correction_evidence_changes_required")
        ev_chg = [_require_nonempty_str(e, "evidence_change") for e in evidence_changes]

        core = {
            "record_kind": rk,
            "target_kind": target_kind,
            "root_id": rid,
            "supersedes_id": sup_id,
            "created_at_utc": created,
            "error_reason": reason,
            "affected_objects": aff,
            "evidence_changes": ev_chg,
            "corrected_summary": summary,
            "skip_reminder_ack": True,
            "original_eval_preserved": True,
        }
        c_digest = digest(core)
        cid = f"cor_{c_digest[:16]}"

        with advisory_file_lock(self.lock_path):
            self._check_capacity_before_write()
            if target_kind == "snapshot":
                root_row = db.execute(
                    "SELECT snapshot_id, created_at_utc FROM v4_snapshots WHERE record_kind = ? AND snapshot_id = ?",
                    (rk, rid),
                ).fetchone()
            else:
                root_row = db.execute(
                    "SELECT judgment_id, created_at_utc FROM v4_judgments WHERE record_kind = ? AND judgment_id = ?",
                    (rk, rid),
                ).fetchone()
            if root_row is None:
                raise Invalid(f"v4_correction_root_not_found:{target_kind}:{rid}")

            predecessor_ts = normalize_utc_key(str(root_row["created_at_utc"]))
            if sup_id != rid:
                prev_corr = db.execute(
                    """
                    SELECT correction_id, created_at_utc FROM v4_corrections
                    WHERE record_kind = ? AND root_id = ? AND correction_id = ?
                    """,
                    (rk, rid, sup_id),
                ).fetchone()
                if prev_corr is None:
                    raise Invalid(f"v4_correction_supersedes_not_in_chain:{sup_id}")
                predecessor_ts = normalize_utc_key(str(prev_corr["created_at_utc"]))

            # P2-1: Enforce timestamp monotonicity along supersedes chain
            if created < predecessor_ts:
                raise Invalid(f"v4_correction_timestamp_before_predecessor:{created}<{predecessor_ts}")

            dup = db.execute(
                """
                SELECT correction_id FROM v4_corrections
                WHERE record_kind = ? AND root_id = ? AND supersedes_id = ?
                """,
                (rk, rid, sup_id),
            ).fetchone()
            if dup is not None:
                raise Invalid(f"v4_correction_chain_fork_forbidden:{sup_id}")

            with db:
                db.execute(
                    """
                    INSERT INTO v4_corrections (
                        record_kind, correction_id, target_kind, root_id, supersedes_id,
                        created_at_utc, error_reason, affected_objects_json,
                        evidence_changes_json, corrected_summary, skip_reminder_ack,
                        original_eval_preserved, correction_digest
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 1, ?)
                    """,
                    (
                        rk,
                        cid,
                        target_kind,
                        rid,
                        sup_id,
                        created,
                        reason,
                        json.dumps(aff, ensure_ascii=False),
                        json.dumps(ev_chg, ensure_ascii=False),
                        summary,
                        c_digest,
                    ),
                )
        return {"correction_id": cid, "correction_digest": c_digest, **core}

    def list_corrections(self, *, record_kind: str = "formal", root_id: str | None = None) -> list[dict[str, Any]]:
        rk = validate_record_kind(record_kind)
        if self.db is None:
            return []
        if root_id is not None:
            rows = self.db.execute(
                """
                SELECT * FROM v4_corrections
                WHERE record_kind = ? AND root_id = ?
                ORDER BY created_at_utc ASC, correction_id ASC
                """,
                (rk, root_id),
            ).fetchall()
        else:
            rows = self.db.execute(
                """
                SELECT * FROM v4_corrections
                WHERE record_kind = ?
                ORDER BY created_at_utc ASC, correction_id ASC
                """,
                (rk,),
            ).fetchall()
        return [
            {
                "correction_id": str(r["correction_id"]),
                "record_kind": rk,
                "target_kind": str(r["target_kind"]),
                "root_id": str(r["root_id"]),
                "supersedes_id": str(r["supersedes_id"]),
                "created_at_utc": str(r["created_at_utc"]),
                "error_reason": str(r["error_reason"]),
                "affected_objects": json.loads(r["affected_objects_json"]),
                "evidence_changes": json.loads(r["evidence_changes_json"]),
                "corrected_summary": str(r["corrected_summary"]),
                "skip_reminder_ack": bool(r["skip_reminder_ack"]),
                "original_eval_preserved": bool(r["original_eval_preserved"]),
                "correction_digest": str(r["correction_digest"]),
            }
            for r in rows
        ]

    # ---------------- Versioned PIT User Long-Term Tracked Events (<= 10 active, P0-06) ----------------

    def add_tracked_event(
        self,
        *,
        theme_id: str,
        title: str,
        reason: str,
        key_variables: str,
        next_verification_node: str,
        created_at_utc: str,
        last_change_summary: str = "初始登记，等待验证节点",
    ) -> dict[str, Any]:
        db = self._require_writable()
        if type(theme_id) is not str or theme_id not in ALLOWED_TRACKED_THEMES:
            raise Invalid(f"v4_invalid_tracked_theme:{theme_id}")
        t_title = _require_nonempty_str(title, "title")
        t_reason = _require_nonempty_str(reason, "reason")
        t_vars = _require_nonempty_str(key_variables, "key_variables")
        t_node = _require_nonempty_str(next_verification_node, "next_verification_node")
        t_chg = _require_nonempty_str(last_change_summary, "last_change_summary")
        ts = normalize_utc_key(created_at_utc)
        tid = f"trk_{digest({'theme_id': theme_id, 'title': t_title, 'ts': ts})[:12]}"

        with advisory_file_lock(self.lock_path):
            self._check_capacity_before_write()
            cnt_row = db.execute(
                "SELECT COUNT(*) AS c FROM v4_tracked_events WHERE status != 'archived'"
            ).fetchone()
            if int(cnt_row["c"]) >= MAX_ACTIVE_TRACKED_EVENTS:
                raise Invalid(f"v4_tracked_events_limit_exceeded:{MAX_ACTIVE_TRACKED_EVENTS}")
            with db:
                db.execute(
                    """
                    INSERT INTO v4_tracked_events (
                        tracked_id, theme_id, title, reason, key_variables,
                        next_verification_node, last_change_summary, status,
                        created_at_utc, updated_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 'active', ?, ?)
                    """,
                    (tid, theme_id, t_title, t_reason, t_vars, t_node, t_chg, ts, ts),
                )
                db.execute(
                    """
                    INSERT INTO v4_tracked_event_versions (
                        tracked_id, theme_id, title, reason, key_variables,
                        next_verification_node, last_change_summary, status, effective_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 'active', ?)
                    """,
                    (tid, theme_id, t_title, t_reason, t_vars, t_node, t_chg, ts),
                )
        return {
            "tracked_id": tid,
            "theme_id": theme_id,
            "title": t_title,
            "reason": t_reason,
            "key_variables": t_vars,
            "next_verification_node": t_node,
            "last_change_summary": t_chg,
            "status": "active",
            "created_at_utc": ts,
            "updated_at_utc": ts,
        }

    def update_tracked_event(
        self,
        *,
        tracked_id: str,
        updated_at_utc: str,
        status: str | None = None,
        last_change_summary: str | None = None,
        next_verification_node: str | None = None,
    ) -> dict[str, Any]:
        db = self._require_writable()
        tid = _require_nonempty_str(tracked_id, "tracked_id")
        ts = normalize_utc_key(updated_at_utc)
        if status is not None and status not in ALLOWED_TRACKED_STATUSES:
            raise Invalid(f"v4_invalid_tracked_status:{status}")
        with advisory_file_lock(self.lock_path):
            row = db.execute("SELECT * FROM v4_tracked_events WHERE tracked_id = ?", (tid,)).fetchone()
            if row is None:
                raise Invalid(f"v4_tracked_event_not_found:{tid}")
            if ts < normalize_utc_key(str(row["updated_at_utc"])):
                raise Invalid("v4_tracked_event_update_timestamp_backwards")
            new_status = status if status is not None else str(row["status"])
            if str(row["status"]) == "archived" and new_status != "archived":
                cnt_row = db.execute(
                    "SELECT COUNT(*) AS c FROM v4_tracked_events WHERE status != 'archived'"
                ).fetchone()
                if int(cnt_row["c"]) >= MAX_ACTIVE_TRACKED_EVENTS:
                    raise Invalid(f"v4_tracked_events_limit_exceeded:{MAX_ACTIVE_TRACKED_EVENTS}")
            new_summary = (
                _require_nonempty_str(last_change_summary, "last_change_summary")
                if last_change_summary is not None
                else str(row["last_change_summary"])
            )
            new_node = (
                _require_nonempty_str(next_verification_node, "next_verification_node")
                if next_verification_node is not None
                else str(row["next_verification_node"])
            )
            with db:
                db.execute(
                    """
                    UPDATE v4_tracked_events
                    SET status = ?, last_change_summary = ?, next_verification_node = ?, updated_at_utc = ?
                    WHERE tracked_id = ?
                    """,
                    (new_status, new_summary, new_node, ts, tid),
                )
                db.execute(
                    """
                    INSERT INTO v4_tracked_event_versions (
                        tracked_id, theme_id, title, reason, key_variables,
                        next_verification_node, last_change_summary, status, effective_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        tid,
                        str(row["theme_id"]),
                        str(row["title"]),
                        str(row["reason"]),
                        str(row["key_variables"]),
                        new_node,
                        new_summary,
                        new_status,
                        ts,
                    ),
                )
        return {
            "tracked_id": tid,
            "theme_id": str(row["theme_id"]),
            "title": str(row["title"]),
            "status": new_status,
            "last_change_summary": new_summary,
            "next_verification_node": new_node,
            "updated_at_utc": ts,
        }

    def list_tracked_events(self, *, include_archived: bool = False) -> list[dict[str, Any]]:
        if self.db is None:
            return []
        if include_archived:
            rows = self.db.execute("SELECT * FROM v4_tracked_events ORDER BY created_at_utc ASC, tracked_id ASC").fetchall()
        else:
            rows = self.db.execute(
                "SELECT * FROM v4_tracked_events WHERE status != 'archived' ORDER BY created_at_utc ASC, tracked_id ASC"
            ).fetchall()
        return [dict(r) for r in rows]

    def list_tracked_events_as_of(
        self, as_of_utc: str, *, include_archived: bool = False
    ) -> list[dict[str, Any]]:
        """Reconstruct the exact watchlist active at `as_of_utc` from version history (P0-06)."""
        if self.db is None:
            return []
        cutoff = normalize_utc_key(as_of_utc)
        rows = self.db.execute(
            """
            SELECT v.*
            FROM v4_tracked_event_versions v
            INNER JOIN (
                SELECT tracked_id, MAX(version_id) AS max_vid
                FROM v4_tracked_event_versions
                WHERE effective_at_utc <= ?
                GROUP BY tracked_id
            ) latest ON v.tracked_id = latest.tracked_id AND v.version_id = latest.max_vid
            ORDER BY v.effective_at_utc ASC, v.tracked_id ASC
            """,
            (cutoff,),
        ).fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            if not include_archived and str(r["status"]) == "archived":
                continue
            out.append(
                {
                    "tracked_id": str(r["tracked_id"]),
                    "theme_id": str(r["theme_id"]),
                    "title": str(r["title"]),
                    "reason": str(r["reason"]),
                    "key_variables": str(r["key_variables"]),
                    "next_verification_node": str(r["next_verification_node"]),
                    "last_change_summary": str(r["last_change_summary"]),
                    "status": str(r["status"]),
                    "updated_at_utc": str(r["effective_at_utc"]),
                }
            )
        return out

    # ---------------- 10-Second Append-Only User Feedback ----------------

    def record_feedback(
        self,
        *,
        record_kind: str = "formal",
        target_kind: str,
        target_id: str,
        action: str,
        created_at_utc: str,
        note: str = "",
    ) -> dict[str, Any]:
        """Append 10-second user feedback; NEVER mutates historical snapshots, judgments, or evidence grades."""
        db = self._require_writable()
        rk = validate_record_kind(record_kind)
        t_kind = _require_nonempty_str(target_kind, "target_kind")
        t_id = _require_nonempty_str(target_id, "target_id")
        if type(action) is not str or action not in ALLOWED_FEEDBACK_ACTIONS:
            raise Invalid(f"v4_invalid_feedback_action:{action}")
        if type(note) is not str:
            raise Invalid("v4_feedback_note_must_be_str")
        ts = normalize_utc_key(created_at_utc)
        fid = f"fb_{digest({'rk': rk, 'tk': t_kind, 'ti': t_id, 'act': action, 'note': note, 'ts': ts})[:14]}"

        with advisory_file_lock(self.lock_path):
            self._check_capacity_before_write()
            with db:
                db.execute(
                    """
                    INSERT INTO v4_user_feedback (
                        feedback_id, record_kind, target_kind, target_id, action, note, created_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (fid, rk, t_kind, t_id, action, note.strip(), ts),
                )
        return {
            "feedback_id": fid,
            "record_kind": rk,
            "target_kind": t_kind,
            "target_id": t_id,
            "action": action,
            "note": note.strip(),
            "created_at_utc": ts,
            "mutated_historical_records": False,
        }

    def list_feedback(self, *, record_kind: str = "formal") -> list[dict[str, Any]]:
        rk = validate_record_kind(record_kind)
        if self.db is None:
            return []
        rows = self.db.execute(
            "SELECT * FROM v4_user_feedback WHERE record_kind = ? ORDER BY created_at_utc ASC, feedback_id ASC",
            (rk,),
        ).fetchall()
        return [dict(r) for r in rows]
