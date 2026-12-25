"""V3 Stage 5b zero-source M3 `supersedes` correction ledger, immutable chain, and separated eval deltas."""

from __future__ import annotations

from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
from typing import Any, Mapping, Sequence

from .models import Invalid, canonical, digest, stamp, text, utc_now
from .store import CHECKOUT, external_path
from .v2_contracts import V2Taxonomy, load_v2_taxonomy
from .v3_brief import verify_committed_v3_brief
from .v3_brief_guard import (
    V3BriefGuardFailed,
    V3_ADDENDUM_TITLE_PREFIX,
    validate_v3_correction_addendum_markdown,
)
from .v3_contracts import V3ExtensionContract, load_v3_extension_contract
from .v3_market_store import ALLOWED_RECORD_KINDS
from .v3_transport import advisory_file_lock, normalize_utc_key

APPLICATION_ID = 0x56334331  # "V3C1"
SCHEMA_VERSION = 1
PAGE_SIZE = 4096
MAX_PAGE_COUNT = 65536
DATABASE_LIMIT = 268435456  # 256 MiB
ALLOWED_LEVELS = frozenset({"L1", "L2", "L3", "L4", "L5"})
_LEVEL_SIDE = {
    "L1": "buy",
    "L2": "buy",
    "L3": "observe",
    "L4": "sell",
    "L5": "sell",
}
_LEVEL_STRENGTH = {"L1": 2, "L2": 1, "L3": 0, "L4": 1, "L5": 2}

SCHEMA = f"""
CREATE TABLE v3_brief_roots (
    root_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    record_kind TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    as_of_utc TEXT NOT NULL,
    run_dir TEXT NOT NULL,
    brief_path TEXT NOT NULL,
    brief_sha256 TEXT NOT NULL,
    eval_path TEXT NOT NULL,
    eval_sha256 TEXT NOT NULL,
    registered_at_utc TEXT NOT NULL,
    UNIQUE(record_kind, run_id)
);
CREATE INDEX idx_v3_br_kind_date ON v3_brief_roots(record_kind, trade_date);

CREATE TABLE v3_correction_revisions (
    revision_id TEXT PRIMARY KEY,
    root_id TEXT NOT NULL REFERENCES v3_brief_roots(root_id),
    record_kind TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    chain_seq INTEGER NOT NULL,
    supersedes_revision_id TEXT UNIQUE NOT NULL,
    correction_run_id TEXT UNIQUE NOT NULL,
    correction_dir TEXT NOT NULL,
    addendum_path TEXT NOT NULL,
    addendum_sha256 TEXT NOT NULL,
    corrected_eval_path TEXT,
    corrected_eval_sha256 TEXT,
    public_summary_zh TEXT NOT NULL,
    skipped_reminder_ack INTEGER NOT NULL CHECK(skipped_reminder_ack = 1),
    reminder_acks_written INTEGER NOT NULL CHECK(reminder_acks_written = 0),
    issued_at_utc TEXT NOT NULL,
    UNIQUE(root_id, chain_seq)
);
CREATE INDEX idx_v3_cr_kind_issued ON v3_correction_revisions(record_kind, issued_at_utc);

CREATE TABLE v3_correction_eval_deltas (
    delta_id INTEGER PRIMARY KEY AUTOINCREMENT,
    revision_id TEXT NOT NULL REFERENCES v3_correction_revisions(revision_id),
    root_id TEXT NOT NULL REFERENCES v3_brief_roots(root_id),
    record_kind TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    sector_code TEXT NOT NULL,
    original_final_level TEXT NOT NULL,
    corrected_final_level TEXT NOT NULL,
    original_directional_side TEXT NOT NULL,
    corrected_directional_side TEXT NOT NULL,
    correction_reason TEXT NOT NULL,
    recorded_at_utc TEXT NOT NULL,
    UNIQUE(revision_id, sector_code)
);
CREATE INDEX idx_v3_ced_kind_root ON v3_correction_eval_deltas(record_kind, root_id);

PRAGMA user_version={SCHEMA_VERSION};
PRAGMA application_id={APPLICATION_ID};
"""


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
    wal = Path(str(path) + "-wal")
    shm = Path(str(path) + "-shm")
    if wal.exists() or shm.exists():
        return path.as_uri() + "?mode=ro"
    return path.as_uri() + "?mode=ro&immutable=1"


def _verify_schema(conn: sqlite3.Connection) -> None:
    if (
        conn.execute("PRAGMA user_version").fetchone()[0] != SCHEMA_VERSION
        or conn.execute("PRAGMA application_id").fetchone()[0] != APPLICATION_ID
    ):
        raise Invalid("unrelated_or_unsupported_v3_corrections_db")
    with closing(sqlite3.connect(":memory:")) as ref:
        ref.executescript(SCHEMA)
        if _schema_signature(conn) != _schema_signature(ref):
            raise Invalid("existing_v3_corrections_db_schema_mismatch")
    if conn.execute("PRAGMA quick_check").fetchone()[0] != "ok":
        raise Invalid("existing_v3_corrections_db_integrity_failure")


def _assert_m3_contract(v3_contract: V3ExtensionContract) -> None:
    m3 = v3_contract.corrections_m3
    required_true = (
        "immutable_original_artifacts",
        "separate_correction_run_dir",
        "zero_source_addendum_required",
        "skip_reminder_ack",
        "separate_original_and_corrected_eval",
        "unique_supersedes_leaf_chain",
    )
    for k in required_true:
        if m3.get(k) is not True:
            raise Invalid(f"v3_m3_contract_violation:{k}")


def _validate_external_dir(path_arg: str | Path) -> Path:
    path = Path(path_arg)
    if not path.is_absolute():
        raise Invalid("absolute_external_correction_dir_required")
    for part in (path, *path.parents):
        if part.is_symlink() or part.is_junction():
            raise Invalid("linked_correction_dir_forbidden")
    resolved = path.resolve()
    if resolved == CHECKOUT or CHECKOUT in resolved.parents:
        raise Invalid("v3_correction_artifacts_must_be_outside_checkout")
    if any((parent / ".git").exists() for parent in resolved.parents):
        raise Invalid("v3_correction_artifacts_must_be_outside_git_checkout")
    if path.exists() and not path.is_dir():
        raise Invalid("correction_output_dir_must_be_directory")
    path.mkdir(parents=True, exist_ok=True)
    return path.resolve()


def _safe_correction_dir(output_root: Path, record_kind: str, correction_run_id: str) -> Path:
    clean_id = text(correction_run_id, "correction_run_id", 120).strip()
    kind_root = output_root / "corrections" / record_kind
    _validate_external_dir(kind_root)
    slug = re.sub(r"[^A-Za-z0-9._-]+", "_", clean_id).strip("._-") or "corr"
    slug = slug[:40]
    suffix = hashlib.sha256(clean_id.encode("utf-8")).hexdigest()[:12]
    cdir = kind_root / f"{slug}_{suffix}"
    if cdir.exists():
        raise Invalid(f"separate_correction_run_dir_already_exists:{cdir.name}")
    _validate_external_dir(cdir)
    if cdir.resolve().parent != kind_root.resolve():
        raise Invalid("invalid_v3_correction_dir")
    return cdir


def _exclusive_write_bytes(dest_path: Path, payload: bytes) -> str:
    checked = external_path(dest_path)
    checked.parent.mkdir(parents=True, exist_ok=True)
    if checked.exists():
        raise Invalid(f"correction_artifact_already_exists:{checked.name}")
    expected_sha = hashlib.sha256(payload).hexdigest()
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_BINARY"):
        flags |= os.O_BINARY
    fd = os.open(str(checked), flags, 0o600)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
    except Exception:
        if checked.exists():
            try:
                checked.unlink()
            except OSError:
                pass
        raise
    if hashlib.sha256(checked.read_bytes()).hexdigest() != expected_sha:
        raise Invalid("v3_correction_artifact_hash_mismatch_after_write")
    return expected_sha


def _verify_file_sha(path_str: str, expected_sha: str, label: str) -> bytes:
    p = external_path(path_str)
    if not p.is_file():
        raise Invalid(f"missing_{label}_artifact:{p.name}")
    raw = p.read_bytes()
    if hashlib.sha256(raw).hexdigest() != expected_sha:
        raise Invalid(f"tampered_{label}_artifact_sha256")
    return raw


class V3CorrectionLedger:
    """256 MiB WAL SQLite append-only ledger enforcing M3 unique supersedes leaf chain & separated evals."""

    def __init__(
        self,
        path: str | Path,
        *,
        clock=None,
        read_only: bool = False,
    ) -> None:
        if type(read_only) is not bool:
            raise Invalid("read_only_must_be_bool")
        self.path = external_path(path)
        self.clock = clock or utc_now
        self.read_only = read_only

        exists = self.path.exists() and self.path.stat().st_size > 0
        if read_only and not exists:
            raise Invalid(f"v3_corrections_db_not_found:{self.path}")
        if exists:
            if _sidecar_bytes(self.path) > DATABASE_LIMIT:
                raise Invalid("v3_corrections_db_size_limit")
            with closing(sqlite3.connect(_readonly_sqlite_uri(self.path), uri=True)) as check_conn:
                _verify_schema(check_conn)
        elif not read_only:
            self.path.parent.mkdir(parents=True, exist_ok=True)

        if read_only:
            self.db = sqlite3.connect(_readonly_sqlite_uri(self.path), uri=True, timeout=5, isolation_level=None)
            self.db.row_factory = sqlite3.Row
            self.db.execute("PRAGMA foreign_keys=ON")
            self.db.execute("PRAGMA query_only=ON")
            _verify_schema(self.db)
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
    def open_readonly(cls, path: str | Path, *, clock=None) -> V3CorrectionLedger:
        return cls(path, clock=clock, read_only=True)

    def close(self) -> None:
        self.db.close()

    def __enter__(self) -> V3CorrectionLedger:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def _assert_capacity(self) -> None:
        sidecar = _sidecar_bytes(self.path)
        page_bytes = int(self.db.execute("PRAGMA page_count").fetchone()[0]) * PAGE_SIZE
        if sidecar >= DATABASE_LIMIT or page_bytes >= DATABASE_LIMIT:
            raise Invalid("v3_corrections_db_capacity_exceeded")

    def _lock(self):
        return advisory_file_lock(self.path.parent / f".{self.path.name}.lock")


def register_v3_brief(
    *,
    ledger_path: str | Path,
    brief_run_dir: str | Path,
    clock=None,
    v3_contract: V3ExtensionContract | None = None,
) -> dict[str, Any]:
    """Register an immutable COMMITTED V3 brief root in the M3 correction ledger."""
    v3_con = v3_contract if v3_contract is not None else load_v3_extension_contract()
    _assert_m3_contract(v3_con)

    verified = verify_committed_v3_brief(brief_run_dir)
    manifest = verified["manifest"]
    rk = str(manifest["record_kind"])
    if rk not in ALLOWED_RECORD_KINDS:
        raise Invalid(f"invalid_record_kind:{rk}")
    run_id = str(manifest["run_id"])
    root_id = f"root-{digest([rk, run_id, manifest['brief_sha256'], manifest['eval_sha256']])[:16]}"

    with V3CorrectionLedger(ledger_path, clock=clock) as ledger:
        with ledger._lock():
            ledger.db.execute("BEGIN IMMEDIATE")
            try:
                now_utc = normalize_utc_key(ledger.clock())
                existing = ledger.db.execute(
                    "SELECT * FROM v3_brief_roots WHERE record_kind = ? AND run_id = ?",
                    (rk, run_id),
                ).fetchone()
                if existing is not None:
                    if (
                        existing["brief_sha256"] != manifest["brief_sha256"]
                        or existing["eval_sha256"] != manifest["eval_sha256"]
                    ):
                        raise Invalid("registered_root_hash_conflict")
                    ledger.db.execute("ROLLBACK")
                    return {"status": "ALREADY_REGISTERED", **dict(existing)}

                ledger.db.execute(
                    """
                    INSERT INTO v3_brief_roots (
                        root_id, run_id, record_kind, trade_date, as_of_utc,
                        run_dir, brief_path, brief_sha256, eval_path, eval_sha256,
                        registered_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        root_id,
                        run_id,
                        rk,
                        str(manifest["trade_date"]),
                        normalize_utc_key(str(manifest["as_of_utc"])),
                        str(Path(brief_run_dir).resolve()),
                        str(external_path(manifest["brief_path"])),
                        str(manifest["brief_sha256"]),
                        str(external_path(manifest["eval_path"])),
                        str(manifest["eval_sha256"]),
                        now_utc,
                    ),
                )
                ledger._assert_capacity()
                ledger.db.execute("COMMIT")
                return {
                    "status": "REGISTERED",
                    "root_id": root_id,
                    "run_id": run_id,
                    "record_kind": rk,
                    "trade_date": str(manifest["trade_date"]),
                    "brief_sha256": str(manifest["brief_sha256"]),
                    "eval_sha256": str(manifest["eval_sha256"]),
                }
            except Exception:
                if ledger.db.in_transaction:
                    ledger.db.execute("ROLLBACK")
                raise


def _render_zero_source_addendum(
    *,
    trade_date: str,
    chain_seq: int,
    public_summary_zh: str,
    factual_corrections: Sequence[Mapping[str, str]],
    sector_eval_revisions: Sequence[Mapping[str, Any]],
    taxonomy: V2Taxonomy,
) -> str:
    sec_names = {s.sector_code: s.name_zh for s in taxonomy.sectors}
    lines: list[str] = [
        f"{V3_ADDENDUM_TITLE_PREFIX}{trade_date}",
        "",
        "## 更正概览",
        f"- 原简报交易日：{trade_date}｜修订序号：第 {chain_seq} 次更正（原稿保持只读不可变，本附页独立发布）",
        f"- 勘误摘要：{public_summary_zh}",
        "",
        "## 事实勘误明细",
    ]
    for item in factual_corrections:
        field_zh = text(item.get("field_zh"), "field_zh", 80).strip()
        orig_txt = text(item.get("original_text"), "original_text", 300).strip()
        corr_txt = text(item.get("corrected_text"), "corrected_text", 300).strip()
        reason_zh = text(item.get("reason_zh"), "reason_zh", 300).strip()
        lines.append(f"- 【{field_zh}】原表述：{orig_txt}｜更正为：{corr_txt}｜原因：{reason_zh}")

    lines.extend(["", "## 结论与评估影响说明"])
    if not sector_eval_revisions:
        lines.append("- 本次勘误仅修正事实陈述，不改变原简报各行业分级建议；原始评估与更正评估严格分表留档，且本次更正不重复写入未来事件提醒确认记录。")
    else:
        for rev in sector_eval_revisions:
            sc = str(rev["sector_code"])
            sname = sec_names.get(sc, sc)
            lines.append(
                f"- 行业【{sname}】：原分级 {rev['original_final_level']} → 更正为 {rev['corrected_final_level']}｜"
                f"说明：{rev['correction_reason']}"
            )
        lines.append("- 原始预测评估与更正后评估按规范严格分表留档，原稿及原始评估文件逐字节保持不变，且本次更正不写入未来事件提醒确认记录。")
    return "\n".join(lines) + "\n"


def issue_v3_correction(
    *,
    ledger_path: str | Path,
    root_id: str,
    supersedes_revision_id: str,
    output_dir: str | Path,
    record_kind: str,
    public_summary_zh: str,
    factual_corrections: Sequence[Mapping[str, str]],
    sector_eval_revisions: Sequence[Mapping[str, Any]] = (),
    correction_run_id: str | None = None,
    dynamic_forbidden_tokens: Sequence[str] = (),
    clock=None,
    v2_taxonomy: V2Taxonomy | None = None,
    v3_contract: V3ExtensionContract | None = None,
) -> dict[str, Any]:
    """Issue a zero-source M3 `supersedes` correction addendum in a separate run dir with zero reminder ACKs."""
    v3_con = v3_contract if v3_contract is not None else load_v3_extension_contract()
    _assert_m3_contract(v3_con)
    tax = v2_taxonomy if v2_taxonomy is not None else load_v2_taxonomy()
    if record_kind not in ALLOWED_RECORD_KINDS:
        raise Invalid(f"invalid_record_kind:{record_kind}")
    clean_root = text(root_id, "root_id", 120).strip()
    clean_sup = text(supersedes_revision_id, "supersedes_revision_id", 120).strip()
    clean_summary = text(public_summary_zh, "public_summary_zh", 300).strip()
    if not factual_corrections:
        raise Invalid("correction_requires_at_least_one_factual_item")

    out_root = _validate_external_dir(output_dir)
    valid_sectors = {s.sector_code for s in tax.sectors}

    with V3CorrectionLedger(ledger_path, clock=clock) as ledger:
        with ledger._lock():
            ledger.db.execute("BEGIN IMMEDIATE")
            created_dir: Path | None = None
            try:
                root_row = ledger.db.execute(
                    "SELECT * FROM v3_brief_roots WHERE root_id = ?",
                    (clean_root,),
                ).fetchone()
                if root_row is None:
                    raise Invalid(f"brief_root_not_found:{clean_root}")
                if str(root_row["record_kind"]) != record_kind:
                    raise Invalid(f"correction_record_kind_mismatch:{record_kind}!={root_row['record_kind']}")

                # Defense 10: Verify original artifacts byte-for-byte BEFORE issuing any correction
                _verify_file_sha(root_row["brief_path"], root_row["brief_sha256"], "original_brief")
                orig_eval_bytes = _verify_file_sha(root_row["eval_path"], root_row["eval_sha256"], "original_eval")
                orig_eval_obj = json.loads(orig_eval_bytes.decode("utf-8"))
                orig_rows_by_sec = {
                    str(r["sector_code"]): dict(r)
                    for r in (orig_eval_obj.get("sector_rows_31") or ())
                }

                # Determine current unique leaf in chain (prevent any fork)
                latest_rev = ledger.db.execute(
                    """
                    SELECT * FROM v3_correction_revisions
                    WHERE root_id = ?
                    ORDER BY chain_seq DESC LIMIT 1
                    """,
                    (clean_root,),
                ).fetchone()
                expected_leaf = str(latest_rev["revision_id"]) if latest_rev is not None else clean_root
                if clean_sup != expected_leaf:
                    raise Invalid(f"supersedes_branch_conflict:expected_leaf={expected_leaf}:got={clean_sup}")
                if latest_rev is not None:
                    _verify_file_sha(latest_rev["addendum_path"], latest_rev["addendum_sha256"], "prior_addendum")
                    if latest_rev["corrected_eval_path"] is not None:
                        _verify_file_sha(
                            latest_rev["corrected_eval_path"],
                            latest_rev["corrected_eval_sha256"],
                            "prior_corrected_eval",
                        )

                next_seq = (int(latest_rev["chain_seq"]) + 1) if latest_rev is not None else 1
                now_utc = normalize_utc_key(ledger.clock())
                trade_date = str(root_row["trade_date"])

                # Load latest effective sector levels across prior revisions so C2 cannot re-escalate a C1 downgrade
                prior_delta_rows = ledger.db.execute(
                    """
                    SELECT sector_code, corrected_final_level
                    FROM v3_correction_eval_deltas
                    WHERE root_id = ?
                    ORDER BY delta_id ASC
                    """,
                    (clean_root,),
                ).fetchall()
                latest_effective_lvl_by_sec = {
                    str(r["sector_code"]): str(r["corrected_final_level"])
                    for r in prior_delta_rows
                }

                # Validate separated sector eval deltas: corrections may ONLY downgrade/withdraw same-side strength vs latest effective level
                clean_eval_revs: list[dict[str, Any]] = []
                seen_secs: set[str] = set()
                for rev in sector_eval_revisions:
                    sc = text(rev.get("sector_code"), "sector_code", 64).strip()
                    if sc not in valid_sectors or sc in seen_secs:
                        raise Invalid(f"invalid_or_duplicate_correction_sector:{sc}")
                    seen_secs.add(sc)
                    corr_lvl = text(rev.get("corrected_final_level"), "corrected_final_level", 16).strip()
                    if corr_lvl not in ALLOWED_LEVELS:
                        raise Invalid(f"invalid_corrected_level:{corr_lvl}")
                    orig_row = orig_rows_by_sec.get(sc)
                    if orig_row is None:
                        raise Invalid(f"original_eval_missing_sector:{sc}")
                    orig_lvl = str(orig_row["final_level"])
                    eff_prev_lvl = latest_effective_lvl_by_sec.get(sc, orig_lvl)
                    eff_prev_side = _LEVEL_SIDE[eff_prev_lvl]
                    corr_side = _LEVEL_SIDE[corr_lvl]
                    if corr_lvl != "L3":
                        if eff_prev_lvl == "L3":
                            raise Invalid(f"correction_cannot_escalate_from_observe:{sc}:{eff_prev_lvl}->{corr_lvl}")
                        if corr_side != eff_prev_side:
                            raise Invalid(f"correction_cannot_flip_direction:{sc}:{eff_prev_lvl}->{corr_lvl}")
                        if _LEVEL_STRENGTH[corr_lvl] > _LEVEL_STRENGTH[eff_prev_lvl]:
                            raise Invalid(f"correction_cannot_escalate_strength:{sc}:{eff_prev_lvl}->{corr_lvl}")
                    clean_eval_revs.append(
                        {
                            "sector_code": sc,
                            "original_final_level": orig_lvl,
                            "corrected_final_level": corr_lvl,
                            "original_directional_side": _LEVEL_SIDE[orig_lvl],
                            "corrected_directional_side": corr_side,
                            "correction_reason": text(rev.get("correction_reason"), "correction_reason", 300).strip(),
                        }
                    )

                corr_run_id = text(
                    correction_run_id or f"corr-{record_kind}-{root_row['run_id']}-v{next_seq}",
                    "correction_run_id",
                    120,
                ).strip()
                # Render zero-source addendum & run strict zh/en + no-stock-code guard BEFORE creating files
                addendum_md = _render_zero_source_addendum(
                    trade_date=trade_date,
                    chain_seq=next_seq,
                    public_summary_zh=clean_summary,
                    factual_corrections=factual_corrections,
                    sector_eval_revisions=clean_eval_revs,
                    taxonomy=tax,
                )
                guard_res = validate_v3_correction_addendum_markdown(
                    addendum_md,
                    dynamic_forbidden_tokens=[*dynamic_forbidden_tokens, corr_run_id, str(root_row["run_id"])],
                )
                if not guard_res["passed"]:
                    raise V3BriefGuardFailed(guard_res["diagnostics"])

                revision_id = f"rev-{digest([clean_root, clean_sup, corr_run_id, str(next_seq)])[:16]}"
                created_dir = _safe_correction_dir(out_root, record_kind, corr_run_id)
                addendum_path = created_dir / "addendum.md"
                addendum_sha = _exclusive_write_bytes(addendum_path, addendum_md.encode("utf-8"))

                corrected_eval_path_str: str | None = None
                corrected_eval_sha: str | None = None
                if clean_eval_revs:
                    corr_eval_obj = {
                        "schema_version": 1,
                        "evaluation_table": "corrected_separate_eval",
                        "revision_id": revision_id,
                        "root_id": clean_root,
                        "supersedes_revision_id": clean_sup,
                        "record_kind": record_kind,
                        "trade_date": trade_date,
                        "original_eval_sha256": str(root_row["eval_sha256"]),
                        "sector_eval_deltas": clean_eval_revs,
                        "issued_at_utc": now_utc,
                    }
                    corr_eval_path = created_dir / "corrected_eval.json"
                    corrected_eval_sha = _exclusive_write_bytes(
                        corr_eval_path,
                        (json.dumps(corr_eval_obj, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8"),
                    )
                    corrected_eval_path_str = str(corr_eval_path)

                manifest_obj = {
                    "schema_version": 1,
                    "revision_id": revision_id,
                    "root_id": clean_root,
                    "supersedes_revision_id": clean_sup,
                    "chain_seq": next_seq,
                    "record_kind": record_kind,
                    "trade_date": trade_date,
                    "correction_run_id": corr_run_id,
                    "original_brief_sha256": str(root_row["brief_sha256"]),
                    "original_eval_sha256": str(root_row["eval_sha256"]),
                    "addendum_path": str(addendum_path),
                    "addendum_sha256": addendum_sha,
                    "corrected_eval_path": corrected_eval_path_str,
                    "corrected_eval_sha256": corrected_eval_sha,
                    "skipped_reminder_ack": True,
                    "reminder_acks_written": 0,
                    "issued_at_utc": now_utc,
                }
                _exclusive_write_bytes(
                    created_dir / "correction_manifest.json",
                    (json.dumps(manifest_obj, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8"),
                )

                ledger.db.execute(
                    """
                    INSERT INTO v3_correction_revisions (
                        revision_id, root_id, record_kind, trade_date, chain_seq,
                        supersedes_revision_id, correction_run_id, correction_dir,
                        addendum_path, addendum_sha256, corrected_eval_path, corrected_eval_sha256,
                        public_summary_zh, skipped_reminder_ack, reminder_acks_written, issued_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 0, ?)
                    """,
                    (
                        revision_id,
                        clean_root,
                        record_kind,
                        trade_date,
                        next_seq,
                        clean_sup,
                        corr_run_id,
                        str(created_dir),
                        str(addendum_path),
                        addendum_sha,
                        corrected_eval_path_str,
                        corrected_eval_sha,
                        clean_summary,
                        now_utc,
                    ),
                )
                for rev in clean_eval_revs:
                    ledger.db.execute(
                        """
                        INSERT INTO v3_correction_eval_deltas (
                            revision_id, root_id, record_kind, trade_date, sector_code,
                            original_final_level, corrected_final_level,
                            original_directional_side, corrected_directional_side,
                            correction_reason, recorded_at_utc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            revision_id,
                            clean_root,
                            record_kind,
                            trade_date,
                            rev["sector_code"],
                            rev["original_final_level"],
                            rev["corrected_final_level"],
                            rev["original_directional_side"],
                            rev["corrected_directional_side"],
                            rev["correction_reason"],
                            now_utc,
                        ),
                    )
                ledger._assert_capacity()
                ledger.db.execute("COMMIT")
                return {
                    "status": "ISSUED",
                    **manifest_obj,
                    "public_summary_zh": clean_summary,
                    "sector_eval_deltas": clean_eval_revs,
                }
            except Exception:
                if ledger.db.in_transaction:
                    ledger.db.execute("ROLLBACK")
                # Clean up uncommitted separate correction dir if failure occurred before COMMIT
                if created_dir is not None and created_dir.exists():
                    for child in sorted(created_dir.glob("*"), reverse=True):
                        try:
                            child.unlink()
                        except OSError:
                            pass
                    try:
                        created_dir.rmdir()
                    except OSError:
                        pass
                raise


def verify_v3_correction_chain(
    *,
    ledger_path: str | Path,
    root_id: str,
) -> dict[str, Any]:
    """Verify byte-level immutability and strict linear supersedes chain from root to current leaf."""
    with V3CorrectionLedger.open_readonly(ledger_path) as ledger:
        root_row = ledger.db.execute(
            "SELECT * FROM v3_brief_roots WHERE root_id = ?",
            (root_id,),
        ).fetchone()
        if root_row is None:
            raise Invalid(f"brief_root_not_found:{root_id}")
        _verify_file_sha(root_row["brief_path"], root_row["brief_sha256"], "original_brief")
        _verify_file_sha(root_row["eval_path"], root_row["eval_sha256"], "original_eval")

        revs = ledger.db.execute(
            "SELECT * FROM v3_correction_revisions WHERE root_id = ? ORDER BY chain_seq ASC",
            (root_id,),
        ).fetchall()
        expected_prev = str(root_row["root_id"])
        chain: list[dict[str, Any]] = []
        for idx, r in enumerate(revs, start=1):
            if int(r["chain_seq"]) != idx or str(r["supersedes_revision_id"]) != expected_prev:
                raise Invalid(f"broken_supersedes_chain:{r['revision_id']}")
            if str(r["record_kind"]) != str(root_row["record_kind"]):
                raise Invalid(f"cross_record_kind_chain_violation:{r['revision_id']}")
            if int(r["skipped_reminder_ack"]) != 1 or int(r["reminder_acks_written"]) != 0:
                raise Invalid(f"correction_ack_invariant_violated:{r['revision_id']}")
            _verify_file_sha(r["addendum_path"], r["addendum_sha256"], "addendum")
            if r["corrected_eval_path"] is not None:
                _verify_file_sha(r["corrected_eval_path"], r["corrected_eval_sha256"], "corrected_eval")
            expected_prev = str(r["revision_id"])
            chain.append(dict(r))

    return {
        "verified": True,
        "root_id": str(root_row["root_id"]),
        "record_kind": str(root_row["record_kind"]),
        "leaf_revision_id": expected_prev,
        "correction_count": len(chain),
        "revisions": chain,
    }


def query_recent_corrections_as_of(
    *,
    ledger_path: str | Path,
    as_of_utc: str,
    record_kind: str = "formal",
    limit: int = 5,
) -> list[dict[str, Any]]:
    """Return PIT-bounded zero-source public summaries strictly isolated by record_kind for Block 7."""
    if record_kind not in ALLOWED_RECORD_KINDS:
        raise Invalid(f"invalid_record_kind:{record_kind}")
    p = external_path(ledger_path)
    if not p.is_file():
        return []
    cutoff = normalize_utc_key(as_of_utc)
    with V3CorrectionLedger.open_readonly(p) as ledger:
        rows = ledger.db.execute(
            """
            SELECT trade_date, chain_seq, public_summary_zh, issued_at_utc
            FROM v3_correction_revisions
            WHERE record_kind = ? AND issued_at_utc <= ?
            ORDER BY issued_at_utc DESC, chain_seq DESC
            LIMIT ?
            """,
            (record_kind, cutoff, int(limit)),
        ).fetchall()
    return [
        {
            "record_kind": record_kind,
            "trade_date": str(r["trade_date"]),
            "chain_seq": int(r["chain_seq"]),
            "public_summary_zh": str(r["public_summary_zh"]),
            "issued_at_utc": str(r["issued_at_utc"]),
        }
        for r in rows
    ]


def query_correction_eval_separation(
    *,
    ledger_path: str | Path,
    root_id: str,
) -> dict[str, Any]:
    """Return strictly separated original eval snapshot vs corrected eval deltas for audit/eval consumers."""
    with V3CorrectionLedger.open_readonly(ledger_path) as ledger:
        root_row = ledger.db.execute(
            "SELECT * FROM v3_brief_roots WHERE root_id = ?",
            (root_id,),
        ).fetchone()
        if root_row is None:
            raise Invalid(f"brief_root_not_found:{root_id}")
        orig_eval = json.loads(
            _verify_file_sha(root_row["eval_path"], root_row["eval_sha256"], "original_eval").decode("utf-8")
        )
        deltas = [
            dict(r)
            for r in ledger.db.execute(
                """
                SELECT * FROM v3_correction_eval_deltas
                WHERE root_id = ?
                ORDER BY delta_id ASC
                """,
                (root_id,),
            ).fetchall()
        ]
    return {
        "root_id": str(root_row["root_id"]),
        "record_kind": str(root_row["record_kind"]),
        "original_eval_sha256": str(root_row["eval_sha256"]),
        "original_sector_rows_31": orig_eval.get("sector_rows_31", []),
        "corrected_eval_deltas": deltas,
    }


__all__ = [
    "APPLICATION_ID",
    "SCHEMA_VERSION",
    "V3CorrectionLedger",
    "issue_v3_correction",
    "query_correction_eval_separation",
    "query_recent_corrections_as_of",
    "register_v3_brief",
    "verify_v3_correction_chain",
]
