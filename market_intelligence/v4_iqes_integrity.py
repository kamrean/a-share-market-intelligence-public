"""IQES V1.0 filesystem isolation, symlink/junction protection & cryptographic append-only seal chain."""

from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
import shutil
import sqlite3
import stat
import tempfile
from typing import Any, Mapping, Sequence

from .models import Invalid
from .v3_transport import default_v3_data_dir, normalize_utc_key
from .v4_iqes_types import SealEntry, canonical_json_bytes, loads_strict_json, sha256_canonical_json
from .v4_snapshot import external_v4_dir, v4_paths

GENESIS_SEAL_HASH = "0" * 64


def _is_symlink_or_junction(p: Path) -> bool:
    """Detect POSIX symlinks AND Windows NTFS directory junctions / reparse points safely."""
    try:
        if p.is_symlink():
            return True
        st = os.lstat(p)
        if stat.S_ISLNK(st.st_mode):
            return True
        file_attrs = getattr(st, "st_file_attributes", 0) or 0
        reparse_flag = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x0400)
        if file_attrs & reparse_flag:
            return True
    except OSError:
        return False
    return False


def assert_no_symlink_or_junction_ancestors(target: Path, *, stop_at: Path | None = None) -> None:
    """Fail closed if `target` or any ancestor up to `stop_at` is a symlink or Windows NTFS junction."""
    cur = target
    stop_res = stop_at.resolve() if stop_at is not None else None
    visited: set[Path] = set()
    while cur not in visited:
        visited.add(cur)
        if cur.exists() or cur.is_symlink():
            if _is_symlink_or_junction(cur):
                raise Invalid(f"iqes_symlink_or_junction_forbidden:{cur}")
        if stop_res is not None:
            try:
                if cur.resolve() == stop_res:
                    break
            except OSError:
                pass
        if cur.parent == cur:
            break
        cur = cur.parent


@dataclass(frozen=True, slots=True)
class IQESPaths:
    v4_root: Path
    iqes_root: Path
    db_path: Path
    lock_path: Path
    corpus_dir: Path
    corpus_regression_dir: Path
    corpus_dev_dir: Path
    corpus_holdout_dir: Path
    corpus_prospective_dir: Path
    manifests_dir: Path
    evidence_dir: Path
    judge_packets_dir: Path
    judge_receipts_dir: Path
    replay_dir: Path
    adjudications_dir: Path
    reports_dir: Path
    seals_dir: Path


def iqes_paths(
    v4_data_dir: str | Path | None = None,
    *,
    v3_data_dir: str | Path | None = None,
    iqes_data_dir: str | Path | None = None,
) -> IQESPaths:
    """Resolve strictly isolated `v4/iqes/` directory tree, rejecting symlinks/junctions & V1/V2/V3/V4 overlaps."""
    vp = v4_paths(v4_data_dir, v3_data_dir=v3_data_dir)
    if iqes_data_dir is None:
        raw_root = vp.root / "iqes"
        assert_no_symlink_or_junction_ancestors(raw_root, stop_at=vp.root)
        root = raw_root.resolve()
        try:
            root.relative_to(vp.root.resolve())
        except ValueError:
            raise Invalid("iqes_root_escaped_v4_root") from None
    else:
        raw_root = Path(iqes_data_dir)
        assert_no_symlink_or_junction_ancestors(raw_root)
        forbidden_v3 = (v3_data_dir,) if v3_data_dir is not None else ()
        root = external_v4_dir(raw_root, forbidden_roots=forbidden_v3)
        # Reject any overlap with mutable V4 runs/benchmark/budget or V3 root
        forbidden_dirs: list[Path] = [
            vp.runs_dir,
            vp.benchmark_dir,
            vp.budget_dir,
            default_v3_data_dir(),
        ]
        if v3_data_dir is not None:
            forbidden_dirs.append(Path(v3_data_dir))
        for forbidden in forbidden_dirs:
            f_res = forbidden.resolve()
            if root == f_res or f_res in root.parents or root in f_res.parents:
                raise Invalid(f"iqes_root_overlaps_forbidden_dir:{forbidden}")
        if root == vp.root.resolve():
            raise Invalid("iqes_root_cannot_equal_v4_root")

    if root.exists() and not root.is_dir():
        raise Invalid("iqes_root_must_be_directory")

    corpus_dir = root / "corpus"
    return IQESPaths(
        v4_root=vp.root.resolve(),
        iqes_root=root,
        db_path=root / "iqes.sqlite3",
        lock_path=root / ".iqes.lock",
        corpus_dir=corpus_dir,
        corpus_regression_dir=corpus_dir / "regression",
        corpus_dev_dir=corpus_dir / "dev",
        corpus_holdout_dir=corpus_dir / "holdout",
        corpus_prospective_dir=corpus_dir / "prospective",
        manifests_dir=root / "manifests",
        evidence_dir=root / "evidence",
        judge_packets_dir=root / "judge_packets",
        judge_receipts_dir=root / "judge_receipts",
        replay_dir=root / "replay",
        adjudications_dir=root / "adjudications",
        reports_dir=root / "reports",
        seals_dir=root / "seals",
    )


def ensure_iqes_layout(paths: IQESPaths) -> None:
    """Create isolated IQES subdirectories strictly under `paths.iqes_root` (never touches V1/V2/V3/V4 source dirs)."""
    assert_no_symlink_or_junction_ancestors(paths.iqes_root, stop_at=paths.v4_root if paths.v4_root in paths.iqes_root.parents else None)
    for d in (
        paths.iqes_root,
        paths.corpus_dir,
        paths.corpus_regression_dir,
        paths.corpus_dev_dir,
        paths.corpus_holdout_dir,
        paths.corpus_prospective_dir,
        paths.manifests_dir,
        paths.evidence_dir,
        paths.judge_packets_dir,
        paths.judge_receipts_dir,
        paths.replay_dir,
        paths.adjudications_dir,
        paths.reports_dir,
        paths.seals_dir,
    ):
        d.mkdir(parents=True, exist_ok=True)
        if _is_symlink_or_junction(d):
            raise Invalid(f"iqes_symlink_detected_after_mkdir:{d}")


def _sqlite_triplet_stat_sig(db_path: Path, wal_path: Path, shm_path: Path) -> tuple[Any, ...]:
    sig: list[Any] = []
    for p in (db_path, wal_path, shm_path):
        try:
            st = os.lstat(p)
            sig.append((True, st.st_size, st.st_mtime_ns, st.st_ino, st.st_nlink))
        except FileNotFoundError:
            sig.append((False, 0, 0, 0, 0))
    return tuple(sig)


def assert_safe_sqlite_file_targets(
    allowed_root: Path,
    db_path: Path,
    lock_path: Path | None = None,
) -> None:
    """P1-01: Verify DB file, WAL/SHM/journal sidecars & lock file are regular non-symlink, single-link files inside `allowed_root`."""
    assert_no_symlink_or_junction_ancestors(allowed_root)
    root_res = allowed_root.resolve()
    targets: list[Path] = [
        db_path,
        Path(str(db_path) + "-wal"),
        Path(str(db_path) + "-shm"),
        Path(str(db_path) + "-journal"),
    ]
    if lock_path is not None:
        targets.append(lock_path)
    for target in targets:
        if target.exists() or target.is_symlink():
            if _is_symlink_or_junction(target):
                raise Invalid(f"iqes_sqlite_target_symlink_or_junction_forbidden:{target}")
            try:
                st = os.lstat(target)
            except OSError as exc:
                raise Invalid(f"iqes_sqlite_target_lstat_failed:{target}") from exc
            if not stat.S_ISREG(st.st_mode):
                raise Invalid(f"iqes_sqlite_target_not_regular_file:{target}")
            if st.st_nlink > 1:
                raise Invalid(f"iqes_sqlite_target_hardlink_forbidden:{target}:nlink={st.st_nlink}")
            try:
                target.resolve().relative_to(root_res)
            except ValueError:
                raise Invalid(f"iqes_sqlite_target_escaped_allowed_root:{target}") from None


def open_sqlite_zero_sidecar_readonly(
    db_path: Path,
    *,
    allowed_root: Path,
    max_snapshot_retries: int = 3,
) -> tuple[sqlite3.Connection, Path | None]:
    """P1-02: Open SQLite strictly read-only with GUARANTEED zero writes/sidecars & snapshot-consistency verification.

    - If neither `-wal` nor `-shm` exists and source triplet remains stable across open: opens `mode=ro&immutable=1`.
    - If `-wal` or `-shm` exists (or source mutates during direct open): copies DB + present sidecars into an isolated
      temp dir and verifies source triplet stat signature `(exists, size, mtime_ns, ino, nlink)` is identical before and
      after copy (retrying up to `max_snapshot_retries`, failing closed if concurrent checkpoint/mutation persists).
    """
    assert_safe_sqlite_file_targets(allowed_root, db_path)
    if not db_path.is_file():
        raise Invalid(f"iqes_readonly_db_missing:{db_path}")

    wal_path = Path(str(db_path) + "-wal")
    shm_path = Path(str(db_path) + "-shm")

    if not wal_path.exists() and not shm_path.exists():
        sig_before = _sqlite_triplet_stat_sig(db_path, wal_path, shm_path)
        uri = f"{db_path.resolve().as_uri()}?mode=ro&immutable=1"
        conn = sqlite3.connect(uri, uri=True)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only = ON;")
        conn.execute("SELECT 1 FROM sqlite_master LIMIT 1;").fetchone()
        sig_after = _sqlite_triplet_stat_sig(db_path, wal_path, shm_path)
        if sig_before == sig_after and not wal_path.exists() and not shm_path.exists():
            return conn, None
        conn.close()

    for _ in range(max(1, int(max_snapshot_retries))):
        assert_safe_sqlite_file_targets(allowed_root, db_path)
        sig_before = _sqlite_triplet_stat_sig(db_path, wal_path, shm_path)
        tmp_dir = Path(tempfile.mkdtemp(prefix="iqes_ro_wal_snap_"))
        try:
            snap_db = tmp_dir / db_path.name
            shutil.copyfile(db_path, snap_db)
            if sig_before[1][0]:
                shutil.copyfile(wal_path, Path(str(snap_db) + "-wal"))
            if sig_before[2][0]:
                shutil.copyfile(shm_path, Path(str(snap_db) + "-shm"))
            sig_after = _sqlite_triplet_stat_sig(db_path, wal_path, shm_path)
            if sig_before != sig_after:
                shutil.rmtree(tmp_dir, ignore_errors=True)
                continue
            conn = sqlite3.connect(str(snap_db))
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA query_only = ON;")
            conn.execute("SELECT 1 FROM sqlite_master LIMIT 1;").fetchone()
            return conn, tmp_dir
        except FileNotFoundError:
            shutil.rmtree(tmp_dir, ignore_errors=True)
            continue
        except Exception:
            shutil.rmtree(tmp_dir, ignore_errors=True)
            raise
    raise Invalid(f"iqes_readonly_wal_snapshot_concurrent_mutation_unstable:{db_path}")


def compute_seal_hash(
    *,
    schema_version: int,
    sequence_no: int,
    prev_seal_hash: str,
    input_digest: str,
    output_digest: str,
    actor: str,
    created_at_utc: str,
    supersedes_seal_hash: str | None = None,
    target_table: str = "",
    target_pk: str = "",
) -> str:
    """Exact formula H_i = SHA256(CanonicalJSON([v, i, H_{i-1}, inDig, outDig, actor, ts, table, pk, supersedes]))."""
    if type(schema_version) is not int or schema_version < 1:
        raise Invalid("iqes_seal_invalid_schema_version")
    if type(sequence_no) is not int or sequence_no < 1:
        raise Invalid("iqes_seal_invalid_sequence_no")
    if type(prev_seal_hash) is not str or len(prev_seal_hash) != 64:
        raise Invalid("iqes_seal_invalid_prev_hash")
    if type(input_digest) is not str or len(input_digest) != 64:
        raise Invalid("iqes_seal_invalid_input_digest")
    if type(output_digest) is not str or len(output_digest) != 64:
        raise Invalid("iqes_seal_invalid_output_digest")
    if type(actor) is not str or not actor.strip():
        raise Invalid("iqes_seal_invalid_actor")
    if type(target_table) is not str or type(target_pk) is not str:
        raise Invalid("iqes_seal_invalid_target_binding")
    if bool(target_table) != bool(target_pk):
        raise Invalid("iqes_seal_partial_target_binding_forbidden")
    ts = normalize_utc_key(created_at_utc)
    if supersedes_seal_hash is not None and (type(supersedes_seal_hash) is not str or len(supersedes_seal_hash) != 64):
        raise Invalid("iqes_seal_invalid_supersedes_hash")

    payload: list[Any] = [
        schema_version,
        sequence_no,
        prev_seal_hash,
        input_digest,
        output_digest,
        actor,
        ts,
        target_table,
        target_pk,
    ]
    if supersedes_seal_hash is not None:
        payload.append(supersedes_seal_hash)
    return sha256_canonical_json(payload)


def verify_seal_chain(
    entries: Sequence[SealEntry | Mapping[str, Any]],
    *,
    genesis_hash: str = GENESIS_SEAL_HASH,
) -> dict[str, Any]:
    """Verify full append-only seal chain: genesis anchor, contiguous 1..N sequencing, exact hashes & non-fork supersedes."""
    expected_prev = genesis_hash
    seen_hashes: set[str] = set()
    superseded_targets: set[str] = set()
    seen_business_targets: set[tuple[str, str]] = set()
    last_ts: str | None = None

    for idx, item in enumerate(entries, 1):
        if isinstance(item, SealEntry):
            seq = item.sequence_no
            sv = item.schema_version
            prev_h = item.prev_seal_hash
            in_d = item.input_digest
            out_d = item.output_digest
            actor = item.actor
            ts = normalize_utc_key(item.created_at_utc)
            sh = item.seal_hash
            sup = item.supersedes_seal_hash
            t_tbl = item.target_table
            t_pk = item.target_pk
        elif isinstance(item, Mapping):
            seq = item["sequence_no"]
            sv = item["schema_version"]
            prev_h = str(item["prev_seal_hash"])
            in_d = str(item["input_digest"])
            out_d = str(item["output_digest"])
            actor = str(item["actor"])
            ts = normalize_utc_key(str(item["created_at_utc"]))
            sh = str(item["seal_hash"])
            sup = item.get("supersedes_seal_hash")
            t_tbl = str(item.get("target_table") or "")
            t_pk = str(item.get("target_pk") or "")
        else:
            raise Invalid(f"iqes_seal_entry_invalid_type:{idx}")

        if seq != idx:
            raise Invalid(f"iqes_seal_sequence_gap:expected={idx}:got={seq}")
        if prev_h != expected_prev:
            raise Invalid(f"iqes_seal_prev_hash_mismatch:seq={seq}")
        if last_ts is not None and ts < last_ts:
            raise Invalid(f"iqes_seal_non_monotonic_timestamp:seq={seq}:{ts}<{last_ts}")
        if t_tbl:
            bkey = (t_tbl, t_pk)
            if bkey in seen_business_targets:
                raise Invalid(f"iqes_seal_duplicate_business_target:seq={seq}:{t_tbl}:{t_pk}")
            seen_business_targets.add(bkey)
        if sup is not None:
            if sup not in seen_hashes:
                raise Invalid(f"iqes_seal_supersedes_unknown_target:seq={seq}:{sup}")
            if sup in superseded_targets:
                raise Invalid(f"iqes_seal_supersedes_fork_detected:seq={seq}:{sup}")
            superseded_targets.add(sup)

        recomputed = compute_seal_hash(
            schema_version=sv,
            sequence_no=seq,
            prev_seal_hash=prev_h,
            input_digest=in_d,
            output_digest=out_d,
            actor=actor,
            created_at_utc=ts,
            supersedes_seal_hash=sup,
            target_table=t_tbl,
            target_pk=t_pk,
        )
        if recomputed != sh:
            raise Invalid(f"iqes_seal_hash_tampered:seq={seq}")
        seen_hashes.add(sh)
        expected_prev = sh
        last_ts = ts

    return {
        "verified": True,
        "count": len(entries),
        "head_sequence_no": len(entries),
        "head_seal_hash": expected_prev,
    }


def export_trusted_root_checkpoint(
    entries: Sequence[SealEntry | Mapping[str, Any]],
    checkpoint_path: str | Path,
    *,
    contract_fingerprint: str,
    exported_at_utc: str,
) -> dict[str, Any]:
    """Export an external trusted root checkpoint JSON to detect full-DB history rewrites."""
    chain = verify_seal_chain(entries)
    cp = Path(checkpoint_path)
    assert_no_symlink_or_junction_ancestors(cp)
    body = {
        "schema_version": 1,
        "contract_fingerprint": contract_fingerprint,
        "exported_at_utc": normalize_utc_key(exported_at_utc),
        "head_sequence_no": chain["head_sequence_no"],
        "head_seal_hash": chain["head_seal_hash"],
    }
    body["checkpoint_digest"] = sha256_canonical_json(body)
    cp.parent.mkdir(parents=True, exist_ok=True)
    raw = canonical_json_bytes(body) + b"\n"
    if cp.exists():
        if cp.read_bytes() != raw:
            raise Invalid(f"iqes_trusted_checkpoint_immutable_conflict:{cp}")
        return body
    cp.write_bytes(raw)
    return body


def verify_against_trusted_root_checkpoint(
    entries: Sequence[SealEntry | Mapping[str, Any]],
    checkpoint_path: str | Path,
) -> dict[str, Any]:
    """Verify current seal chain extends (and never rewrites/truncates) an external trusted root checkpoint."""
    chain = verify_seal_chain(entries)
    cp = Path(checkpoint_path)
    if not cp.is_file():
        raise Invalid(f"iqes_trusted_checkpoint_missing:{cp}")
    obj = loads_strict_json(cp.read_bytes())
    if not isinstance(obj, dict) or "checkpoint_digest" not in obj:
        raise Invalid("iqes_trusted_checkpoint_malformed")
    claimed_d = str(obj["checkpoint_digest"])
    body = {k: v for k, v in obj.items() if k != "checkpoint_digest"}
    if sha256_canonical_json(body) != claimed_d:
        raise Invalid("iqes_trusted_checkpoint_digest_tampered")

    cp_seq = int(obj["head_sequence_no"])
    cp_hash = str(obj["head_seal_hash"])
    if cp_seq == 0:
        if cp_hash != GENESIS_SEAL_HASH:
            raise Invalid("iqes_trusted_checkpoint_invalid_genesis")
        return {"verified": True, "checkpoint_sequence_no": 0, "current_sequence_no": chain["head_sequence_no"]}

    if len(entries) < cp_seq:
        raise Invalid(f"iqes_seal_chain_truncated_below_checkpoint:cur={len(entries)}<cp={cp_seq}")
    target = entries[cp_seq - 1]
    actual_hash = target.seal_hash if isinstance(target, SealEntry) else str(target["seal_hash"])
    if actual_hash != cp_hash:
        raise Invalid(f"iqes_seal_chain_rewritten_at_checkpoint:seq={cp_seq}")
    return {
        "verified": True,
        "checkpoint_sequence_no": cp_seq,
        "current_sequence_no": chain["head_sequence_no"],
        "head_seal_hash": chain["head_seal_hash"],
    }
