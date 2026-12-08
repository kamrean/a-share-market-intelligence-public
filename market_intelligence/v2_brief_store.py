"""Atomic external artifact staging, S2 single-transaction commit, and committed-only lookup for Stage 5."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import tempfile
from typing import Any, Callable, Mapping

from .models import Invalid, text
from .store import CHECKOUT, external_path
from .v2_brief import build_stage5_projection, render_stage5_brief
from .v2_brief_guard import scan_brief_text, validate_brief_markdown
from .v2_contracts import V2Contract, V2Taxonomy, load_v2_contract, load_v2_taxonomy
from .v2_event_store import (
    ReminderConflictError,
    TradingCalendar,
    V2EventStore,
    _verify_existing_db as _verify_existing_event_db,
)
from .v2_stage3_snapshot import DEFAULT_LOOKBACK_DAYS, MacroSeriesInput


class BriefGuardFailed(Invalid):
    """Raised when zero-source or V2 safety final checks fail (never echoes raw leaks)."""

    def __init__(self, diagnostics: list[dict[str, str]]):
        self.diagnostics = list(diagnostics)
        summary = ",".join(f"{d['block']}:{d['rule_code']}" for d in self.diagnostics[:8])
        super().__init__(f"brief_zero_source_guard_failed:{summary}")


def _validate_external_dir(path_arg: str | Path) -> Path:
    path = Path(path_arg)
    if not path.is_absolute():
        raise Invalid("absolute external output directory required")
    for part in (path, *path.parents):
        if part.is_symlink() or part.is_junction():
            raise Invalid("linked output directory forbidden")
    resolved = path.resolve()
    if resolved == CHECKOUT or CHECKOUT in resolved.parents:
        raise Invalid("stage5 artifacts must be outside checkout")
    if any((parent / ".git").exists() for parent in resolved.parents):
        raise Invalid("stage5 artifacts must be outside every Git checkout")
    if path.exists() and not path.is_dir():
        raise Invalid("output_dir must be a directory")
    path.mkdir(parents=True, exist_ok=True)
    return path.resolve()


def _safe_run_dir(output_root: Path, run_id: str) -> Path:
    clean_run_id = text(run_id, "run_id", 120)
    runs_root = output_root / "runs"
    _validate_external_dir(runs_root)
    slug = re.sub(r"[^A-Za-z0-9._-]+", "_", clean_run_id).strip("._-") or "run"
    slug = slug[:40]
    suffix = hashlib.sha256(clean_run_id.encode("utf-8")).hexdigest()[:12]
    run_dir = runs_root / f"{slug}_{suffix}"
    _validate_external_dir(run_dir)
    if run_dir.resolve().parent != runs_root.resolve():
        raise Invalid("invalid run artifact directory")
    return run_dir


def _atomic_write_bytes(dest_path: Path, payload: bytes) -> str:
    """Atomically write bytes with fsync, os.replace, and post-write SHA-256 verification."""
    checked = external_path(dest_path)
    checked.parent.mkdir(parents=True, exist_ok=True)
    expected_sha = hashlib.sha256(payload).hexdigest()
    fd, tmp_name = tempfile.mkstemp(prefix=".s5_", suffix=".tmp", dir=str(checked.parent))
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, checked)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
    readback_sha = hashlib.sha256(checked.read_bytes()).hexdigest()
    if readback_sha != expected_sha:
        raise Invalid("stage5_artifact_hash_mismatch_after_write")
    return expected_sha


def _scan_raw_brief_fields(
    projection: Mapping[str, Any],
    rendered: Mapping[str, Any],
) -> list[dict[str, str]]:
    """Field-level pre-screening before full assembled Markdown inspection (P0-3)."""
    s4: dict[str, Any] = projection["stage4_report"]
    forbidden = rendered["forbidden_tokens"]
    diags: list[dict[str, str]] = []

    for ev in s4["approved_today_events"]:
        for fname in ("headline", "impact_summary"):
            diags.extend(
                scan_brief_text(
                    str(ev[fname]),
                    block_name=f"block_2_today_events.{fname}",
                    dynamic_forbidden_tokens=forbidden,
                    run_v2_safety_guard=True,
                )
            )
    for card in s4["approved_cards"]:
        for fname in (
            "thesis",
            "trigger_condition",
            "invalidation_condition",
            "risk_note",
            "counterargument",
            "risk_reason",
        ):
            diags.extend(
                scan_brief_text(
                    str(card[fname]),
                    block_name=f"block_4_top3_signals.{fname}",
                    dynamic_forbidden_tokens=forbidden,
                    run_v2_safety_guard=True,
                )
            )
    return diags


def _verify_file_sha(path_str: str, expected_sha: str, label: str) -> bytes:
    p = external_path(path_str)
    if not p.is_file():
        raise Invalid(f"committed_{label}_missing:{p}")
    raw = p.read_bytes()
    actual = hashlib.sha256(raw).hexdigest()
    if actual != expected_sha:
        raise Invalid(f"committed_{label}_hash_mismatch")
    return raw


def publish_stage5_brief(
    *,
    stage4_report: dict[str, Any] | str | Path,
    market_db_path: str | Path,
    event_db_path: str | Path,
    calendar: TradingCalendar | str | Path,
    output_dir: str | Path,
    lookback_days: int = DEFAULT_LOOKBACK_DAYS,
    macro_json_path: str | Path | None = None,
    macro_series: tuple[MacroSeriesInput, ...] = (),
    event_annotations_path: str | Path | None = None,
    event_annotations: list[dict[str, str]] | None = None,
    contract: V2Contract | None = None,
    taxonomy: V2Taxonomy | None = None,
    fault_hook: Callable[[str], None] | None = None,
) -> dict[str, Any]:
    """Render, guard, atomically stage artifacts, and commit Stage 5 publication in S2."""
    con = contract if contract is not None else load_v2_contract()
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    out_root = _validate_external_dir(output_dir)

    projection = build_stage5_projection(
        stage4_report=stage4_report,
        market_db_path=market_db_path,
        event_db_path=event_db_path,
        calendar=calendar,
        lookback_days=lookback_days,
        macro_json_path=macro_json_path,
        macro_series=macro_series,
        event_annotations_path=event_annotations_path,
        event_annotations=event_annotations,
        contract=con,
        taxonomy=tax,
    )

    run_id = projection["run_id"]
    with V2EventStore(event_db_path, contract=con) as event_store:
        existing = event_store.get_brief_publication(run_id)
        if existing is not None:
            matches = (
                existing["trade_date"] == projection["trade_date"]
                and existing["as_of_utc"] == projection["as_of_utc"]
                and existing["taxonomy_version"] == projection["taxonomy_version"]
                and existing["contract_version"] == projection["contract_version"]
                and existing["execution_mode"] == projection["execution_mode"]
                and existing["input_fingerprint"] == projection["s5_input_fingerprint"]
                and existing["stage4_fingerprint"] == projection["stage4_fingerprint"]
            )
            if not matches:
                raise Invalid("run_id_conflict_payload_mismatch")
            _verify_file_sha(existing["markdown_path"], existing["markdown_sha256"], "markdown")
            _verify_file_sha(existing["private_json_path"], existing["private_json_sha256"], "private_json")
            return {
                "status": "IDEMPOTENT_REPLAY",
                "committed": False,
                **existing,
            }

        run_dir = _safe_run_dir(out_root, run_id)
        md_path = run_dir / "brief.md"
        ledger_path = run_dir / "private_ledger.json"
        eval_path = run_dir / "eval.json"

        excluded_reminders: set[str] = set()
        due_pool_size = len(projection["snapshot"].due_reminders_as_of.get("due_reminders", ()))
        max_attempts = max(2, due_pool_size + 2)

        for attempt in range(max_attempts):
            rendered = render_stage5_brief(
                projection,
                excluded_reminder_ids=excluded_reminders,
                contract=con,
                taxonomy=tax,
            )

            raw_diags = _scan_raw_brief_fields(projection, rendered)
            guard_res = validate_brief_markdown(
                rendered["markdown_text"],
                sections=rendered["sections"],
                dynamic_forbidden_tokens=rendered["forbidden_tokens"],
            )
            combined_diags = raw_diags + [
                d for d in guard_res["diagnostics"] if d not in raw_diags
            ]
            if combined_diags:
                raise BriefGuardFailed(combined_diags)

            md_bytes = rendered["markdown_text"].encode("utf-8")
            md_sha = _atomic_write_bytes(md_path, md_bytes)
            if attempt == 0 and fault_hook is not None:
                fault_hook("after_first_file_write")

            ledger_payload = dict(rendered["private_ledger"])
            ledger_bytes = (
                json.dumps(ledger_payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
            ).encode("utf-8")
            ledger_sha = _atomic_write_bytes(ledger_path, ledger_bytes)

            eval_payload = dict(rendered["eval_skeleton"])
            eval_payload["artifacts"] = {
                "markdown_sha256": md_sha,
                "private_json_sha256": ledger_sha,
            }
            eval_bytes = (
                json.dumps(eval_payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
            ).encode("utf-8")
            eval_sha = _atomic_write_bytes(eval_path, eval_bytes)

            if attempt == 0 and fault_hook is not None:
                fault_hook("before_db_commit")

            db_hook = fault_hook if attempt == 0 else None
            try:
                commit_res = event_store.commit_brief_publication(
                    run_id=run_id,
                    trade_date=projection["trade_date"],
                    as_of_utc=projection["as_of_utc"],
                    taxonomy_version=projection["taxonomy_version"],
                    contract_version=projection["contract_version"],
                    execution_mode=projection["execution_mode"],
                    input_fingerprint=projection["s5_input_fingerprint"],
                    stage4_fingerprint=projection["stage4_fingerprint"],
                    markdown_sha256=md_sha,
                    private_json_sha256=ledger_sha,
                    eval_json_sha256=eval_sha,
                    markdown_path=str(md_path),
                    private_json_path=str(ledger_path),
                    eval_json_path=str(eval_path),
                    markdown_snapshot=rendered["markdown_text"],
                    reminders_to_ack=rendered["reminders_to_ack"],
                    referenced_event_ids=rendered["referenced_event_ids"],
                    fault_hook=db_hook,
                )
                return {
                    "status": commit_res["status"],
                    "committed": commit_res["committed"],
                    **commit_res["publication"],
                }
            except ReminderConflictError as exc:
                if not exc.conflicting_event_ids:
                    raise
                excluded_reminders.update(exc.conflicting_event_ids)
                continue

        raise Invalid("stage5_reminder_conflict_retry_exhausted")


def _open_readonly_event_store(event_db_path: str | Path, *, contract: V2Contract) -> V2EventStore:
    resolved = external_path(event_db_path)
    ver = _verify_existing_event_db(resolved)
    if ver == 0:
        raise Invalid(f"readonly_event_store_missing:{resolved}")
    conn = sqlite3.connect(resolved.as_uri() + "?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    store_obj = object.__new__(V2EventStore)
    store_obj.path = resolved
    store_obj.contract = contract
    store_obj.cooldown_days = int(contract.events_and_archive["cooldown_calendar_days"])
    store_obj.max_awaiting_trading_days = int(
        contract.events_and_archive["awaiting_verification_max_trading_days"]
    )
    store_obj.db = conn
    return store_obj


def list_published_runs(
    event_db_path: str | Path,
    *,
    trade_date: str | None = None,
    contract: V2Contract | None = None,
) -> list[dict[str, Any]]:
    """Read-only list of committed Stage 5 publications (never sees uncommitted staging files)."""
    con = contract if contract is not None else load_v2_contract()
    ro_store = _open_readonly_event_store(event_db_path, contract=con)
    try:
        try:
            return ro_store.list_brief_publications(trade_date=trade_date)
        except sqlite3.OperationalError:
            return []
    finally:
        ro_store.close()


def lookup_published_run(
    *,
    event_db_path: str | Path,
    run_id: str,
    sector_code: str | None = None,
    event_id: str | None = None,
    verify_files: bool = True,
    contract: V2Contract | None = None,
) -> dict[str, Any] | None:
    """Read-only 100% provenance lookup by run_id (optionally filtered by sector_code or event_id)."""
    clean_run_id = text(run_id, "run_id", 120)
    con = contract if contract is not None else load_v2_contract()
    ro_store = _open_readonly_event_store(event_db_path, contract=con)
    try:
        try:
            pub = ro_store.get_brief_publication(clean_run_id)
        except sqlite3.OperationalError:
            return None
        if pub is None:
            return None

        if verify_files:
            _verify_file_sha(pub["markdown_path"], pub["markdown_sha256"], "markdown")
            ledger_raw = _verify_file_sha(pub["private_json_path"], pub["private_json_sha256"], "private_json")
        else:
            ledger_raw = external_path(pub["private_json_path"]).read_bytes()
        ledger = json.loads(ledger_raw.decode("utf-8"))

        out: dict[str, Any] = {
            **pub,
            "private_ledger": ledger,
        }
        if sector_code is not None:
            clean_sc = text(sector_code, "sector_code", 64)
            s3_adj = next(
                (a for a in ledger["stage4_audit"]["s3_sector_adjudications"] if a["sector_code"] == clean_sc),
                None,
            )
            b4_item = next(
                (c for c in ledger["block_provenance"]["block_4_top3_signals"] if c["sector_code"] == clean_sc),
                None,
            )
            trace_item = next(
                (t for t in ledger["stage4_audit"].get("adjudication_trace", []) if t.get("sector_code") == clean_sc),
                None,
            )
            withdrawn_item = next(
                (w for w in ledger["stage4_audit"].get("withdrawn_cards", []) if w.get("sector_code") == clean_sc),
                None,
            )
            out["sector_provenance"] = {
                "sector_code": clean_sc,
                "block4_card": b4_item,
                "s3_adjudication": s3_adj,
                "adjudication_trace": trace_item,
                "withdrawn_record": withdrawn_item,
            }

        if event_id is not None:
            clean_eid = text(event_id, "event_id", 80)
            b2_match = next(
                (item for item in ledger["block_provenance"]["block_2_today_events"] if item["event_id"] == clean_eid),
                None,
            )
            b5_match = next(
                (item for item in ledger["block_provenance"]["block_5_upcoming_events"] if item["event_id"] == clean_eid),
                None,
            )
            ev_map_entry = ledger["stage4_audit"].get("event_id_map", {}).get(clean_eid)
            archive_records = ro_store.lookup_archive(event_id=clean_eid)
            db_ev_rows = [
                dict(r)
                for r in ro_store.db.execute(
                    """
                    SELECT evidence_id, source_id, source_license, locator, title,
                           raw_time_span, source_timezone, published_at, received_at
                    FROM v2_event_evidence
                    WHERE event_id = ?
                    ORDER BY link_id ASC
                    """,
                    (clean_eid,),
                ).fetchall()
            ]
            out["event_provenance"] = {
                "event_id": clean_eid,
                "block2_entry": b2_match,
                "block5_entry": b5_match,
                "event_id_map_entry": ev_map_entry,
                "db_evidence_records": db_ev_rows,
                "cold_archive_records": archive_records,
            }

        return out
    finally:
        ro_store.close()
