"""V2 Stage 6 unified post-close daily runner, immutable-snapshot T+1/3/5 evaluator, and closeout summary."""

from __future__ import annotations

import argparse
from contextlib import closing
from decimal import Decimal, ROUND_HALF_UP
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
from typing import Any, Callable, Mapping, Sequence

from . import daily_live
from .gemini_brief import DEFAULT_MAX_CALLS_PER_DAY
from .models import Invalid, digest, instant, stamp, text, utc_now
from .store import external_path
from .v2_brief_store import BriefGuardFailed, lookup_published_run, list_published_runs, publish_stage5_brief
from .v2_contracts import V2Contract, V2Taxonomy, load_v2_contract, load_v2_taxonomy
from .v2_event_ingest import load_events_json_file, load_from_v1_news_store
from .v2_event_store import TradingCalendar, V2EventStore
from .v2_market_ingest import decimal_to_str, load_market_file
from .v2_market_store import V2MarketStore, _verify_existing_db as _verify_existing_market_db
from .v2_outbound import V2OutboundPolicy
from .v2_review import run_stage4_pipeline
from .v2_review_cli import _load_fixture_transport
from .v2_stage3_snapshot import DEFAULT_LOOKBACK_DAYS, MacroSeriesInput

_ZERO = Decimal("0")
_ONE = Decimal("1")
_HORIZONS = (1, 3, 5)
_ALLOWED_SIGNOFF_VERDICTS = frozenset({"approved", "rejected"})
_ALLOWED_OUTCOME_STATUSES = frozenset({"pending", "available", "unavailable"})


def current_thresholds_sha256(contract: V2Contract | None = None) -> str:
    """Return canonical SHA-256 fingerprint of frozen V2 formula thresholds."""
    con = contract if contract is not None else load_v2_contract()
    return digest(dict(con.thresholds))


def _verify_active_thresholds_pin(expected_thresholds_sha256: str | None, contract: V2Contract) -> str:
    active_sha = current_thresholds_sha256(contract)
    if expected_thresholds_sha256 is not None and expected_thresholds_sha256 != active_sha:
        raise Invalid(f"frozen_thresholds_sha256_mismatch:active:{active_sha}!={expected_thresholds_sha256}")
    return active_sha


def _fmt_ratio(val: Decimal) -> str:
    if not val.is_finite():
        raise Invalid("nonfinite_eval_return")
    norm = val.normalize()
    exp = norm.as_tuple().exponent
    if isinstance(exp, int) and exp < -10:
        norm = norm.quantize(Decimal("0.0000000001"), rounding=ROUND_HALF_UP)
    res = decimal_to_str(norm)
    assert res is not None
    return res


def _atomic_write_json(dest_path: Path, payload: Mapping[str, Any]) -> str:
    checked = external_path(dest_path)
    checked.parent.mkdir(parents=True, exist_ok=True)
    raw_bytes = (json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode("utf-8")
    expected_sha = hashlib.sha256(raw_bytes).hexdigest()
    fd, tmp_name = tempfile.mkstemp(prefix=".s6_", suffix=".tmp", dir=str(checked.parent))
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(raw_bytes)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, checked)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
    readback_sha = hashlib.sha256(checked.read_bytes()).hexdigest()
    if readback_sha != expected_sha:
        raise Invalid("stage6_outcome_hash_mismatch_after_write")
    return expected_sha


def _verify_file_bytes_sha(path_arg: str, expected_sha: str, label: str) -> bytes:
    p = external_path(path_arg)
    if not p.is_file():
        raise Invalid(f"eval_snapshot_tampered:missing_{label}:{p}")
    raw = p.read_bytes()
    actual = hashlib.sha256(raw).hexdigest()
    if actual != expected_sha:
        raise Invalid(f"eval_snapshot_tampered:{label}_sha256_mismatch")
    return raw


def _verify_committed_eval_snapshot(
    pub: Mapping[str, Any],
    *,
    expected_thresholds_sha256: str | None = None,
) -> dict[str, Any]:
    """Verify S5 brief, ledger, and immutable eval.json SHA-256 against committed S2 publication row."""
    _verify_file_bytes_sha(str(pub["markdown_path"]), str(pub["markdown_sha256"]), "markdown")
    _verify_file_bytes_sha(str(pub["private_json_path"]), str(pub["private_json_sha256"]), "private_json")
    eval_raw = _verify_file_bytes_sha(str(pub["eval_json_path"]), str(pub["eval_json_sha256"]), "eval_json")
    try:
        eval_doc = json.loads(eval_raw.decode("utf-8"))
    except Exception as exc:
        raise Invalid("eval_snapshot_tampered:invalid_eval_json") from exc
    if not isinstance(eval_doc, dict) or eval_doc.get("run_id") != pub["run_id"]:
        raise Invalid("eval_snapshot_tampered:run_id_mismatch")
    if eval_doc.get("trade_date") != pub["trade_date"]:
        raise Invalid("eval_snapshot_tampered:trade_date_mismatch")
    artifacts = eval_doc.get("artifacts") or {}
    if (
        artifacts.get("markdown_sha256") != pub["markdown_sha256"]
        or artifacts.get("private_json_sha256") != pub["private_json_sha256"]
    ):
        raise Invalid("eval_snapshot_tampered:artifact_digest_mismatch")
    if expected_thresholds_sha256 is not None and eval_doc.get("thresholds_sha256") != expected_thresholds_sha256:
        raise Invalid(
            f"frozen_thresholds_sha256_mismatch:{pub['run_id']}:{eval_doc.get('thresholds_sha256')}!={expected_thresholds_sha256}"
        )
    return eval_doc


def _companion_outcomes_path(eval_json_path: str | Path) -> Path:
    return external_path(eval_json_path).parent / "eval_outcomes.json"


def _default_outcomes_doc(pub: Mapping[str, Any], eval_doc: Mapping[str, Any]) -> dict[str, Any]:
    cards_map: dict[str, Any] = {}
    for card in eval_doc.get("cards", []):
        card_key = str(card["card_key"])
        cards_map[card_key] = {
            "card_key": card_key,
            "sector_code": card["sector_code"],
            "name_zh": card["name_zh"],
            "final_level": card["final_level"],
            "directional_side": card["directional_side"],
            "anchor_trade_date": card["anchor_trade_date"],
            "anchor_sector_close": card.get("anchor_sector_close"),
            "anchor_benchmark_close": card.get("anchor_benchmark_close"),
            "horizons": {
                f"T+{h['horizon']}": {
                    "horizon": int(h["horizon"]),
                    "target_trade_date": h.get("target_trade_date"),
                    "status": "pending",
                    "reason": "not_matured" if h.get("target_trade_date") else None,
                    "sector_return": None,
                    "benchmark_return": None,
                    "excess_return": None,
                    "directional_hit": None,
                    "target_sector_close": None,
                    "target_benchmark_close": None,
                    "missing_history": [],
                    "recorded_at": None,
                }
                for h in card.get("horizons", [])
            },
        }
    return {
        "schema_version": 1,
        "run_id": pub["run_id"],
        "trade_date": pub["trade_date"],
        "execution_mode": pub["execution_mode"],
        "transport_mode": eval_doc.get("transport_mode"),
        "taxonomy_version": pub["taxonomy_version"],
        "thresholds_sha256": eval_doc["thresholds_sha256"],
        "eval_json_sha256": pub["eval_json_sha256"],
        "markdown_sha256": pub["markdown_sha256"],
        "human_signoff": {
            "status": "pending",
            "verdict": None,
            "reviewer": None,
            "signed_at": None,
            "notes": None,
            "card_reviews": {},
        },
        "card_outcomes": cards_map,
        "updated_at": None,
    }


def _validate_outcomes_doc_contents(
    pub: Mapping[str, Any],
    eval_doc: Mapping[str, Any],
    loaded: Mapping[str, Any],
) -> None:
    hs = loaded["human_signoff"]
    hs_status = hs.get("status", "pending")
    if hs_status == "pending":
        pass
    elif hs_status in _ALLOWED_SIGNOFF_VERDICTS:
        reviewer_val = str(hs.get("reviewer") or "").strip()
        signed_at_val = hs.get("signed_at")
        if hs.get("verdict") != hs_status or not reviewer_val or not isinstance(signed_at_val, str) or not signed_at_val.strip():
            raise Invalid(f"eval_outcomes_invalid_signoff:{pub['run_id']}")
        instant(signed_at_val)
    else:
        raise Invalid(f"eval_outcomes_invalid_signoff:{pub['run_id']}")

    cards_by_key = {str(c["card_key"]): c for c in eval_doc.get("cards", [])}
    for ckey, c_entry in loaded["card_outcomes"].items():
        if not isinstance(c_entry, dict) or not isinstance(c_entry.get("horizons"), dict):
            raise Invalid(f"eval_outcomes_invalid_card:{pub['run_id']}:{ckey}")
        card_meta = cards_by_key.get(ckey) or {}
        side = str(card_meta.get("directional_side") or c_entry.get("directional_side") or "")
        for skey, slot in c_entry["horizons"].items():
            if not isinstance(slot, dict) or slot.get("status") not in _ALLOWED_OUTCOME_STATUSES:
                raise Invalid(f"eval_outcomes_invalid_slot:{pub['run_id']}:{ckey}:{skey}")
            if slot.get("status") == "available":
                tgt_td = slot.get("target_trade_date")
                if not isinstance(tgt_td, str) or not tgt_td.strip():
                    raise Invalid(f"eval_outcomes_invalid_available:{pub['run_id']}:{ckey}:{skey}")
                try:
                    sec_dec = Decimal(str(slot["sector_return"]))
                    bench_dec = Decimal(str(slot["benchmark_return"]))
                    ex_dec = Decimal(str(slot["excess_return"]))
                except Exception as exc:
                    raise Invalid(f"eval_outcomes_invalid_available:{pub['run_id']}:{ckey}:{skey}") from exc
                if not (sec_dec.is_finite() and bench_dec.is_finite() and ex_dec.is_finite()):
                    raise Invalid(f"eval_outcomes_invalid_available:{pub['run_id']}:{ckey}:{skey}")
                if side in ("buy", "sell"):
                    expected_hit = _objective_directional_hit(side, ex_dec)
                    if not isinstance(slot.get("directional_hit"), bool) or slot.get("directional_hit") != expected_hit:
                        raise Invalid(f"eval_outcomes_invalid_available:{pub['run_id']}:{ckey}:{skey}")


def _load_or_init_outcomes_doc(pub: Mapping[str, Any], eval_doc: Mapping[str, Any]) -> tuple[Path, dict[str, Any], bool]:
    out_path = _companion_outcomes_path(pub["eval_json_path"])
    if not out_path.exists():
        return out_path, _default_outcomes_doc(pub, eval_doc), True
    checked = external_path(out_path)
    try:
        loaded = json.loads(checked.read_bytes().decode("utf-8"))
    except Exception as exc:
        raise Invalid(f"eval_outcomes_corrupt:{pub['run_id']}") from exc
    if (
        not isinstance(loaded, dict)
        or loaded.get("schema_version") != 1
        or not isinstance(loaded.get("card_outcomes"), dict)
        or not isinstance(loaded.get("human_signoff"), dict)
    ):
        raise Invalid(f"eval_outcomes_invalid:{pub['run_id']}")
    for k, expected in (
        ("run_id", pub["run_id"]),
        ("trade_date", pub["trade_date"]),
        ("thresholds_sha256", eval_doc["thresholds_sha256"]),
        ("eval_json_sha256", pub["eval_json_sha256"]),
        ("markdown_sha256", pub["markdown_sha256"]),
    ):
        if loaded.get(k) != expected:
            raise Invalid(f"eval_outcomes_binding_mismatch:{pub['run_id']}:{k}")
    _validate_outcomes_doc_contents(pub, eval_doc, loaded)
    return checked, loaded, False


def _open_readonly_market_store(market_db_path: str | Path, taxonomy: V2Taxonomy) -> V2MarketStore:
    m_resolved = external_path(market_db_path)
    if not _verify_existing_market_db(m_resolved):
        raise Invalid(f"readonly_market_store_missing:{m_resolved}")
    conn = sqlite3.connect(m_resolved.as_uri() + "?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    m_store = object.__new__(V2MarketStore)
    m_store.path = m_resolved
    m_store.taxonomy = taxonomy
    m_store.db = conn
    return m_store


def _objective_directional_hit(directional_side: str, excess_return: Decimal) -> bool | None:
    if directional_side == "buy":
        return bool(excess_return > _ZERO)
    if directional_side == "sell":
        return bool(excess_return < _ZERO)
    return None


def _positive_decimal_or_none(raw: Any) -> Decimal | None:
    if raw is None:
        return None
    try:
        dec = Decimal(str(raw))
    except Exception:
        return None
    if not dec.is_finite() or dec <= _ZERO:
        return None
    return dec


def _evaluate_horizon_slot(
    *,
    existing_slot: dict[str, Any],
    card_key: str,
    horizon: int,
    frozen_target_date: str | None,
    anchor_trade_date: str,
    anchor_sec: Decimal | None,
    anchor_bench: Decimal | None,
    sector_code: str,
    directional_side: str,
    taxonomy_version: str,
    as_of_trade_date: str,
    sorted_trading_days: list[str],
    market_store: V2MarketStore,
    snap_cache: dict[str, dict[str, Any] | None],
    now_iso: str,
) -> tuple[dict[str, Any], bool, str]:
    """Compute/update a single T+h slot cleanly without rolling forward or overwriting filled results."""
    future_days = [d for d in sorted_trading_days if d > anchor_trade_date]
    computed_target = future_days[horizon - 1] if len(future_days) >= horizon else None
    pinned_target = frozen_target_date if frozen_target_date is not None else existing_slot.get("target_trade_date")
    if pinned_target is not None:
        if computed_target != pinned_target:
            raise Invalid(
                f"backfill_calendar_target_mismatch:{card_key}:T+{horizon}:{pinned_target}!={computed_target}"
            )
        target_date: str | None = str(pinned_target)
    else:
        target_date = computed_target

    if target_date is None:
        if existing_slot["status"] == "available":
            raise Invalid(f"eval_outcome_conflict_existing_value:{card_key}:T+{horizon}")
        if (
            existing_slot.get("status") == "unavailable"
            and existing_slot.get("target_trade_date") is None
            and existing_slot.get("reason") == "insufficient_calendar_coverage"
        ):
            return existing_slot, False, "unavailable"
        updated = dict(existing_slot)
        updated["target_trade_date"] = None
        updated["status"] = "unavailable"
        updated["reason"] = "insufficient_calendar_coverage"
        updated["recorded_at"] = now_iso
        return updated, updated != existing_slot, "unavailable"

    if target_date > as_of_trade_date:
        if existing_slot["status"] == "available":
            return existing_slot, False, "available_idempotent_skip"
        updated = dict(existing_slot)
        updated["target_trade_date"] = target_date
        updated["status"] = "pending"
        updated["reason"] = "not_matured"
        return updated, updated != existing_slot, "pending"

    # Matured target date <= as_of_trade_date
    miss_reason: str | None = None
    target_sec: Decimal | None = None
    target_bench: Decimal | None = None

    if anchor_sec is None or anchor_bench is None:
        miss_reason = "missing_anchor_close"
    else:
        if target_date not in snap_cache:
            snap_cache[target_date] = market_store.get_daily_snapshot(target_date)
        snap = snap_cache[target_date]
        if snap is None:
            miss_reason = "missing_target_market_day"
        elif snap["batch"]["taxonomy_version"] != taxonomy_version:
            miss_reason = "taxonomy_version_mismatch"
        else:
            bench_row = next(
                (b for b in snap["benchmarks"] if b["symbol"] == "000001.SH"),
                None,
            )
            target_bench = _positive_decimal_or_none(bench_row["close"] if bench_row else None)
            if target_bench is None:
                miss_reason = "missing_target_benchmark_close"
            else:
                sec_row = next(
                    (s for s in snap["sectors"] if s["sector_code"] == sector_code),
                    None,
                )
                if sec_row is None or not sec_row.get("is_valid_for_coverage"):
                    miss_reason = "missing_target_sector_close"
                else:
                    target_sec = _positive_decimal_or_none(sec_row.get("close"))
                    if target_sec is None:
                        miss_reason = "missing_target_sector_close"

    if miss_reason is not None:
        if existing_slot["status"] == "available":
            raise Invalid(f"eval_outcome_conflict_existing_value:{card_key}:T+{horizon}")
        history = list(existing_slot.get("missing_history") or [])
        entry = {"observed_as_of": as_of_trade_date, "reason": miss_reason}
        if (
            existing_slot.get("status") == "unavailable"
            and existing_slot.get("target_trade_date") == target_date
            and existing_slot.get("reason") == miss_reason
            and entry in history
        ):
            return existing_slot, False, "unavailable"
        if entry not in history:
            history.append(entry)
        updated = dict(existing_slot)
        updated["target_trade_date"] = target_date
        updated["status"] = "unavailable"
        updated["reason"] = miss_reason
        updated["missing_history"] = history
        updated["recorded_at"] = now_iso
        return updated, updated != existing_slot, "unavailable"

    assert anchor_sec is not None and anchor_bench is not None
    assert target_sec is not None and target_bench is not None

    sec_ret = (target_sec / anchor_sec) - _ONE
    bench_ret = (target_bench / anchor_bench) - _ONE
    excess_ret = sec_ret - bench_ret
    sec_ret_s = _fmt_ratio(sec_ret)
    bench_ret_s = _fmt_ratio(bench_ret)
    excess_ret_s = _fmt_ratio(excess_ret)
    hit = _objective_directional_hit(directional_side, excess_ret)

    if existing_slot["status"] == "available":
        same = (
            existing_slot.get("target_trade_date") == target_date
            and existing_slot.get("sector_return") == sec_ret_s
            and existing_slot.get("benchmark_return") == bench_ret_s
            and existing_slot.get("excess_return") == excess_ret_s
            and existing_slot.get("directional_hit") == hit
            and existing_slot.get("target_sector_close") == decimal_to_str(target_sec)
            and existing_slot.get("target_benchmark_close") == decimal_to_str(target_bench)
        )
        if not same:
            raise Invalid(f"eval_outcome_conflict_existing_value:{card_key}:T+{horizon}")
        return existing_slot, False, "available_idempotent_skip"

    updated = {
        "horizon": horizon,
        "target_trade_date": target_date,
        "status": "available",
        "reason": None,
        "sector_return": sec_ret_s,
        "benchmark_return": bench_ret_s,
        "excess_return": excess_ret_s,
        "directional_hit": hit,
        "target_sector_close": decimal_to_str(target_sec),
        "target_benchmark_close": decimal_to_str(target_bench),
        "missing_history": list(existing_slot.get("missing_history") or []),
        "recorded_at": now_iso,
    }
    return updated, True, "filled"


def backfill_eval_outcomes(
    *,
    event_db_path: str | Path,
    market_db_path: str | Path,
    calendar: TradingCalendar | str | Path,
    as_of_trade_date: str,
    expected_thresholds_sha256: str | None = None,
    run_ids: Sequence[str] | None = None,
    contract: V2Contract | None = None,
    taxonomy: V2Taxonomy | None = None,
    clock=None,
) -> dict[str, Any]:
    """Backfill matured T+1/T+3/T+5 sector & benchmark outcomes into companion eval_outcomes.json files."""
    con = contract if contract is not None else load_v2_contract()
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    cal = calendar if isinstance(calendar, TradingCalendar) else TradingCalendar.from_json(calendar)
    if not cal.covers_date(as_of_trade_date):
        raise Invalid(f"calendar_does_not_cover_as_of_trade_date:{as_of_trade_date}")
    active_thresholds_sha = _verify_active_thresholds_pin(expected_thresholds_sha256, con)

    sorted_days = sorted(cal.trading_days)
    now_iso = stamp((clock or utc_now)())
    pubs = list_published_runs(event_db_path, contract=con)
    filter_ids = set(run_ids) if run_ids is not None else None

    m_store = _open_readonly_market_store(market_db_path, tax)
    snap_cache: dict[str, dict[str, Any] | None] = {}
    summary = {
        "as_of_trade_date": as_of_trade_date,
        "runs_scanned": 0,
        "outcomes_files_written": 0,
        "horizons_filled": 0,
        "horizons_unavailable": 0,
        "horizons_pending": 0,
        "horizons_idempotent_skipped": 0,
        "run_details": [],
    }
    try:
        for pub in pubs:
            if filter_ids is not None and pub["run_id"] not in filter_ids:
                continue
            eval_doc = _verify_committed_eval_snapshot(
                pub,
                expected_thresholds_sha256=active_thresholds_sha if expected_thresholds_sha256 is not None else None,
            )
            out_path, out_doc, is_new = _load_or_init_outcomes_doc(pub, eval_doc)
            changed = is_new
            summary["runs_scanned"] += 1

            for card in eval_doc.get("cards", []):
                ckey = str(card["card_key"])
                c_entry = out_doc["card_outcomes"].get(ckey)
                if c_entry is None:
                    c_entry = {
                        "card_key": ckey,
                        "sector_code": card["sector_code"],
                        "name_zh": card["name_zh"],
                        "final_level": card["final_level"],
                        "directional_side": card["directional_side"],
                        "anchor_trade_date": card["anchor_trade_date"],
                        "anchor_sector_close": card.get("anchor_sector_close"),
                        "anchor_benchmark_close": card.get("anchor_benchmark_close"),
                        "horizons": {},
                    }
                    out_doc["card_outcomes"][ckey] = c_entry
                    changed = True

                anchor_sec = _positive_decimal_or_none(card.get("anchor_sector_close"))
                anchor_bench = _positive_decimal_or_none(card.get("anchor_benchmark_close"))
                frozen_targets = {int(item["horizon"]): item.get("target_trade_date") for item in card.get("horizons", [])}
                for h in _HORIZONS:
                    slot_key = f"T+{h}"
                    existing_slot = c_entry["horizons"].get(
                        slot_key,
                        {
                            "horizon": h,
                            "target_trade_date": None,
                            "status": "pending",
                            "reason": "not_matured",
                            "sector_return": None,
                            "benchmark_return": None,
                            "excess_return": None,
                            "directional_hit": None,
                            "target_sector_close": None,
                            "target_benchmark_close": None,
                            "missing_history": [],
                            "recorded_at": None,
                        },
                    )
                    new_slot, slot_changed, tag = _evaluate_horizon_slot(
                        existing_slot=existing_slot,
                        card_key=ckey,
                        horizon=h,
                        frozen_target_date=frozen_targets.get(h),
                        anchor_trade_date=str(card["anchor_trade_date"]),
                        anchor_sec=anchor_sec,
                        anchor_bench=anchor_bench,
                        sector_code=str(card["sector_code"]),
                        directional_side=str(card["directional_side"]),
                        taxonomy_version=str(pub["taxonomy_version"]),
                        as_of_trade_date=as_of_trade_date,
                        sorted_trading_days=sorted_days,
                        market_store=m_store,
                        snap_cache=snap_cache,
                        now_iso=now_iso,
                    )
                    c_entry["horizons"][slot_key] = new_slot
                    if slot_changed:
                        changed = True
                    if tag == "filled":
                        summary["horizons_filled"] += 1
                    elif tag == "unavailable":
                        summary["horizons_unavailable"] += 1
                    elif tag == "pending":
                        summary["horizons_pending"] += 1
                    elif tag == "available_idempotent_skip":
                        summary["horizons_idempotent_skipped"] += 1

            if changed:
                out_doc["updated_at"] = now_iso
                _atomic_write_json(out_path, out_doc)
                summary["outcomes_files_written"] += 1
            summary["run_details"].append(
                {
                    "run_id": pub["run_id"],
                    "trade_date": pub["trade_date"],
                    "outcomes_path": str(out_path),
                    "written": changed,
                }
            )
    finally:
        m_store.close()
    return summary


def record_human_signoff(
    *,
    event_db_path: str | Path,
    run_id: str,
    verdict: str,
    reviewer: str,
    notes: str = "",
    card_reviews: Mapping[str, Mapping[str, str]] | None = None,
    signed_at: str | None = None,
    expected_thresholds_sha256: str | None = None,
    contract: V2Contract | None = None,
) -> dict[str, Any]:
    """Record explicit operator sign-off into companion eval_outcomes.json leaving S5 eval.json intact."""
    clean_run_id = text(run_id, "run_id", 120)
    if verdict not in _ALLOWED_SIGNOFF_VERDICTS:
        raise Invalid(f"invalid_signoff_verdict:{verdict}")
    clean_reviewer = text(reviewer, "reviewer", 80).strip()
    if not clean_reviewer:
        raise Invalid("empty_signoff_reviewer")
    clean_notes = text(notes, "signoff_notes", 500) if (notes is not None and notes.strip()) else ""
    clean_signed_at = stamp(instant(signed_at)) if signed_at is not None else stamp(utc_now())

    con = contract if contract is not None else load_v2_contract()
    active_sha = _verify_active_thresholds_pin(expected_thresholds_sha256, con)
    pub = lookup_published_run(event_db_path=event_db_path, run_id=clean_run_id, verify_files=True, contract=con)
    if pub is None:
        raise Invalid(f"unknown_published_run_id:{clean_run_id}")

    eval_doc = _verify_committed_eval_snapshot(
        pub,
        expected_thresholds_sha256=active_sha if expected_thresholds_sha256 is not None else None,
    )
    out_path, out_doc, _ = _load_or_init_outcomes_doc(pub, eval_doc)

    cleaned_card_reviews: dict[str, dict[str, str]] = {}
    valid_card_keys = {str(c["card_key"]) for c in eval_doc.get("cards", [])}
    valid_sectors = {str(c["sector_code"]) for c in eval_doc.get("cards", [])}
    if card_reviews:
        for k, val in card_reviews.items():
            if k not in valid_card_keys and k not in valid_sectors:
                raise Invalid(f"unknown_card_for_signoff:{k}")
            c_verdict = val.get("verdict")
            if c_verdict not in _ALLOWED_SIGNOFF_VERDICTS:
                raise Invalid(f"invalid_card_signoff_verdict:{k}:{c_verdict}")
            raw_c_note = str(val.get("note", ""))
            c_note = text(raw_c_note, "card_signoff_note", 300) if raw_c_note.strip() else ""
            cleaned_card_reviews[str(k)] = {"verdict": str(c_verdict), "note": c_note}

    out_doc["human_signoff"] = {
        "status": verdict,
        "verdict": verdict,
        "reviewer": clean_reviewer,
        "signed_at": clean_signed_at,
        "notes": clean_notes,
        "card_reviews": cleaned_card_reviews,
    }
    out_doc["updated_at"] = clean_signed_at
    sha = _atomic_write_json(out_path, out_doc)
    return {
        "status": "SIGNED",
        "run_id": clean_run_id,
        "verdict": verdict,
        "reviewer": clean_reviewer,
        "signed_at": clean_signed_at,
        "outcomes_path": str(out_path),
        "outcomes_sha256": sha,
    }


def _consecutive_trading_streaks(
    valid_dates: set[str],
    sorted_trading_days: list[str],
) -> tuple[int, int, list[str]]:
    if not valid_dates:
        return 0, 0, []
    first_d = min(valid_dates)
    last_d = max(valid_dates)
    span_days = [d for d in sorted_trading_days if first_d <= d <= last_d]
    if not span_days:
        return 0, 0, []
    gaps: list[str] = []
    max_streak = 0
    curr_streak = 0
    for d in span_days:
        if d in valid_dates:
            curr_streak += 1
            if curr_streak > max_streak:
                max_streak = curr_streak
        else:
            gaps.append(d)
            curr_streak = 0
    return max_streak, curr_streak, gaps


def _init_horizon_stats_map() -> dict[str, dict[str, Any]]:
    return {
        f"T+{h}": {
            "total_cards": 0,
            "eligible_directional_denominator": 0,
            "directional_hits": 0,
            "directional_misses": 0,
            "hit_rate": None,
            "l3_observe_excluded": 0,
            "pending": 0,
            "unavailable": 0,
        }
        for h in _HORIZONS
    }


def _record_horizon_stat(hs: dict[str, Any], status: str, side: str, hit: Any) -> None:
    hs["total_cards"] += 1
    if status == "pending":
        hs["pending"] += 1
    elif status == "unavailable":
        hs["unavailable"] += 1
    elif side in ("buy", "sell"):
        hs["eligible_directional_denominator"] += 1
        if hit is True:
            hs["directional_hits"] += 1
        elif hit is False:
            hs["directional_misses"] += 1
    else:
        hs["l3_observe_excluded"] += 1


def _finalize_horizon_rates(stats_map: dict[str, dict[str, Any]]) -> None:
    for hs in stats_map.values():
        denom = hs["eligible_directional_denominator"]
        if denom > 0:
            hs["hit_rate"] = str(
                (Decimal(hs["directional_hits"]) / Decimal(denom)).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)
            )


def summarize_stage6_readiness(
    *,
    event_db_path: str | Path,
    calendar: TradingCalendar | str | Path,
    expected_thresholds_sha256: str | None = None,
    required_consecutive_live_days: int = 3,
    contract: V2Contract | None = None,
) -> dict[str, Any]:
    """Summarize offline vs live V2 runs, horizon denominators, sign-offs, and closeout readiness."""
    if required_consecutive_live_days < 1:
        raise Invalid("required_consecutive_live_days_must_be_positive")
    con = contract if contract is not None else load_v2_contract()
    cal = calendar if isinstance(calendar, TradingCalendar) else TradingCalendar.from_json(calendar)
    frozen_sha = _verify_active_thresholds_pin(expected_thresholds_sha256, con)
    sorted_days = sorted(cal.trading_days)
    pubs = list_published_runs(event_db_path, contract=con)

    horizon_stats = _init_horizon_stats_map()
    live_horizon_stats = _init_horizon_stats_map()

    total_runs = len(pubs)
    live_runs = 0
    offline_or_local_runs = 0
    zero_card_runs = 0
    degraded_observe_runs = 0
    signed_approved_runs = 0
    signed_rejected_runs = 0
    pending_signoff_runs = 0
    threshold_mismatch_runs: list[str] = []
    live_threshold_mismatch_runs: list[str] = []
    live_qualifying_dates: set[str] = set()
    live_runs_by_date: dict[str, list[tuple[dict[str, Any], dict[str, Any], dict[str, Any]]]] = {}

    for pub in pubs:
        eval_doc = _verify_committed_eval_snapshot(pub, expected_thresholds_sha256=None)
        _, out_doc, _ = _load_or_init_outcomes_doc(pub, eval_doc)

        is_live = (
            eval_doc.get("transport_mode") == "official_https"
            and pub["execution_mode"] != "local_observe_only"
        )
        if is_live:
            live_runs += 1
        else:
            offline_or_local_runs += 1

        if pub["execution_mode"] != "dual_llm_adjudicated":
            degraded_observe_runs += 1
        cards = eval_doc.get("cards", [])
        if not cards:
            zero_card_runs += 1

        signoff_status = (out_doc.get("human_signoff") or {}).get("status", "pending")
        if signoff_status == "approved":
            signed_approved_runs += 1
        elif signoff_status == "rejected":
            signed_rejected_runs += 1
        else:
            pending_signoff_runs += 1

        thresh_ok = eval_doc.get("thresholds_sha256") == frozen_sha
        if not thresh_ok:
            threshold_mismatch_runs.append(pub["run_id"])
            if is_live:
                live_threshold_mismatch_runs.append(pub["run_id"])
        elif is_live:
            td = pub["trade_date"]
            live_qualifying_dates.add(td)
            live_runs_by_date.setdefault(td, []).append((pub, eval_doc, out_doc))

        for card in cards:
            ckey = str(card["card_key"])
            c_out = (out_doc.get("card_outcomes") or {}).get(ckey) or {}
            side = str(card.get("directional_side") or "")
            horizons_map = c_out.get("horizons") or {}
            for h in _HORIZONS:
                skey = f"T+{h}"
                slot = horizons_map.get(skey) or {"status": "pending"}
                status = slot.get("status", "pending")
                if status not in _ALLOWED_OUTCOME_STATUSES:
                    raise Invalid(f"invalid_eval_outcome_status:{ckey}:{skey}:{status}")
                hit = slot.get("directional_hit")
                _record_horizon_stat(horizon_stats[skey], status, side, hit)
                if is_live and thresh_ok:
                    _record_horizon_stat(live_horizon_stats[skey], status, side, hit)

    _finalize_horizon_rates(horizon_stats)
    _finalize_horizon_rates(live_horizon_stats)

    max_streak, latest_streak, gaps = _consecutive_trading_streaks(live_qualifying_dates, sorted_days)

    qualifying_window_approved = False
    window_matured_t1_checked = 0
    window_approved_runs = 0
    window_zero_card_approved = 0
    if latest_streak >= required_consecutive_live_days and not live_threshold_mismatch_runs:
        window_dates = sorted(live_qualifying_dates)[-latest_streak:]
        qualifying_window_approved = True
        for td in window_dates:
            approved_on_td = [
                (p, ed, od)
                for p, ed, od in live_runs_by_date.get(td, [])
                if (od.get("human_signoff") or {}).get("status") == "approved"
            ]
            if not approved_on_td:
                qualifying_window_approved = False
                break
            for _, ed, od in approved_on_td:
                window_approved_runs += 1
                ed_cards = ed.get("cards", [])
                if not ed_cards:
                    window_zero_card_approved += 1
                for card in ed_cards:
                    ckey = str(card["card_key"])
                    t1_slot = ((od.get("card_outcomes") or {}).get(ckey) or {}).get("horizons", {}).get("T+1") or {}
                    if t1_slot.get("status") == "available":
                        window_matured_t1_checked += 1

    live_zero_or_checked = (window_matured_t1_checked > 0) or (
        qualifying_window_approved
        and window_approved_runs >= required_consecutive_live_days
        and window_zero_card_approved == window_approved_runs
    )
    v2_closeout_ready = bool(
        latest_streak >= required_consecutive_live_days
        and not live_threshold_mismatch_runs
        and qualifying_window_approved
        and live_zero_or_checked
    )

    return {
        "schema_version": 1,
        "expected_thresholds_sha256": frozen_sha,
        "required_consecutive_live_days": required_consecutive_live_days,
        "total_runs": total_runs,
        "live_runs": live_runs,
        "offline_or_local_runs": offline_or_local_runs,
        "zero_card_runs": zero_card_runs,
        "degraded_observe_runs": degraded_observe_runs,
        "signed_approved_runs": signed_approved_runs,
        "signed_rejected_runs": signed_rejected_runs,
        "pending_signoff_runs": pending_signoff_runs,
        "threshold_mismatch_runs": threshold_mismatch_runs,
        "live_threshold_mismatch_runs": live_threshold_mismatch_runs,
        "live_trade_dates": sorted(live_qualifying_dates),
        "max_consecutive_live_days": max_streak,
        "latest_consecutive_live_days": latest_streak,
        "window_gaps": gaps,
        "horizon_stats": horizon_stats,
        "live_horizon_stats": live_horizon_stats,
        "v2_closeout_ready": v2_closeout_ready,
    }


def run_daily_pipeline(
    *,
    market_db_path: str | Path,
    event_db_path: str | Path,
    calendar: TradingCalendar | str | Path,
    policy: str | Path | dict[str, Any] | V2OutboundPolicy,
    budget_db_path: str | Path,
    output_dir: str | Path,
    trade_date: str,
    as_of_utc: str,
    run_id: str,
    market_input_path: str | Path | None = None,
    market_input_format: str = "auto",
    events_json_path: str | Path | None = None,
    v1_news_db_path: str | Path | None = None,
    advance_lifecycle: bool = True,
    lookback_days: int = DEFAULT_LOOKBACK_DAYS,
    macro_json_path: str | Path | None = None,
    macro_series: tuple[MacroSeriesInput, ...] = (),
    event_annotations_path: str | Path | None = None,
    event_annotations: list[dict[str, str]] | None = None,
    sector_license_overrides: Mapping[tuple[str, str], str] | None = None,
    transport: Callable[[dict[str, Any]], tuple[int, Any, bytes]] | None = None,
    allow_network: bool = False,
    model: str | None = None,
    max_calls_per_day: int = DEFAULT_MAX_CALLS_PER_DAY,
    expected_thresholds_sha256: str | None = None,
    clock=None,
    contract: V2Contract | None = None,
    taxonomy: V2Taxonomy | None = None,
) -> dict[str, Any]:
    """Run unified post-close V2 pipeline: S1->S2->lifecycle->S3->S4->S5->T+1/3/5 backfill."""
    con = contract if contract is not None else load_v2_contract()
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    cal = calendar if isinstance(calendar, TradingCalendar) else TradingCalendar.from_json(calendar)
    if not cal.covers_date(trade_date):
        raise Invalid(f"calendar_does_not_cover_trade_date:{trade_date}")
    instant(as_of_utc)

    _verify_active_thresholds_pin(expected_thresholds_sha256, con)

    if allow_network:
        daily_live._check_live_environment()

    clean_run_id = text(run_id, "run_id", 120)
    existing_pub = None
    e_resolved = external_path(event_db_path)
    if e_resolved.exists() and e_resolved.stat().st_size > 0:
        existing_pub = lookup_published_run(
            event_db_path=event_db_path,
            run_id=clean_run_id,
            verify_files=True,
            contract=con,
        )
    if existing_pub is not None:
        if existing_pub["trade_date"] != trade_date:
            raise Invalid(f"run_id_trade_date_mismatch:{clean_run_id}:{existing_pub['trade_date']}!={trade_date}")
        _verify_committed_eval_snapshot(existing_pub, expected_thresholds_sha256=expected_thresholds_sha256)

    mkt_ingest_res: dict[str, Any] | None = None
    if market_input_path is not None:
        batch = load_market_file(
            market_input_path,
            input_format=market_input_format,
            taxonomy=tax,
        )
        with V2MarketStore(market_db_path, taxonomy=tax) as m_store:
            mkt_ingest_res = m_store.ingest_batch(batch)

    ev_ingest_res: dict[str, Any] | None = None
    lifecycle_res: dict[str, Any] | None = None
    if events_json_path is not None or v1_news_db_path is not None or advance_lifecycle:
        with V2EventStore(event_db_path, contract=con) as e_store:
            if events_json_path is not None:
                cands = load_events_json_file(events_json_path, run_id=f"{clean_run_id}-ev")
                ev_ingest_res = e_store.ingest_candidates(cands)
            elif v1_news_db_path is not None:
                cands = load_from_v1_news_store(v1_news_db_path, run_id=f"{clean_run_id}-v1ev")
                ev_ingest_res = e_store.ingest_candidates(cands)
            if advance_lifecycle:
                lifecycle_res = e_store.advance_lifecycle(trade_date, cal)

    s4_mode: str | None = None
    pub_res: dict[str, Any]
    if existing_pub is not None:
        s4_mode = existing_pub["execution_mode"]
        pub_res = {
            "status": "IDEMPOTENT_SKIPPED_ALREADY_COMMITTED",
            "committed": False,
            **{k: v for k, v in existing_pub.items() if k != "private_ledger"},
        }
    else:
        s4_report = run_stage4_pipeline(
            market_db_path=market_db_path,
            event_db_path=event_db_path,
            calendar=cal,
            policy=policy,
            budget_db_path=budget_db_path,
            trade_date=trade_date,
            as_of_utc=as_of_utc,
            run_id=clean_run_id,
            taxonomy_version=tax.taxonomy_version,
            lookback_days=lookback_days,
            macro_json_path=macro_json_path,
            macro_series=macro_series,
            event_annotations_path=event_annotations_path,
            event_annotations=event_annotations,
            sector_license_overrides=sector_license_overrides,
            transport=transport,
            allow_network=allow_network,
            model=model,
            max_calls_per_day=max_calls_per_day,
            clock=clock,
            contract=con,
            taxonomy=tax,
        )
        s4_mode = s4_report["execution_mode"]
        pub_res = publish_stage5_brief(
            stage4_report=s4_report,
            market_db_path=market_db_path,
            event_db_path=event_db_path,
            calendar=cal,
            output_dir=output_dir,
            lookback_days=lookback_days,
            macro_json_path=macro_json_path,
            macro_series=macro_series,
            event_annotations_path=event_annotations_path,
            event_annotations=event_annotations,
            contract=con,
            taxonomy=tax,
        )

    backfill_res = backfill_eval_outcomes(
        event_db_path=event_db_path,
        market_db_path=market_db_path,
        calendar=cal,
        as_of_trade_date=trade_date,
        expected_thresholds_sha256=expected_thresholds_sha256,
        contract=con,
        taxonomy=tax,
        clock=clock,
    )

    return {
        "schema_version": 1,
        "run_id": clean_run_id,
        "trade_date": trade_date,
        "as_of_utc": as_of_utc,
        "thresholds_sha256": current_thresholds_sha256(con),
        "market_ingest": mkt_ingest_res,
        "event_ingest": ev_ingest_res,
        "lifecycle": lifecycle_res,
        "stage4_execution_mode": s4_mode,
        "publication": pub_res,
        "backfill": backfill_res,
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="v2_daily",
        description="V2 Stage 6 post-close daily runner, T+1/3/5 backfill, operator signoff, and closeout summary.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    run_p = sub.add_parser("run", help="Execute complete S1->S5 daily brief run and backfill historical outcomes.")
    run_p.add_argument("--market-db", required=True)
    run_p.add_argument("--event-db", required=True)
    run_p.add_argument("--calendar", required=True)
    run_p.add_argument("--policy-json", required=True)
    run_p.add_argument("--budget-db", required=True)
    run_p.add_argument("--output-dir", required=True)
    run_p.add_argument("--trade-date", required=True)
    run_p.add_argument("--as-of-utc", required=True)
    run_p.add_argument("--run-id", required=True)
    run_p.add_argument("--market-input", default=None)
    run_p.add_argument("--market-format", default="auto", choices=("auto", "json", "csv"))
    run_p.add_argument("--events-json", default=None)
    run_p.add_argument("--v1-news-db", default=None)
    run_p.add_argument("--skip-lifecycle", action="store_true")
    run_p.add_argument("--macro-json", default=None)
    run_p.add_argument("--event-annotations", default=None)
    run_p.add_argument("--offline-fixture", default=None)
    run_p.add_argument("--allow-network", action="store_true")
    run_p.add_argument("--model", default=None)
    run_p.add_argument("--expected-thresholds-sha256", default=None)
    run_p.add_argument("--json", action="store_true", dest="as_json")

    bf_p = sub.add_parser("backfill", help="Backfill matured T+1/T+3/T+5 outcomes into eval_outcomes.json.")
    bf_p.add_argument("--event-db", required=True)
    bf_p.add_argument("--market-db", required=True)
    bf_p.add_argument("--calendar", required=True)
    bf_p.add_argument("--as-of-trade-date", required=True)
    bf_p.add_argument("--expected-thresholds-sha256", default=None)
    bf_p.add_argument("--run-id", action="append", default=None)
    bf_p.add_argument("--json", action="store_true", dest="as_json")

    so_p = sub.add_parser("signoff", help="Record operator sign-off into companion eval_outcomes.json.")
    so_p.add_argument("--event-db", required=True)
    so_p.add_argument("--run-id", required=True)
    so_p.add_argument("--verdict", required=True, choices=("approved", "rejected"))
    so_p.add_argument("--reviewer", required=True)
    so_p.add_argument("--notes", default="")
    so_p.add_argument("--signed-at", default=None)
    so_p.add_argument("--expected-thresholds-sha256", default=None)
    so_p.add_argument("--json", action="store_true", dest="as_json")

    sum_p = sub.add_parser("summary", help="Summarize live streak, horizon outcomes, and V2 closeout readiness.")
    sum_p.add_argument("--event-db", required=True)
    sum_p.add_argument("--calendar", required=True)
    sum_p.add_argument("--expected-thresholds-sha256", default=None)
    sum_p.add_argument("--required-live-days", type=int, default=3)
    sum_p.add_argument("--json", action="store_true", dest="as_json")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "run":
            if args.allow_network and args.offline_fixture is not None:
                raise Invalid("cannot_combine_allow_network_and_offline_fixture")
            if args.events_json is not None and args.v1_news_db is not None:
                raise Invalid("cannot_combine_events_json_and_v1_news_db")
            transport = None
            if not args.allow_network:
                if args.offline_fixture is None:
                    raise Invalid("offline_fixture_or_allow_network_required")
                transport = _load_fixture_transport(args.offline_fixture)
            res = run_daily_pipeline(
                market_db_path=args.market_db,
                event_db_path=args.event_db,
                calendar=args.calendar,
                policy=args.policy_json,
                budget_db_path=args.budget_db,
                output_dir=args.output_dir,
                trade_date=args.trade_date,
                as_of_utc=args.as_of_utc,
                run_id=args.run_id,
                market_input_path=args.market_input,
                market_input_format=args.market_format,
                events_json_path=args.events_json,
                v1_news_db_path=args.v1_news_db,
                advance_lifecycle=not args.skip_lifecycle,
                macro_json_path=args.macro_json,
                event_annotations_path=args.event_annotations,
                transport=transport,
                allow_network=args.allow_network,
                model=args.model,
                expected_thresholds_sha256=args.expected_thresholds_sha256,
            )
            if args.as_json:
                print(json.dumps(res, ensure_ascii=False, sort_keys=True))
            else:
                pub = res["publication"]
                print(
                    f"V2 盘后总控完成｜交易日：{res['trade_date']}｜run_id：{res['run_id']}｜"
                    f"发布状态：{pub['status']}｜正文：{pub['markdown_path']}｜"
                    f"回填新增：{res['backfill']['horizons_filled']} 项"
                )
            return 0

        if args.command == "backfill":
            res = backfill_eval_outcomes(
                event_db_path=args.event_db,
                market_db_path=args.market_db,
                calendar=args.calendar,
                as_of_trade_date=args.as_of_trade_date,
                expected_thresholds_sha256=args.expected_thresholds_sha256,
                run_ids=args.run_id,
            )
            if args.as_json:
                print(json.dumps(res, ensure_ascii=False, sort_keys=True))
            else:
                print(
                    f"Stage 6 到期回填完成｜扫描：{res['runs_scanned']} 期｜"
                    f"新增实值：{res['horizons_filled']}｜缺数：{res['horizons_unavailable']}｜未到期：{res['horizons_pending']}"
                )
            return 0

        if args.command == "signoff":
            res = record_human_signoff(
                event_db_path=args.event_db,
                run_id=args.run_id,
                verdict=args.verdict,
                reviewer=args.reviewer,
                notes=args.notes,
                signed_at=args.signed_at,
                expected_thresholds_sha256=args.expected_thresholds_sha256,
            )
            if args.as_json:
                print(json.dumps(res, ensure_ascii=False, sort_keys=True))
            else:
                print(
                    f"Stage 6 人工签认已落盘｜run_id：{res['run_id']}｜结论：{res['verdict']}｜签认人：{res['reviewer']}"
                )
            return 0

        if args.command == "summary":
            res = summarize_stage6_readiness(
                event_db_path=args.event_db,
                calendar=args.calendar,
                expected_thresholds_sha256=args.expected_thresholds_sha256,
                required_consecutive_live_days=args.required_live_days,
            )
            if args.as_json:
                print(json.dumps(res, ensure_ascii=False, sort_keys=True))
            else:
                print(
                    f"V2 Stage 6 验收汇总｜总期数：{res['total_runs']}（实盘 {res['live_runs']} / 离线 {res['offline_or_local_runs']}）｜"
                    f"连续实盘：{res['latest_consecutive_live_days']} 日｜满足封版：{res['v2_closeout_ready']}"
                )
            return 0

    except BriefGuardFailed as exc:
        print(
            json.dumps(
                {"status": "ERROR", "error": "brief_zero_source_guard_failed", "diagnostics": exc.diagnostics},
                ensure_ascii=False,
                sort_keys=True,
            )
        )
        return 1
    except Invalid as exc:
        print(json.dumps({"status": "ERROR", "error": str(exc)}, ensure_ascii=False, sort_keys=True))
        return 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
