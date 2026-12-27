"""V3 Stage 6 daily pipeline orchestrator, 7-command CLI, and dual-track acceptance gate."""

from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
from typing import Any, Callable, Iterator, Mapping, Sequence

from .models import Invalid, canonical, digest, instant, stamp, text, utc_now
from .store import CHECKOUT, external_path
from .v2_adjudicator import adjudicate_stage3
from .v2_contracts import V2Contract, V2Taxonomy, load_v2_contract, load_v2_taxonomy
from .v2_daily import current_thresholds_sha256
from .v2_formulas import evaluate_all_formulas
from .v3_brief import (
    finalize_staged_v3_brief,
    publish_v3_brief,
    resolve_v3_brief_run_dir,
    verify_committed_v3_brief,
)
from .v3_calendar import TradingCalendar, load_v3_calendar, session_close_utc
from .v3_contracts import (
    V3ExtensionContract,
    load_v3_extension_contract,
    v3_contract_fingerprint,
)
from .v3_corrections import (
    V3CorrectionLedger,
    issue_v3_correction,
    query_correction_eval_separation,
    query_recent_corrections_as_of,
    register_v3_brief,
    verify_v3_correction_chain,
)
from .v3_evaluation import (
    FORMAL_TOP3_RANKING_VERSION,
    V3EvaluationStore,
    build_formal_eval_rows_31,
    freeze_inputs,
    record_evaluation,
    role2_hit_rates_as_of,
    run_shadow_evaluation,
    settle_outcomes,
    summarize_evaluation,
)
from .v3_event_resolution import (
    DEFAULT_MAX_CALLS_PER_DAY,
    V3OutboundPolicy,
    apply_human_event_decision,
    default_v3_outbound_policy_dict,
    list_human_triage_queue,
    load_v3_outbound_policy,
    resolve_tier_a_events,
)
from .v3_event_store import V3EventStore
from .v3_formulas import build_v3_shadow_candidate_fn
from .v3_history import backfill_market_history, import_local_history_json, import_local_macro_csv
from .v3_market_collect import collect_market_day
from .v3_market_store import ALLOWED_RECORD_KINDS, V3MarketStore
from .v3_review import run_v3_review_pipeline
from .v3_sources import collect_v3_sources
from .v3_transport import (
    advisory_file_lock,
    assert_non_ci_network_allowed,
    atomic_write_json,
    default_v3_data_dir,
    external_v3_dir,
    normalize_utc_key,
)

V3_DAILY_SCHEMA_VERSION = 1
FORMAL_ARM_ID = "v3_formal"
DEFAULT_V3_SHADOW_CANDIDATE_MODE = "v3-f19-vol-guard"
DEFAULT_F24_MIN_AVG_DAILY_TURNOVER_CNY = Decimal("50000000")

_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,96}$")
_SAFE_SHA_RE = re.compile(r"^[0-9a-f]{40}$")
_VALID_SIGNOFF_VERDICTS = frozenset({"approved", "rejected"})
_RATE_QUANT = Decimal("0.0001")
_CI_TRUTHY = frozenset({"1", "true", "yes", "on"})
_CST = timezone(timedelta(hours=8))


def _default_today_cst_date() -> str:
    return utc_now().astimezone(_CST).date().isoformat()


def _resolve_repo_head_sha(checkout_dir: Path = CHECKOUT) -> str | None:
    """Read exact 40-char git HEAD SHA directly from .git metadata (supports worktrees & packed-refs)."""
    dot_git = checkout_dir / ".git"
    if not dot_git.exists():
        return None
    try:
        if dot_git.is_file():
            raw_ptr = dot_git.read_text(encoding="utf-8").strip()
            if not raw_ptr.startswith("gitdir:"):
                return None
            git_dir = Path(raw_ptr.split(":", 1)[1].strip())
            if not git_dir.is_absolute():
                git_dir = (checkout_dir / git_dir).resolve()
        else:
            git_dir = dot_git.resolve()

        head_file = git_dir / "HEAD"
        if not head_file.is_file():
            return None
        head_txt = head_file.read_text(encoding="utf-8").strip()
        if not head_txt.startswith("ref:"):
            sha = head_txt.lower()
            return sha if _SAFE_SHA_RE.fullmatch(sha) else None

        ref_name = head_txt.split(":", 1)[1].strip()
        # Check worktree git_dir first, then commondir (shared refs/packed-refs)
        search_dirs = [git_dir]
        commondir_file = git_dir / "commondir"
        if commondir_file.is_file():
            common_rel = commondir_file.read_text(encoding="utf-8").strip()
            common_dir = (git_dir / common_rel).resolve() if not Path(common_rel).is_absolute() else Path(common_rel).resolve()
            if common_dir not in search_dirs:
                search_dirs.append(common_dir)

        for d in search_dirs:
            ref_path = d / ref_name
            if ref_path.is_file():
                sha = ref_path.read_text(encoding="utf-8").strip().lower()
                if _SAFE_SHA_RE.fullmatch(sha):
                    return sha
            packed = d / "packed-refs"
            if packed.is_file():
                for line in packed.read_text(encoding="utf-8").splitlines():
                    line = line.strip()
                    if not line or line.startswith("#") or line.startswith("^"):
                        continue
                    parts = line.split(" ", 1)
                    if len(parts) == 2 and parts[1].strip() == ref_name:
                        sha = parts[0].strip().lower()
                        if _SAFE_SHA_RE.fullmatch(sha):
                            return sha
    except OSError:
        return None
    return None


def _validate_safe_id(value: str, label: str) -> str:
    clean = text(value, label, 96).strip()
    if not _SAFE_ID_RE.fullmatch(clean):
        raise Invalid(f"invalid_{label}:{clean}")
    return clean


def _validate_record_kind(kind: str, label: str = "record_kind") -> str:
    clean = text(kind, label, 32).strip()
    if clean not in ALLOWED_RECORD_KINDS:
        raise Invalid(f"invalid_{label}:{clean}")
    return clean


def _is_ci_environment() -> bool:
    for key in ("CI", "GITHUB_ACTIONS"):
        raw = os.environ.get(key)
        if raw is not None and raw.strip().lower() in _CI_TRUTHY:
            return True
    return False


def _assert_not_ci_network(allow_network: bool) -> None:
    if not allow_network:
        return
    if _is_ci_environment():
        raise Invalid("ci_network_forbidden")
    assert_non_ci_network_allowed()


def _positive_decimal(value: Decimal | int | str, label: str) -> Decimal:
    if isinstance(value, bool):
        raise Invalid(f"invalid_{label}")
    try:
        dec = value if isinstance(value, Decimal) else Decimal(str(value).strip())
    except (InvalidOperation, ValueError) as exc:
        raise Invalid(f"invalid_{label}") from exc
    if not dec.is_finite() or dec <= Decimal("0"):
        raise Invalid(f"non_positive_{label}")
    return dec


def _decimal_opt(value: Any) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        dec = value if isinstance(value, Decimal) else Decimal(str(value).strip())
    except (InvalidOperation, ValueError):
        return None
    return dec if dec.is_finite() else None


def _rate_str_or_none(num: int, den: int, *, min_den: int = 1) -> str | None:
    if den < min_den or den <= 0:
        return None
    return str((Decimal(num) / Decimal(den)).quantize(_RATE_QUANT, rounding=ROUND_HALF_UP))


def _mean_decimal_str(values: Sequence[Decimal], *, min_samples: int = 1) -> str | None:
    if len(values) < min_samples:
        return None
    total = sum(values, Decimal("0"))
    return str((total / Decimal(len(values))).quantize(_RATE_QUANT, rounding=ROUND_HALF_UP))


def _post_cutoff_ack_utc(cutoff_utc: str, *, acked_at_utc: str | None, clock=None) -> str:
    if acked_at_utc is not None:
        clean = normalize_utc_key(acked_at_utc)
        if clean <= cutoff_utc:
            raise Invalid("ack_timestamp_must_be_strictly_after_frozen_as_of_utc")
        return clean
    now_dt = clock() if clock is not None else utc_now()
    now_key = normalize_utc_key(stamp(now_dt) if isinstance(now_dt, datetime) else str(now_dt))
    if now_key > cutoff_utc:
        return now_key
    cut_dt = instant(cutoff_utc)
    return normalize_utc_key(stamp(cut_dt + timedelta(seconds=1)))


def _resolve_root_layout(data_dir: str | Path | None = None) -> dict[str, Path]:
    root = external_v3_dir(data_dir if data_dir is not None else default_v3_data_dir())
    return {
        "root": root,
        "market_db": root / "v3_market.sqlite3",
        "event_db": root / "v3_events.sqlite3",
        "eval_db": root / "v3_eval.sqlite3",
        "correction_db": root / "v3_corrections.sqlite3",
        "formal_budget_db": root / "budget" / "formal" / "v3_budget_formal.sqlite3",
        "shadow_budget_db": root / "budget" / "shadow" / "v3_budget_shadow.sqlite3",
        "replay_budget_db": root / "budget" / "replay" / "v3_budget_replay.sqlite3",
        "drill_budget_db": root / "budget" / "drill" / "v3_budget_drill.sqlite3",
        "policy_path": root / "v3_outbound_policy.json",
        "briefs_dir": root / "briefs",
        "corrections_dir": root / "corrections",
        "receipts_dir": root / "receipts",
        "signoffs_dir": root / "signoffs",
        "drills_dir": root / "drills",
        "locks_dir": root / ".locks",
        "ci_attestation_path": root / "ci_attestations.json",
        "zh_cache_path": root / "brief_zh_cache.json",
    }


def _receipt_path(layout: Mapping[str, Path], record_kind: str, run_id: str) -> Path:
    return layout["receipts_dir"] / record_kind / f"{run_id}.receipt.json"


def _signoff_path(layout: Mapping[str, Path], record_kind: str, run_id: str) -> Path:
    return layout["signoffs_dir"] / record_kind / f"{run_id}.signoff.json"


def _drill_path(layout: Mapping[str, Path], drill_id: str) -> Path:
    return layout["drills_dir"] / f"{drill_id}.drill.json"


def _daily_lock_path(layout: Mapping[str, Path], scope: str, name: str) -> Path:
    return layout["locks_dir"] / f"{scope}_{name}.lock"


def _read_json_file(path: Path, label: str) -> dict[str, Any]:
    checked = external_path(path)
    if not checked.is_file():
        raise Invalid(f"{label}_not_found:{checked.name}")
    try:
        obj = json.loads(checked.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise Invalid(f"{label}_unreadable:{checked.name}") from exc
    if not isinstance(obj, dict):
        raise Invalid(f"{label}_not_object:{checked.name}")
    return obj


@contextmanager
def _scoped_live_deepseek_env(*, allow_network: bool) -> Iterator[None]:
    """Map user env 'deepseek api key' into process DEEPSEEK_API_KEY only when live network is allowed."""
    if not allow_network:
        yield
        return
    if os.environ.get("DEEPSEEK_API_KEY", "").strip():
        yield
        return
    alt = os.environ.get("deepseek api key", "").strip()
    if not alt:
        yield
        return
    prev = os.environ.get("DEEPSEEK_API_KEY")
    os.environ["DEEPSEEK_API_KEY"] = alt
    try:
        yield
    finally:
        if prev is None:
            os.environ.pop("DEEPSEEK_API_KEY", None)
        else:
            os.environ["DEEPSEEK_API_KEY"] = prev


def _resolve_optional_env_key(primary: str, fallback: str | None = None) -> str | None:
    raw = os.environ.get(primary, "").strip()
    if raw:
        return raw
    if fallback:
        alt = os.environ.get(fallback, "").strip()
        if alt:
            return alt
    return None


def init_v3_outbound_policy(
    data_dir: str | Path | None = None,
    *,
    allow_external_model_input: bool = False,
    overwrite: bool = False,
) -> dict[str, Any]:
    """Explicitly create v3_outbound_policy.json under external V3 root (default deny-all unless authorized)."""
    layout = _resolve_root_layout(data_dir)
    policy_path = layout["policy_path"]
    with advisory_file_lock(_daily_lock_path(layout, "policy", "outbound")):
        if policy_path.exists() and not overwrite:
            existing = load_v3_outbound_policy(policy_path)
            return {
                "status": "EXISTING",
                "policy_path": str(policy_path),
                "policy_digest": existing.policy_digest,
                "allow_external_model_input": all(
                    r.allow_external_model_input for r in existing.licenses.values()
                ),
            }
        payload = default_v3_outbound_policy_dict(
            allow_external_model_input=bool(allow_external_model_input)
        )
        atomic_write_json(policy_path, payload)
        loaded = load_v3_outbound_policy(policy_path)
        return {
            "status": "CREATED",
            "policy_path": str(policy_path),
            "policy_digest": loaded.policy_digest,
            "allow_external_model_input": bool(allow_external_model_input),
        }


def record_ci_attestation(
    *,
    data_dir: str | Path | None = None,
    head_sha: str,
    run_id: str | int,
    run_url: str,
    ubuntu_conclusion: str,
    windows_conclusion: str,
    recorded_at_utc: str | None = None,
) -> dict[str, Any]:
    """Persist exact-head dual-OS CI attestation in external V3 root for Track 1 summary verification."""
    layout = _resolve_root_layout(data_dir)
    clean_sha = text(head_sha, "head_sha", 64).strip().lower()
    if not _SAFE_SHA_RE.fullmatch(clean_sha):
        raise Invalid(f"invalid_head_sha:{clean_sha}")
    clean_run_id = text(str(run_id), "ci_run_id", 64).strip()
    clean_url = text(run_url, "ci_run_url", 500).strip()
    ub = text(ubuntu_conclusion, "ubuntu_conclusion", 32).strip().lower()
    win = text(windows_conclusion, "windows_conclusion", 32).strip().lower()
    ts = normalize_utc_key(recorded_at_utc) if recorded_at_utc else normalize_utc_key(stamp(utc_now()))
    entry = {
        "schema_version": V3_DAILY_SCHEMA_VERSION,
        "head_sha": clean_sha,
        "run_id": clean_run_id,
        "run_url": clean_url,
        "ubuntu_24_04": ub,
        "windows_2022": win,
        "dual_os_passed": (ub == "success" and win == "success"),
        "recorded_at_utc": ts,
    }
    att_path = layout["ci_attestation_path"]
    with advisory_file_lock(_daily_lock_path(layout, "ci", "attestations")):
        doc: dict[str, Any] = {"schema_version": V3_DAILY_SCHEMA_VERSION, "attestations": {}}
        if att_path.is_file():
            try:
                loaded = json.loads(att_path.read_text(encoding="utf-8"))
                if isinstance(loaded, dict) and isinstance(loaded.get("attestations"), dict):
                    doc = loaded
            except (OSError, json.JSONDecodeError):
                pass
        doc["latest_head_sha"] = clean_sha
        doc["attestations"][clean_sha] = entry
        atomic_write_json(att_path, doc)
    return entry


def _list_eval_run_ids(eval_db: Path, record_kind: str) -> list[str]:
    if not eval_db.is_file():
        return []
    rk = _validate_record_kind(record_kind)
    with V3EvaluationStore.open_readonly(eval_db) as store:
        rows = store.db.execute(
            f"SELECT run_id FROM {rk}_eval_runs ORDER BY trade_date ASC, created_at_utc ASC, run_id ASC"
        ).fetchall()
    return [str(r["run_id"]) for r in rows]


def _settle_existing_eval_runs(
    *,
    layout: Mapping[str, Path],
    as_of_utc: str,
    record_kinds: Sequence[str] = ("formal", "shadow"),
    run_ids: Sequence[str] | None = None,
    allow_backfill_replay: bool = False,
    calendar: TradingCalendar,
) -> list[dict[str, Any]]:
    eval_db = layout["eval_db"]
    market_db = layout["market_db"]
    if not eval_db.is_file() or not market_db.is_file():
        return []
    results: list[dict[str, Any]] = []
    for rk_raw in record_kinds:
        rk = _validate_record_kind(rk_raw)
        targets = list(run_ids) if run_ids is not None else _list_eval_run_ids(eval_db, rk)
        for rid in targets:
            with V3EvaluationStore.open_readonly(eval_db) as store:
                row = store.db.execute(
                    f"SELECT as_of_utc FROM {rk}_eval_runs WHERE run_id = ?",
                    (rid,),
                ).fetchone()
                if row is None:
                    continue
                if normalize_utc_key(str(row["as_of_utc"])) > as_of_utc:
                    continue
                st_row = store.db.execute(
                    f"""
                    SELECT
                        SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END) AS pending_cnt,
                        MAX(settled_at_utc) AS max_settled,
                        MAX(observed_as_of_utc) AS max_observed
                    FROM {rk}_eval_outcomes
                    WHERE run_id = ?
                    """,
                    (rid,),
                ).fetchone()
            if st_row is None or int(st_row["pending_cnt"] or 0) == 0:
                continue
            max_ts = max(
                [t for t in (st_row["max_settled"], st_row["max_observed"]) if t],
                default="",
            )
            if max_ts and as_of_utc < normalize_utc_key(str(max_ts)):
                continue
            settled = settle_outcomes(
                run_id=rid,
                as_of_utc=as_of_utc,
                record_kind=rk,
                root=layout["root"],
                market_db=market_db,
                eval_db=eval_db,
                allow_backfill_replay=allow_backfill_replay,
                calendar=calendar,
            )
            results.append(settled)
    return results


def _build_block7_eval_tracking_summary(
    eval_db: Path,
    *,
    as_of_utc: str,
    min_samples: int = 15,
    allowed_run_ids: set[str] | None = None,
) -> dict[str, Any] | None:
    """Aggregate PIT formal FPR, FNR, and signed directional mean excess return with N>=15 guard."""
    if not eval_db.is_file():
        return None
    cutoff_utc = normalize_utc_key(as_of_utc)
    with V3EvaluationStore.open_readonly(eval_db) as store:
        rows = store.db.execute(
            """
            SELECT r.trade_date, r.run_id, s.arm_id, s.sector_code,
                   s.in_top3, s.directional_side, o.horizon,
                   o.buy_confusion, o.sell_confusion, o.excess_return
            FROM formal_eval_outcomes AS o
            JOIN formal_eval_sector_rows AS s
              ON o.run_id = s.run_id AND o.arm_id = s.arm_id AND o.sector_code = s.sector_code
            JOIN formal_eval_runs AS r
              ON o.run_id = r.run_id
            WHERE o.status = 'available'
              AND o.eligible_for_forward_stats = 1
              AND r.replay_tag = 'point_in_time'
              AND r.anchor_eligible_for_forward_stats = 1
              AND o.settled_at_utc IS NOT NULL
              AND r.as_of_utc <= ?
              AND o.settled_at_utc >= r.as_of_utc
              AND o.settled_at_utc <= ?
            ORDER BY r.trade_date ASC, r.created_at_utc ASC, r.run_id ASC,
                     o.horizon ASC, s.sector_code ASC
            """,
            (cutoff_utc, cutoff_utc),
        ).fetchall()

    seen_cell: set[tuple[str, str, int]] = set()
    tp = fp = tn = fn = 0
    signed_excess_vals: list[Decimal] = []
    for row in rows:
        rid = str(row["run_id"])
        if allowed_run_ids is not None and rid not in allowed_run_ids:
            continue
        if str(row["arm_id"]) != FORMAL_ARM_ID:
            continue
        key = (str(row["trade_date"]), str(row["sector_code"]), int(row["horizon"]))
        if key in seen_cell:
            continue
        seen_cell.add(key)

        for col in ("buy_confusion", "sell_confusion"):
            cval = row[col]
            if cval == "TP":
                tp += 1
            elif cval == "FP":
                fp += 1
            elif cval == "TN":
                tn += 1
            elif cval == "FN":
                fn += 1

        if row["in_top3"] and row["directional_side"] in ("buy", "sell"):
            ex = _decimal_opt(row["excess_return"])
            if ex is not None:
                signed = ex if row["directional_side"] == "buy" else -ex
                signed_excess_vals.append(signed)

    fpr = _rate_str_or_none(fp, fp + tn, min_den=min_samples)
    fnr = _rate_str_or_none(fn, tp + fn, min_den=min_samples)
    mean_ex = _mean_decimal_str(signed_excess_vals, min_samples=min_samples)
    if fpr is None and fnr is None and mean_ex is None:
        return None
    return {
        "false_positive_rate": fpr,
        "false_negative_rate": fnr,
        "mean_excess_return": mean_ex,
        "sample_counts": {
            "fpr_denominator": fp + tn,
            "fnr_denominator": tp + fn,
            "directional_excess_samples": len(signed_excess_vals),
            "min_samples": min_samples,
        },
    }


def _reconstruct_review_view_from_committed_brief(
    *,
    brief_eval: Mapping[str, Any],
    frozen,
    v2_contract: V2Contract,
    taxonomy: V2Taxonomy,
) -> dict[str, Any]:
    """Deterministically reconstruct stage3_report + committed sector_rows_31 for zero-POST recovery."""
    if str(brief_eval.get("content_fingerprint") or "") != frozen.content_fingerprint:
        raise Invalid("recovery_brief_content_fingerprint_mismatch")
    v2_bundle = evaluate_all_formulas(frozen.snapshot, contract=v2_contract, taxonomy=taxonomy)
    stage3_report = adjudicate_stage3(
        frozen.snapshot,
        v2_bundle,
        contract=v2_contract,
        taxonomy=taxonomy,
    )
    return {
        "run_id": str(brief_eval["run_id"]),
        "trade_date": str(brief_eval["trade_date"]),
        "as_of_utc": str(brief_eval["as_of_utc"]),
        "record_kind": str(brief_eval["record_kind"]),
        "input_record_kind": str(brief_eval["input_record_kind"]),
        "replay_tag": str(brief_eval.get("replay_tag") or "point_in_time"),
        "taxonomy_version": str(brief_eval["taxonomy_version"]),
        "v3_contract_fingerprint": str(brief_eval["v3_contract_fingerprint"]),
        "content_fingerprint": str(brief_eval["content_fingerprint"]),
        "execution_mode": str(brief_eval["execution_mode"]),
        "transport_mode": str(brief_eval.get("transport_mode") or "unknown"),
        "llm_posts_used": int(brief_eval.get("llm_posts_used", 0)),
        "full_three_role_eligible": bool(brief_eval.get("full_three_role_eligible", False)),
        "sector_rows_31": list(brief_eval["sector_rows_31"]),
        "stage3_report": stage3_report,
    }


def _load_policy_object(
    policy: V3OutboundPolicy | str | Path | Mapping[str, Any] | None,
    *,
    layout: Mapping[str, Path],
    init_policy: bool = False,
    allow_external_model_input: bool = False,
) -> tuple[V3OutboundPolicy, str | None]:
    if isinstance(policy, V3OutboundPolicy):
        return policy, None
    if isinstance(policy, Mapping):
        return load_v3_outbound_policy(policy), None
    pol_path = Path(policy) if policy is not None else layout["policy_path"]
    if not pol_path.is_file():
        if init_policy and policy is None:
            init_v3_outbound_policy(
                layout["root"],
                allow_external_model_input=allow_external_model_input,
                overwrite=False,
            )
        else:
            raise Invalid(f"v3_outbound_policy_not_found:{pol_path}")
    return load_v3_outbound_policy(pol_path), str(pol_path)


def run_v3_daily_pipeline(
    *,
    trade_date: str,
    run_id: str | None = None,
    as_of_utc: str | None = None,
    data_dir: str | Path | None = None,
    record_kind: str = "formal",
    input_record_kind: str | None = None,
    allow_backfill_replay: bool = False,
    policy: V3OutboundPolicy | str | Path | Mapping[str, Any] | None = None,
    init_policy: bool = False,
    allow_external_model_input: bool = False,
    allow_network: bool = False,
    skip_collect: bool = False,
    run_tier_a_resolution: bool = True,
    run_shadow_ablation: bool | None = None,
    shadow_with_llm: bool = False,
    shadow_candidate_mode: str = DEFAULT_V3_SHADOW_CANDIDATE_MODE,
    min_avg_daily_turnover_cny: Decimal | int | str = DEFAULT_F24_MIN_AVG_DAILY_TURNOVER_CNY,
    model: str | None = None,
    max_calls_per_day: int = DEFAULT_MAX_CALLS_PER_DAY,
    expected_thresholds_sha256: str | None = None,
    expected_v3_contract_fingerprint: str | None = None,
    allow_pre_close: bool = False,
    acked_at_utc: str | None = None,
    calendar: TradingCalendar | None = None,
    tushare_token: str | None = None,
    api_key_369: str | None = None,
    akshare_python: str | Path | None = None,
    akshare_runner: Callable[[str, str], dict[str, Any]] | None = None,
    local_table_path: str | Path | None = None,
    market_transport: Callable[[dict[str, Any]], tuple[int, dict[str, str], bytes]] | None = None,
    source_transport: Callable[[dict[str, Any]], tuple[int, dict[str, str], bytes]] | None = None,
    llm_transport: Callable[[dict[str, Any]], tuple[int, Any, bytes]] | None = None,
    clock: Callable[[], datetime] | None = None,
    fault_hook: Callable[[str], None] | None = None,
    v2_contract: V2Contract | None = None,
    v2_taxonomy: V2Taxonomy | None = None,
    v3_contract: V3ExtensionContract | None = None,
) -> dict[str, Any]:
    """Fixed-order V3 daily pipeline with unified cutoff, crash recovery, 0-LLM Shadow, and M3 root registration."""
    _assert_not_ci_network(allow_network)
    rk = _validate_record_kind(record_kind, "record_kind")
    in_rk = _validate_record_kind(
        input_record_kind if input_record_kind is not None else ("formal" if rk == "shadow" else rk),
        "input_record_kind",
    )
    if allow_backfill_replay and rk != "replay":
        raise Invalid(f"backfill_replay_requires_replay_record_kind:{rk}")

    tax = v2_taxonomy if v2_taxonomy is not None else load_v2_taxonomy()
    v2_con = v2_contract if v2_contract is not None else load_v2_contract()
    v3_con = (
        v3_contract
        if v3_contract is not None
        else load_v3_extension_contract(v2_contract=v2_con, v2_taxonomy=tax)
    )
    cal = calendar if calendar is not None else load_v3_calendar()

    td = text(trade_date, "trade_date", 16).strip()
    if td not in cal.trading_days:
        raise Invalid(f"non_trading_day_rejected:{td}")

    cur_thresh = current_thresholds_sha256(v2_con)
    cur_v3_fp = v3_contract_fingerprint(v2_contract=v2_con, v2_taxonomy=tax, v3_contract=v3_con)
    if expected_thresholds_sha256 is not None and expected_thresholds_sha256 != cur_thresh:
        raise Invalid(f"thresholds_sha256_mismatch:{expected_thresholds_sha256}!={cur_thresh}")
    if expected_v3_contract_fingerprint is not None and expected_v3_contract_fingerprint != cur_v3_fp:
        raise Invalid(
            f"v3_contract_fingerprint_mismatch:{expected_v3_contract_fingerprint}!={cur_v3_fp}"
        )

    min_turn = _positive_decimal(min_avg_daily_turnover_cny, "min_avg_daily_turnover_cny")
    clean_run_id = _validate_safe_id(run_id or f"v3-{rk}-{td}", "run_id")
    layout = _resolve_root_layout(data_dir)
    pol_obj, pol_path_str = _load_policy_object(
        policy,
        layout=layout,
        init_policy=init_policy,
        allow_external_model_input=allow_external_model_input,
    )
    do_shadow_ablation = (rk == "formal") if run_shadow_ablation is None else bool(run_shadow_ablation)
    if do_shadow_ablation and rk != "formal":
        raise Invalid("shadow_ablation_companion_only_supported_for_formal_runs")

    lock_path = _daily_lock_path(layout, f"run_{rk}", clean_run_id)
    receipt_file = _receipt_path(layout, rk, clean_run_id)
    brief_run_dir = resolve_v3_brief_run_dir(layout["briefs_dir"], rk, clean_run_id)

    with advisory_file_lock(lock_path):
        existing_receipt: dict[str, Any] | None = None
        if receipt_file.is_file():
            existing_receipt = _read_json_file(receipt_file, "v3_daily_receipt")
            if (
                str(existing_receipt.get("run_id")) != clean_run_id
                or str(existing_receipt.get("trade_date")) != td
                or str(existing_receipt.get("record_kind")) != rk
                or str(existing_receipt.get("thresholds_sha256")) != cur_thresh
                or str(existing_receipt.get("v3_contract_fingerprint")) != cur_v3_fp
            ):
                raise Invalid(f"v3_daily_run_id_conflict:{rk}:{clean_run_id}")
            if as_of_utc is not None and str(existing_receipt.get("as_of_utc")) != normalize_utc_key(as_of_utc):
                raise Invalid(f"v3_daily_run_id_cutoff_conflict:{rk}:{clean_run_id}")

            if existing_receipt.get("status") == "COMPLETED":
                verify_committed_v3_brief(existing_receipt["brief_run_dir"])
                if rk in ("formal", "drill") and existing_receipt.get("m3_root_id"):
                    verify_v3_correction_chain(
                        ledger_path=layout["correction_db"],
                        root_id=str(existing_receipt["m3_root_id"]),
                    )
                return {**existing_receipt, "status": "IDEMPOTENT_EXISTING"}

        # Detect COMMITTED, PENDING_ACK, or STAGED brief on disk for zero-POST, zero-duplicate-ACK crash recovery
        brief_manifest_file = brief_run_dir / "publish_manifest.json"
        brief_manifest_status: str | None = None
        if brief_manifest_file.is_file():
            try:
                m_obj = json.loads(brief_manifest_file.read_text(encoding="utf-8"))
                st_raw = str(m_obj.get("status") or "")
                if st_raw in ("COMMITTED", "PENDING_ACK", "STAGED"):
                    brief_manifest_status = st_raw
            except (OSError, json.JSONDecodeError):
                brief_manifest_status = None

        if brief_manifest_status is not None:
            if brief_manifest_status in ("PENDING_ACK", "STAGED"):
                # Validate caller identity & cutoff BEFORE mutating ACKs or committing staged manifest (P1-8)
                staged_m = _read_json_file(brief_manifest_file, "staged_publish_manifest")
                if (
                    str(staged_m.get("run_id")) != clean_run_id
                    or str(staged_m.get("record_kind")) != rk
                    or str(staged_m.get("trade_date")) != td
                ):
                    raise Invalid(f"staged_brief_identity_conflict:{rk}:{clean_run_id}")
                staged_cutoff = normalize_utc_key(str(staged_m["as_of_utc"]))
                if as_of_utc is not None and normalize_utc_key(as_of_utc) != staged_cutoff:
                    raise Invalid("recovery_as_of_utc_mismatch")
                eff_rec_ack = _post_cutoff_ack_utc(staged_cutoff, acked_at_utc=acked_at_utc, clock=clock)
                verified_brief = finalize_staged_v3_brief(
                    brief_run_dir,
                    event_store=layout["event_db"],
                    acked_at_utc=eff_rec_ack,
                    v2_taxonomy=tax,
                )
            else:
                verified_brief = verify_committed_v3_brief(brief_run_dir)
            brief_eval = _read_json_file(Path(verified_brief["eval_path"]), "committed_brief_eval")
            if str(brief_eval.get("trade_date")) != td or str(brief_eval.get("record_kind")) != rk:
                raise Invalid(f"committed_brief_identity_conflict:{rk}:{clean_run_id}")
            if str(brief_eval.get("thresholds_sha256")) != cur_thresh:
                raise Invalid("committed_brief_thresholds_mismatch")
            if str(brief_eval.get("v3_contract_fingerprint")) != cur_v3_fp:
                raise Invalid("committed_brief_contract_fingerprint_mismatch")
            cutoff_utc = normalize_utc_key(str(brief_eval["as_of_utc"]))
            if as_of_utc is not None and normalize_utc_key(as_of_utc) != cutoff_utc:
                raise Invalid("recovery_as_of_utc_mismatch")

            frozen = freeze_inputs(
                run_id=clean_run_id,
                trade_date=td,
                as_of_utc=cutoff_utc,
                market_store=layout["market_db"],
                event_store=layout["event_db"],
                record_kind=rk,
                input_record_kind=str(brief_eval["input_record_kind"]),
                allow_backfill_replay=allow_backfill_replay,
                calendar=cal,
                v2_contract=v2_con,
                v2_taxonomy=tax,
                v3_contract=v3_con,
            )
            recovered_review = _reconstruct_review_view_from_committed_brief(
                brief_eval=brief_eval,
                frozen=frozen,
                v2_contract=v2_con,
                taxonomy=tax,
            )
            formal_rows = build_formal_eval_rows_31(
                review_report=recovered_review,
                frozen=frozen,
                taxonomy=tax,
            )
            llm_posts = int(brief_eval.get("llm_posts_used", 0))
            eval_rec: dict[str, Any] | None = None
            if not (rk == "shadow" and llm_posts > 0):
                eval_rec = record_evaluation(
                    frozen=frozen,
                    arms={FORMAL_ARM_ID: formal_rows},
                    record_kind=rk,
                    llm_posts_used=llm_posts,
                    baseline_arm_id=FORMAL_ARM_ID,
                    candidate_arm_id=None,
                    ranking_version=FORMAL_TOP3_RANKING_VERSION,
                    root=layout["root"],
                    eval_db=layout["eval_db"],
                    calendar=cal,
                    v2_taxonomy=tax,
                    v3_contract=v3_con,
                )
            if fault_hook is not None:
                fault_hook("after_formal_eval")

            shadow_info: dict[str, Any] | None = None
            if do_shadow_ablation:
                shadow_run_id = _validate_safe_id(f"{clean_run_id}_shadow", "shadow_run_id")
                cand_fn = build_v3_shadow_candidate_fn(
                    market_store=layout["market_db"],
                    mode=shadow_candidate_mode,
                    calendar=cal,
                    record_kind="shadow",
                )
                sh_res = run_shadow_evaluation(
                    run_id=shadow_run_id,
                    trade_date=td,
                    as_of_utc=cutoff_utc,
                    root=layout["root"],
                    market_db=layout["market_db"],
                    event_db=layout["event_db"],
                    eval_db=layout["eval_db"],
                    candidate=shadow_candidate_mode,
                    candidate_fn=cand_fn,
                    record_kind="shadow",
                    input_record_kind=in_rk,
                    allow_backfill_replay=False,
                    calendar=cal,
                )
                if str(sh_res["content_fingerprint"]) != frozen.content_fingerprint:
                    raise Invalid("shadow_ablation_content_fingerprint_mismatch")
                shadow_info = {
                    "shadow_run_id": shadow_run_id,
                    "candidate_mode": shadow_candidate_mode,
                    "llm_posts_used": 0,
                    "eval_artifact_sha256": sh_res["eval_artifact_sha256"],
                    "eval_json_path": sh_res["eval_json_path"],
                }

            m3_root_id: str | None = None
            if rk in ("formal", "drill"):
                reg = register_v3_brief(
                    ledger_path=layout["correction_db"],
                    brief_run_dir=brief_run_dir,
                    clock=clock,
                    v3_contract=v3_con,
                )
                m3_root_id = str(reg["root_id"])

            prev_coll = (
                dict(existing_receipt.get("collection_evidence") or {})
                if existing_receipt is not None
                else {"live_network_collected": False, "mode": "recovered_without_receipt"}
            )
            final_receipt = {
                "schema_version": V3_DAILY_SCHEMA_VERSION,
                "status": "COMPLETED",
                "recovered_from_interruption": True,
                "run_id": clean_run_id,
                "trade_date": td,
                "as_of_utc": cutoff_utc,
                "record_kind": rk,
                "input_record_kind": str(brief_eval["input_record_kind"]),
                "replay_tag": str(brief_eval.get("replay_tag") or frozen.replay_tag),
                "anchor_eligible_for_forward_stats": bool(frozen.anchor_eligible_for_forward_stats),
                "taxonomy_version": frozen.taxonomy_version,
                "thresholds_sha256": cur_thresh,
                "v3_contract_fingerprint": cur_v3_fp,
                "content_fingerprint": frozen.content_fingerprint,
                "execution_mode": str(brief_eval["execution_mode"]),
                "transport_mode": str(brief_eval.get("transport_mode") or "unknown"),
                "ranking_version": str(brief_eval.get("ranking_version") or FORMAL_TOP3_RANKING_VERSION),
                "llm_posts_used": int(brief_eval.get("llm_posts_used", 0)),
                "full_three_role_eligible": bool(brief_eval.get("full_three_role_eligible", False)),
                "collection_evidence": prev_coll,
                "brief_run_dir": str(brief_run_dir),
                "brief_path": verified_brief["brief_path"],
                "brief_eval_path": verified_brief["eval_path"],
                "brief_sha256": str(verified_brief["manifest"]["brief_sha256"]),
                "brief_eval_sha256": str(verified_brief["manifest"]["eval_sha256"]),
                "formal_eval_sha256": (str(eval_rec["eval_artifact_sha256"]) if eval_rec else None),
                "formal_eval_json_path": (str(eval_rec["eval_json_path"]) if eval_rec else None),
                "formal_outcomes_json_path": (str(eval_rec["outcomes_json_path"]) if eval_rec else None),
                "shadow_ablation": shadow_info,
                "m3_root_id": m3_root_id,
                "policy_path": pol_path_str,
                "policy_digest": pol_obj.policy_digest,
                "completed_at_utc": normalize_utc_key(
                    stamp(clock() if clock is not None else utc_now())
                ),
            }
            atomic_write_json(receipt_file, final_receipt)
            return {**final_receipt, "status": "RECOVERED_COMPLETED"}

        # --- Fresh execution path ---
        collection_evidence: dict[str, Any] = {
            "live_network_collected": False,
            "skip_collect": bool(skip_collect),
            "market_collected": False,
            "sources_collected": False,
            "tier_a_resolved": False,
            "tier_a_confirmed_count": 0,
        }

        # Step 1: Optional collection BEFORE fixing unified as_of_utc
        if (not skip_collect) and (
            allow_network
            or local_table_path is not None
            or market_transport is not None
            or source_transport is not None
            or akshare_runner is not None
        ):
            # Only pass fixed collect_ts when caller explicitly pinned as_of_utc or injected deterministic clock;
            # live real-network runs pass as_of_utc=None so capture latency never triggers capture_received_after_as_of_utc.
            collect_as_of = (
                normalize_utc_key(as_of_utc)
                if as_of_utc is not None
                else (normalize_utc_key(stamp(clock())) if clock is not None else None)
            )
            # P1-1: Only read live environment secrets when allow_network=True AND no mock market_transport is injected
            if allow_network and market_transport is None:
                eff_ts_token = (
                    tushare_token
                    if tushare_token is not None
                    else _resolve_optional_env_key("TUSHARE_TOKEN")
                )
                eff_369_key = (
                    api_key_369
                    if api_key_369 is not None
                    else _resolve_optional_env_key("DATA369_API_KEY")
                )
            else:
                eff_ts_token = tushare_token
                eff_369_key = api_key_369
            with V3MarketStore(layout["market_db"]) as m_store:
                m_res = collect_market_day(
                    trade_date=td,
                    store=m_store,
                    as_of_utc=collect_as_of,
                    run_id=f"{clean_run_id}_mkt",
                    record_kind=in_rk,
                    origin_kind="live_capture",
                    allow_network=allow_network,
                    transport=market_transport,
                    tushare_token=eff_ts_token,
                    api_key_369=eff_369_key,
                    akshare_python=akshare_python,
                    akshare_runner=akshare_runner,
                    local_table_path=local_table_path,
                    clock=clock,
                )
            with V3EventStore(layout["event_db"]) as e_store, V3MarketStore(layout["market_db"]) as m_store:
                s_res = collect_v3_sources(
                    event_store=e_store,
                    market_store=m_store,
                    as_of_utc=collect_as_of,
                    run_id=f"{clean_run_id}_src",
                    record_kind=in_rk,
                    allow_network=allow_network,
                    transport=source_transport,
                    clock=clock,
                )
            used_real_network = bool(
                allow_network
                and market_transport is None
                and source_transport is None
                and akshare_runner is None
                and local_table_path is None
            )
            collection_evidence.update(
                {
                    "live_network_collected": used_real_network,
                    "market_collected": True,
                    "sources_collected": True,
                    "market_domain_outcomes": dict(m_res.get("domain_outcomes") or {}),
                    "source_status": str(s_res.get("status") or "OK"),
                }
            )

        # Step 2: Determine unified as_of_utc AFTER collection
        if as_of_utc is not None:
            cutoff_utc = normalize_utc_key(as_of_utc)
        else:
            now_dt = clock() if clock is not None else utc_now()
            cutoff_utc = normalize_utc_key(stamp(now_dt) if isinstance(now_dt, datetime) else str(now_dt))

        if rk == "formal" and allow_network and not allow_pre_close:
            close_utc = normalize_utc_key(session_close_utc(td))
            if cutoff_utc < close_utc:
                raise Invalid(f"formal_live_run_before_market_close:{cutoff_utc}<{close_utc}")

        # Run deterministic Tier A auto-confirmation as of unified cutoff
        if run_tier_a_resolution and layout["event_db"].is_file():
            with V3EventStore(layout["event_db"]) as e_store:
                tier_a_res = resolve_tier_a_events(
                    e_store,
                    trade_date=td,
                    as_of_utc=cutoff_utc,
                    record_kind=in_rk,
                )
            collection_evidence["tier_a_resolved"] = True
            collection_evidence["tier_a_confirmed_count"] = int(tier_a_res.get("confirmed_count", 0))

        # Step 3: Settle prior matured formal & shadow runs before Role 2 / Block 7 read eval DB
        settled_prior = _settle_existing_eval_runs(
            layout=layout,
            as_of_utc=cutoff_utc,
            record_kinds=("formal", "shadow"),
            allow_backfill_replay=False,
            calendar=cal,
        )

        # Persist in-progress receipt before spending LLM budget or publishing
        in_progress_receipt = {
            "schema_version": V3_DAILY_SCHEMA_VERSION,
            "status": "IN_PROGRESS",
            "run_id": clean_run_id,
            "trade_date": td,
            "as_of_utc": cutoff_utc,
            "record_kind": rk,
            "input_record_kind": in_rk,
            "thresholds_sha256": cur_thresh,
            "v3_contract_fingerprint": cur_v3_fp,
            "collection_evidence": collection_evidence,
            "brief_run_dir": str(brief_run_dir),
            "started_at_utc": normalize_utc_key(
                stamp(clock() if clock is not None else utc_now())
            ),
        }
        atomic_write_json(receipt_file, in_progress_receipt)

        # Step 4: Single call to S5a run_v3_review_pipeline (per-record_kind isolated budget directory)
        budget_db_for_run: Path | None
        if rk == "shadow" and not shadow_with_llm:
            budget_db_for_run = None
        else:
            budget_db_for_run = layout[f"{rk}_budget_db"]
            budget_db_for_run.parent.mkdir(parents=True, exist_ok=True)
        layout["formal_budget_db"].parent.mkdir(parents=True, exist_ok=True)

        with _scoped_live_deepseek_env(allow_network=(allow_network and llm_transport is None)):
            review_report = run_v3_review_pipeline(
                market_store=layout["market_db"],
                event_store=layout["event_db"],
                policy=pol_obj,
                budget_db_path=budget_db_for_run,
                formal_budget_db_path=layout["formal_budget_db"],
                translation_cache_path=layout["zh_cache_path"],
                trade_date=td,
                as_of_utc=cutoff_utc,
                run_id=clean_run_id,
                record_kind=rk,
                input_record_kind=in_rk,
                allow_backfill_replay=allow_backfill_replay,
                eval_store=layout["eval_db"] if layout["eval_db"].is_file() else None,
                shadow_with_llm=shadow_with_llm,
                min_avg_daily_turnover_cny=min_turn,
                calendar=cal,
                transport=llm_transport,
                allow_network=allow_network,
                model=model,
                max_calls_per_day=max_calls_per_day,
                clock=clock,
                v2_contract=v2_con,
                v2_taxonomy=tax,
                v3_contract=v3_con,
            )

        # Step 5: Same-cutoff S3 freeze verification & single-source formal 31-row conversion
        frozen = freeze_inputs(
            run_id=clean_run_id,
            trade_date=td,
            as_of_utc=cutoff_utc,
            market_store=layout["market_db"],
            event_store=layout["event_db"],
            record_kind=rk,
            input_record_kind=in_rk,
            allow_backfill_replay=allow_backfill_replay,
            calendar=cal,
            v2_contract=v2_con,
            v2_taxonomy=tax,
            v3_contract=v3_con,
        )
        if frozen.content_fingerprint != str(review_report["content_fingerprint"]):
            raise Invalid("v3_daily_freeze_content_fingerprint_drift")

        formal_rows = build_formal_eval_rows_31(
            review_report=review_report,
            frozen=frozen,
            taxonomy=tax,
        )

        # Step 6: Publish immutable 7-block zero-source brief + verify
        recent_corrs: list[dict[str, Any]] = []
        if layout["correction_db"].is_file():
            recent_corrs = query_recent_corrections_as_of(
                ledger_path=layout["correction_db"],
                as_of_utc=cutoff_utc,
                record_kind=rk,
                limit=5,
            )
        tracking_summary = (
            _build_block7_eval_tracking_summary(
                layout["eval_db"],
                as_of_utc=cutoff_utc,
                min_samples=int(v3_con.evaluation["role2_min_bucket_samples_for_hit_rate"]),
            )
            if rk == "formal"
            else None
        )
        eff_ack_utc = _post_cutoff_ack_utc(cutoff_utc, acked_at_utc=acked_at_utc, clock=clock)
        pub_manifest = publish_v3_brief(
            review_report=review_report,
            market_store=layout["market_db"],
            event_store=layout["event_db"],
            output_dir=layout["briefs_dir"],
            recent_corrections=recent_corrs,
            eval_tracking_summary=tracking_summary,
            acked_at_utc=eff_ack_utc,
            calendar=cal,
            v2_contract=v2_con,
            v2_taxonomy=tax,
            v3_contract=v3_con,
            fault_hook=fault_hook,
        )
        brief_run_dir = Path(pub_manifest["run_dir"])
        verified_brief = verify_committed_v3_brief(brief_run_dir)
        if fault_hook is not None:
            fault_hook("after_brief_publish")

        # Step 7: Record formal 31-sector evaluation + companion 0-LLM Shadow ablation from day 1
        llm_posts = int(review_report.get("llm_posts_used", 0))
        eval_rec = None
        if not (rk == "shadow" and llm_posts > 0):
            eval_rec = record_evaluation(
                frozen=frozen,
                arms={FORMAL_ARM_ID: formal_rows},
                record_kind=rk,
                llm_posts_used=llm_posts,
                baseline_arm_id=FORMAL_ARM_ID,
                candidate_arm_id=None,
                ranking_version=FORMAL_TOP3_RANKING_VERSION,
                root=layout["root"],
                eval_db=layout["eval_db"],
                calendar=cal,
                v2_taxonomy=tax,
                v3_contract=v3_con,
            )
        if fault_hook is not None:
            fault_hook("after_formal_eval")

        shadow_info = None
        if do_shadow_ablation:
            shadow_run_id = _validate_safe_id(f"{clean_run_id}_shadow", "shadow_run_id")
            cand_fn = build_v3_shadow_candidate_fn(
                market_store=layout["market_db"],
                mode=shadow_candidate_mode,
                calendar=cal,
                record_kind="shadow",
            )
            sh_res = run_shadow_evaluation(
                run_id=shadow_run_id,
                trade_date=td,
                as_of_utc=cutoff_utc,
                root=layout["root"],
                market_db=layout["market_db"],
                event_db=layout["event_db"],
                eval_db=layout["eval_db"],
                candidate=shadow_candidate_mode,
                candidate_fn=cand_fn,
                record_kind="shadow",
                input_record_kind=in_rk,
                allow_backfill_replay=False,
                calendar=cal,
            )
            if str(sh_res["content_fingerprint"]) != frozen.content_fingerprint:
                raise Invalid("shadow_ablation_content_fingerprint_mismatch")
            shadow_info = {
                "shadow_run_id": shadow_run_id,
                "candidate_mode": shadow_candidate_mode,
                "llm_posts_used": 0,
                "eval_artifact_sha256": sh_res["eval_artifact_sha256"],
                "eval_json_path": sh_res["eval_json_path"],
            }

        # Step 8: Auto-register COMMITTED brief root in M3 ledger (formal & drill)
        m3_root_id = None
        if rk in ("formal", "drill"):
            reg = register_v3_brief(
                ledger_path=layout["correction_db"],
                brief_run_dir=brief_run_dir,
                clock=clock,
                v3_contract=v3_con,
            )
            m3_root_id = str(reg["root_id"])

        # Step 9: Persist COMPLETED receipt
        final_receipt = {
            "schema_version": V3_DAILY_SCHEMA_VERSION,
            "status": "COMPLETED",
            "recovered_from_interruption": False,
            "run_id": clean_run_id,
            "trade_date": td,
            "as_of_utc": cutoff_utc,
            "record_kind": rk,
            "input_record_kind": in_rk,
            "replay_tag": frozen.replay_tag,
            "anchor_eligible_for_forward_stats": bool(frozen.anchor_eligible_for_forward_stats),
            "taxonomy_version": frozen.taxonomy_version,
            "thresholds_sha256": cur_thresh,
            "v3_contract_fingerprint": cur_v3_fp,
            "content_fingerprint": frozen.content_fingerprint,
            "execution_mode": str(review_report["execution_mode"]),
            "transport_mode": str(review_report.get("transport_mode") or "unknown"),
            "ranking_version": FORMAL_TOP3_RANKING_VERSION,
            "llm_posts_used": int(review_report.get("llm_posts_used", 0)),
            "full_three_role_eligible": bool(review_report.get("full_three_role_eligible", False)),
            "collection_evidence": collection_evidence,
            "prior_runs_settled": len(settled_prior),
            "brief_run_dir": str(brief_run_dir),
            "brief_path": verified_brief["brief_path"],
            "brief_eval_path": verified_brief["eval_path"],
            "brief_sha256": str(verified_brief["manifest"]["brief_sha256"]),
            "brief_eval_sha256": str(verified_brief["manifest"]["eval_sha256"]),
            "formal_eval_sha256": (str(eval_rec["eval_artifact_sha256"]) if eval_rec else None),
            "formal_eval_json_path": (str(eval_rec["eval_json_path"]) if eval_rec else None),
            "formal_outcomes_json_path": (str(eval_rec["outcomes_json_path"]) if eval_rec else None),
            "shadow_ablation": shadow_info,
            "m3_root_id": m3_root_id,
            "policy_path": pol_path_str,
            "policy_digest": pol_obj.policy_digest,
            "completed_at_utc": normalize_utc_key(
                stamp(clock() if clock is not None else utc_now())
            ),
        }
        atomic_write_json(receipt_file, final_receipt)
        return final_receipt


def backfill_v3_daily(
    *,
    as_of_utc: str,
    data_dir: str | Path | None = None,
    record_kinds: Sequence[str] = ("formal", "shadow"),
    run_ids: Sequence[str] | None = None,
    trade_dates: Sequence[str] = (),
    history_json_path: str | Path | None = None,
    macro_csv_path: str | Path | None = None,
    history_record_kind: str = "formal",
    allow_network: bool = False,
    allow_backfill_replay: bool = False,
    local_table_by_date: dict[str, str | Path] | None = None,
    transport=None,
    akshare_python: str | Path | None = None,
    akshare_runner=None,
    calendar: TradingCalendar | None = None,
) -> dict[str, Any]:
    """Backfill historical market data (origin_kind=historical_backfill) and/or settle matured T+1/3/5 outcomes."""
    _assert_not_ci_network(allow_network)
    cutoff_utc = normalize_utc_key(as_of_utc)
    cal = calendar if calendar is not None else load_v3_calendar()
    layout = _resolve_root_layout(data_dir)
    hist_rk = _validate_record_kind(history_record_kind, "history_record_kind")

    market_backfill_out: dict[str, Any] | None = None
    history_json_out: dict[str, Any] | None = None
    macro_csv_out: dict[str, Any] | None = None

    if trade_dates or history_json_path is not None or macro_csv_path is not None:
        with V3MarketStore(layout["market_db"]) as m_store:
            if trade_dates:
                market_backfill_out = backfill_market_history(
                    store=m_store,
                    trade_dates=list(trade_dates),
                    record_kind=hist_rk,
                    received_at_utc=cutoff_utc,
                    allow_network=allow_network,
                    transport=transport,
                    akshare_python=akshare_python,
                    akshare_runner=akshare_runner,
                    local_table_by_date=local_table_by_date,
                    calendar=cal,
                )
            if history_json_path is not None:
                history_json_out = import_local_history_json(
                    store=m_store,
                    json_path=history_json_path,
                    record_kind=hist_rk,
                    received_at_utc=cutoff_utc,
                )
            if macro_csv_path is not None:
                macro_csv_out = import_local_macro_csv(
                    store=m_store,
                    csv_path=macro_csv_path,
                    record_kind=hist_rk,
                    received_at_utc=cutoff_utc,
                )

    settled_runs = _settle_existing_eval_runs(
        layout=layout,
        as_of_utc=cutoff_utc,
        record_kinds=record_kinds,
        run_ids=run_ids,
        allow_backfill_replay=allow_backfill_replay,
        calendar=cal,
    )
    return {
        "schema_version": V3_DAILY_SCHEMA_VERSION,
        "status": "OK",
        "as_of_utc": cutoff_utc,
        "market_backfill": market_backfill_out,
        "history_json_import": history_json_out,
        "macro_csv_import": macro_csv_out,
        "settled_runs_count": len(settled_runs),
        "settled_runs": settled_runs,
    }


def confirm_v3_events(
    *,
    data_dir: str | Path | None = None,
    record_kind: str = "formal",
    list_only: bool = False,
    include_resolved: bool = False,
    event_id: str | None = None,
    action: str | None = None,
    trade_date: str | None = None,
    as_of_utc: str | None = None,
    direction: str | None = None,
    impact_level: str | None = None,
    impact_sectors: Sequence[str] | None = None,
    actual_event_date: str | None = None,
    rescheduled_date: str | None = None,
    note: str = "",
    clock: Callable[[], datetime] | None = None,
) -> dict[str, Any]:
    """Thin wrapper over S2 human triage queue listing and confirm/cancel/reschedule decisions."""
    layout = _resolve_root_layout(data_dir)
    rk = _validate_record_kind(record_kind)
    if list_only or event_id is None:
        if not layout["event_db"].is_file():
            return {"status": "OK", "record_kind": rk, "queue_count": 0, "items": []}
        with V3EventStore.open_readonly(layout["event_db"]) as e_store:
            items = list_human_triage_queue(
                e_store,
                record_kind=rk,
                include_resolved=include_resolved,
            )
        return {"status": "OK", "record_kind": rk, "queue_count": len(items), "items": items}

    if not action or not trade_date:
        raise Invalid("confirm_requires_action_and_trade_date")
    # P1-2: Freeze a single clock instant when as_of_utc is omitted so default call never fails microsecond backdate check
    if as_of_utc is None:
        frozen_dt = clock() if clock is not None else utc_now()
        cutoff = normalize_utc_key(stamp(frozen_dt))
        eff_clock: Callable[[], datetime] | None = lambda: frozen_dt
    else:
        cutoff = normalize_utc_key(as_of_utc)
        eff_clock = clock

    with V3EventStore(layout["event_db"], clock=eff_clock) as e_store:
        ev_row = e_store.db.execute(
            "SELECT record_kind FROM v3_events WHERE event_id = ?",
            (event_id,),
        ).fetchone()
        if ev_row is None:
            raise Invalid(f"event_not_found:{event_id}")
        if str(ev_row["record_kind"]) != rk:
            raise Invalid(f"confirm_event_record_kind_mismatch:{ev_row['record_kind']}!={rk}")
        res = apply_human_event_decision(
            e_store,
            event_id=event_id,
            action=action,
            trade_date=trade_date,
            as_of_utc=cutoff,
            direction=direction,
            impact_level=impact_level,
            impact_sectors=impact_sectors,
            actual_event_date=actual_event_date,
            rescheduled_date=rescheduled_date,
            note=note,
        )
    return {"status": "OK", "record_kind": rk, "decision": res}


def correct_v3_brief(
    *,
    data_dir: str | Path | None = None,
    root_id: str,
    supersedes_revision_id: str | None = None,
    record_kind: str = "formal",
    public_summary_zh: str,
    factual_corrections: Sequence[Mapping[str, str]],
    sector_eval_revisions: Sequence[Mapping[str, Any]] = (),
    correction_run_id: str | None = None,
    dynamic_forbidden_tokens: Sequence[str] = (),
    is_drill: bool = False,
    drill_id: str | None = None,
    clock=None,
    v2_taxonomy: V2Taxonomy | None = None,
    v3_contract: V3ExtensionContract | None = None,
) -> dict[str, Any]:
    """Issue a zero-source M3 supersedes correction; when is_drill=True, enforce non-empty separated eval delta."""
    layout = _resolve_root_layout(data_dir)
    rk = _validate_record_kind(record_kind)
    if is_drill:
        if rk != "drill":
            raise Invalid(f"m3_drill_requires_drill_record_kind:{rk}")
        if not sector_eval_revisions:
            raise Invalid("m3_drill_requires_nonempty_sector_eval_revisions")
        # P1-3 pre-check BEFORE issuing correction: require effective level change vs latest prior effective level
        with V3CorrectionLedger.open_readonly(layout["correction_db"]) as ledger:
            root_row = ledger.db.execute(
                "SELECT record_kind, eval_path FROM v3_brief_roots WHERE root_id = ?",
                (root_id,),
            ).fetchone()
            if root_row is None:
                raise Invalid(f"brief_root_not_found:{root_id}")
            if str(root_row["record_kind"]) != "drill":
                raise Invalid(f"m3_drill_requires_drill_record_kind:{root_row['record_kind']}")
            orig_eval_doc = _read_json_file(Path(str(root_row["eval_path"])), "drill_original_eval")
            eff_lvl_by_sec = {
                str(r["sector_code"]): str(r["final_level"])
                for r in (orig_eval_doc.get("sector_rows_31") or ())
            }
            for prow in ledger.db.execute(
                "SELECT sector_code, corrected_final_level FROM v3_correction_eval_deltas WHERE root_id = ? ORDER BY delta_id ASC",
                (root_id,),
            ).fetchall():
                eff_lvl_by_sec[str(prow["sector_code"])] = str(prow["corrected_final_level"])
        has_effective_change = any(
            eff_lvl_by_sec.get(str(r.get("sector_code") or "")) != str(r.get("corrected_final_level") or "")
            for r in sector_eval_revisions
        )
        if not has_effective_change:
            raise Invalid("m3_drill_requires_effective_level_change")

    sup_id = supersedes_revision_id
    if sup_id is None:
        with V3CorrectionLedger.open_readonly(layout["correction_db"]) as ledger:
            latest = ledger.db.execute(
                "SELECT revision_id FROM v3_correction_revisions WHERE root_id = ? ORDER BY chain_seq DESC LIMIT 1",
                (root_id,),
            ).fetchone()
            sup_id = str(latest["revision_id"]) if latest is not None else root_id

    issued = issue_v3_correction(
        ledger_path=layout["correction_db"],
        root_id=root_id,
        supersedes_revision_id=sup_id,
        output_dir=layout["corrections_dir"],
        record_kind=rk,
        public_summary_zh=public_summary_zh,
        factual_corrections=factual_corrections,
        sector_eval_revisions=sector_eval_revisions,
        correction_run_id=correction_run_id,
        dynamic_forbidden_tokens=dynamic_forbidden_tokens,
        clock=clock,
        v2_taxonomy=v2_taxonomy,
        v3_contract=v3_contract,
    )
    chain = verify_v3_correction_chain(ledger_path=layout["correction_db"], root_id=root_id)
    separation = query_correction_eval_separation(ledger_path=layout["correction_db"], root_id=root_id)

    drill_record: dict[str, Any] | None = None
    if is_drill:
        deltas = [
            d
            for d in (separation.get("corrected_eval_deltas") or ())
            if str(d.get("revision_id")) == str(issued.get("revision_id"))
        ]
        effective_deltas = [
            d
            for d in deltas
            if str(d.get("original_final_level") or "") != str(d.get("corrected_final_level") or "")
        ]
        if not issued.get("corrected_eval_sha256") or not deltas:
            raise Invalid("m3_drill_separated_eval_not_verified")
        if not effective_deltas:
            raise Invalid("m3_drill_requires_effective_level_change")
        if int(issued.get("reminder_acks_written", -1)) != 0:
            raise Invalid("m3_drill_must_write_zero_acks")

        clean_drill_id = _validate_safe_id(
            drill_id or f"drill-{issued['revision_id']}", "drill_id"
        )
        drill_record = {
            "schema_version": V3_DAILY_SCHEMA_VERSION,
            "drill_id": clean_drill_id,
            "record_kind": "drill",
            "root_id": root_id,
            "revision_id": issued["revision_id"],
            "supersedes_revision_id": issued["supersedes_revision_id"],
            "original_eval_sha256": separation["original_eval_sha256"],
            "corrected_eval_sha256": issued["corrected_eval_sha256"],
            "sector_eval_delta_count": len(sector_eval_revisions),
            "reminder_acks_written": 0,
            "chain_verified": bool(chain.get("verified")),
            "verified_at_utc": normalize_utc_key(
                stamp(clock() if clock is not None else utc_now())
            ),
        }
        with advisory_file_lock(_daily_lock_path(layout, "drill", clean_drill_id)):
            atomic_write_json(_drill_path(layout, clean_drill_id), drill_record)

    return {
        "schema_version": V3_DAILY_SCHEMA_VERSION,
        "status": "OK",
        "issued": issued,
        "chain_verification": chain,
        "eval_separation": separation,
        "drill_record": drill_record,
    }


def record_v3_signoff(
    *,
    run_id: str,
    verdict: str,
    reviewer: str,
    notes: str = "",
    record_kind: str = "formal",
    data_dir: str | Path | None = None,
    signed_at_utc: str | None = None,
    expected_thresholds_sha256: str | None = None,
    expected_v3_contract_fingerprint: str | None = None,
    v2_contract: V2Contract | None = None,
    v2_taxonomy: V2Taxonomy | None = None,
    v3_contract: V3ExtensionContract | None = None,
) -> dict[str, Any]:
    """Verify COMMITTED brief artifacts and record hash-bound human signoff separately from eval_outcomes.json."""
    clean_run_id = _validate_safe_id(run_id, "run_id")
    rk = _validate_record_kind(record_kind)
    clean_verdict = text(verdict, "verdict", 32).strip().lower()
    if clean_verdict not in _VALID_SIGNOFF_VERDICTS:
        raise Invalid(f"invalid_signoff_verdict:{clean_verdict}")
    clean_reviewer = text(reviewer, "reviewer", 80).strip()
    clean_notes = text(notes, "notes", 500).strip() if notes else ""

    tax = v2_taxonomy if v2_taxonomy is not None else load_v2_taxonomy()
    v2_con = v2_contract if v2_contract is not None else load_v2_contract()
    v3_con = (
        v3_contract
        if v3_contract is not None
        else load_v3_extension_contract(v2_contract=v2_con, v2_taxonomy=tax)
    )
    cur_thresh = expected_thresholds_sha256 or current_thresholds_sha256(v2_con)
    cur_v3_fp = expected_v3_contract_fingerprint or v3_contract_fingerprint(
        v2_contract=v2_con,
        v2_taxonomy=tax,
        v3_contract=v3_con,
    )

    layout = _resolve_root_layout(data_dir)
    receipt = _read_json_file(_receipt_path(layout, rk, clean_run_id), "v3_daily_receipt")
    if receipt.get("status") != "COMPLETED":
        raise Invalid(f"cannot_signoff_incomplete_run:{receipt.get('status')}")
    brief_run_dir = Path(receipt["brief_run_dir"])
    verified = verify_committed_v3_brief(brief_run_dir)
    brief_eval = _read_json_file(Path(verified["eval_path"]), "committed_brief_eval")

    if str(brief_eval.get("run_id")) != clean_run_id or str(brief_eval.get("record_kind")) != rk:
        raise Invalid("signoff_brief_identity_mismatch")
    if str(brief_eval.get("thresholds_sha256")) != cur_thresh:
        raise Invalid("signoff_thresholds_sha256_mismatch")
    if str(brief_eval.get("v3_contract_fingerprint")) != cur_v3_fp:
        raise Invalid("signoff_v3_contract_fingerprint_mismatch")
    if str(verified["manifest"]["brief_sha256"]) != str(receipt["brief_sha256"]):
        raise Invalid("signoff_receipt_brief_sha_mismatch")
    if str(verified["manifest"]["eval_sha256"]) != str(receipt["brief_eval_sha256"]):
        raise Invalid("signoff_receipt_eval_sha_mismatch")

    ts = normalize_utc_key(signed_at_utc) if signed_at_utc else normalize_utc_key(stamp(utc_now()))
    signoff_doc = {
        "schema_version": V3_DAILY_SCHEMA_VERSION,
        "run_id": clean_run_id,
        "record_kind": rk,
        "trade_date": str(brief_eval["trade_date"]),
        "as_of_utc": str(brief_eval["as_of_utc"]),
        "verdict": clean_verdict,
        "reviewer": clean_reviewer,
        "notes": clean_notes,
        "signed_at_utc": ts,
        "brief_sha256": str(verified["manifest"]["brief_sha256"]),
        "brief_eval_sha256": str(verified["manifest"]["eval_sha256"]),
        "thresholds_sha256": cur_thresh,
        "v3_contract_fingerprint": cur_v3_fp,
        "content_fingerprint": str(brief_eval["content_fingerprint"]),
    }
    so_path = _signoff_path(layout, rk, clean_run_id)
    with advisory_file_lock(_daily_lock_path(layout, f"signoff_{rk}", clean_run_id)):
        atomic_write_json(so_path, signoff_doc)
    return {**signoff_doc, "signoff_path": str(so_path)}


def _inspect_formal_receipt_eligibility(
    *,
    receipt: Mapping[str, Any],
    expected_run_id: str,
    as_of_utc: str,
    layout: Mapping[str, Path],
    expected_thresholds_sha256: str,
    expected_v3_contract_fingerprint: str,
) -> dict[str, Any]:
    """Re-verify immutable disk artifacts, identity binding, PIT cutoff, live transport/collection, and signoff."""
    run_id = str(receipt.get("run_id") or "")
    trade_date = str(receipt.get("trade_date") or "")
    receipt_as_of = str(receipt.get("as_of_utc") or "")
    reasons_track1: list[str] = []
    reasons_track2: list[str] = []

    if run_id != expected_run_id:
        reasons_track1.append(f"receipt_filename_run_id_mismatch:{run_id}!={expected_run_id}")
        reasons_track2.append(f"receipt_filename_run_id_mismatch:{run_id}!={expected_run_id}")
    if receipt.get("status") != "COMPLETED":
        reasons_track1.append(f"receipt_not_completed:{receipt.get('status')}")
        reasons_track2.append(f"receipt_not_completed:{receipt.get('status')}")
    if str(receipt.get("record_kind") or "") != "formal":
        reasons_track1.append("non_formal_record_kind")
        reasons_track2.append("non_formal_record_kind")

    brief_verified = False
    brief_eval: dict[str, Any] = {}
    brief_manifest: dict[str, Any] = {}
    verified_trade_date = ""
    verified_as_of = ""
    try:
        verified = verify_committed_v3_brief(Path(str(receipt["brief_run_dir"])))
        brief_manifest = dict(verified["manifest"])
        brief_eval = _read_json_file(Path(verified["eval_path"]), "committed_brief_eval")
        verified_trade_date = str(brief_eval.get("trade_date") or "")
        verified_as_of = normalize_utc_key(str(brief_eval.get("as_of_utc") or ""))
        brief_verified = True
    except (Invalid, KeyError, OSError) as exc:
        msg = f"brief_verification_failed:{exc}"
        reasons_track1.append(msg)
        reasons_track2.append(msg)

    if brief_verified:
        # P1-4: Bind receipt identity strictly to hash-verified brief.eval.json (prevents trade_date cloning)
        if (
            str(brief_eval.get("run_id")) != run_id
            or str(brief_eval.get("record_kind")) != "formal"
            or verified_trade_date != trade_date
            or (not receipt_as_of or normalize_utc_key(receipt_as_of) != verified_as_of)
        ):
            reasons_track1.append("receipt_brief_identity_mismatch")
            reasons_track2.append("receipt_brief_identity_mismatch")
        # P1-5: Enforce summary PIT cutoff against brief as_of_utc AND receipt completed_at_utc
        if verified_as_of > as_of_utc:
            reasons_track1.append("run_after_summary_as_of_utc")
            reasons_track2.append("run_after_summary_as_of_utc")
        completed_raw = receipt.get("completed_at_utc")
        if completed_raw is not None and str(completed_raw).strip():
            if normalize_utc_key(str(completed_raw)) > as_of_utc:
                reasons_track1.append("receipt_completed_after_summary_as_of_utc")
                reasons_track2.append("receipt_completed_after_summary_as_of_utc")

        if str(brief_manifest.get("brief_sha256")) != str(receipt.get("brief_sha256")):
            reasons_track1.append("brief_sha256_mismatch")
            reasons_track2.append("brief_sha256_mismatch")
        if str(brief_manifest.get("eval_sha256")) != str(receipt.get("brief_eval_sha256")):
            reasons_track1.append("brief_eval_sha256_mismatch")
            reasons_track2.append("brief_eval_sha256_mismatch")
        if str(brief_eval.get("thresholds_sha256")) != expected_thresholds_sha256:
            reasons_track1.append("thresholds_sha256_mismatch")
            reasons_track2.append("thresholds_sha256_mismatch")
        if str(brief_eval.get("v3_contract_fingerprint")) != expected_v3_contract_fingerprint:
            reasons_track1.append("v3_contract_fingerprint_mismatch")
            reasons_track2.append("v3_contract_fingerprint_mismatch")
        if str(brief_eval.get("replay_tag") or "") != "point_in_time":
            reasons_track1.append(f"replay_contaminated:{brief_eval.get('replay_tag')}")
            reasons_track2.append(f"replay_contaminated:{brief_eval.get('replay_tag')}")
        if not bool(receipt.get("anchor_eligible_for_forward_stats", False)):
            reasons_track1.append("anchor_not_eligible_for_forward_stats")
            reasons_track2.append("anchor_not_eligible_for_forward_stats")

        # Real live DeepSeek transport & live network collection checks (prevents mock/offline masquerading)
        t_mode = str(brief_eval.get("transport_mode") or "unknown")
        if t_mode != "live_deepseek":
            reasons_track1.append(f"non_live_transport:{t_mode}")
            reasons_track2.append(f"non_live_transport:{t_mode}")
        coll = receipt.get("collection_evidence") or {}
        if not bool(coll.get("live_network_collected", False)):
            reasons_track1.append("missing_live_network_collection_evidence")
            reasons_track2.append("missing_live_network_collection_evidence")

        # Track 1 strict dual-review + Role 0 non-skip eligibility
        exec_mode = str(brief_eval.get("execution_mode") or "")
        if exec_mode != "v3_three_role_adjudicated":
            reasons_track1.append(f"degraded_or_non_adjudicated_mode:{exec_mode}")
        if not bool(brief_eval.get("full_three_role_eligible", False)):
            reasons_track1.append("role0_skipped_or_incomplete_three_role")

        # Track 1 human signoff hash, date, identity, and PIT cutoff verification
        so_path = _signoff_path(layout, "formal", run_id)
        if not so_path.is_file():
            reasons_track1.append("missing_human_signoff")
        else:
            try:
                so = _read_json_file(so_path, "v3_signoff")
                if str(so.get("verdict")) != "approved":
                    reasons_track1.append(f"signoff_not_approved:{so.get('verdict')}")
                so_signed = normalize_utc_key(str(so.get("signed_at_utc") or ""))
                if so_signed > as_of_utc:
                    reasons_track1.append("signoff_after_summary_as_of_utc")
                if (
                    str(so.get("run_id")) != run_id
                    or str(so.get("record_kind")) != "formal"
                    or str(so.get("trade_date")) != verified_trade_date
                    or str(so.get("content_fingerprint")) != str(brief_eval.get("content_fingerprint"))
                    or str(so.get("brief_sha256")) != str(brief_manifest.get("brief_sha256"))
                    or str(so.get("brief_eval_sha256")) != str(brief_manifest.get("eval_sha256"))
                    or str(so.get("thresholds_sha256")) != expected_thresholds_sha256
                    or str(so.get("v3_contract_fingerprint")) != expected_v3_contract_fingerprint
                ):
                    reasons_track1.append("signoff_hash_binding_mismatch")
            except Invalid as exc:
                reasons_track1.append(f"signoff_unreadable:{exc}")

    return {
        "run_id": run_id,
        "trade_date": verified_trade_date if brief_verified else trade_date,
        "as_of_utc": verified_as_of if brief_verified else receipt_as_of,
        "track1_eligible": len(reasons_track1) == 0,
        "track1_ineligible_reasons": reasons_track1,
        "track2_eligible": len(reasons_track2) == 0,
        "track2_ineligible_reasons": reasons_track2,
    }


def _longest_consecutive_trading_streak(
    eligible_dates: set[str],
    calendar: TradingCalendar,
) -> tuple[int, list[str]]:
    """Compute longest calendar-consecutive trading-day streak (deduplicated per date; breaks on missing/degraded days)."""
    if not eligible_dates:
        return 0, []
    best_streak: list[str] = []
    cur_streak: list[str] = []
    for td in sorted(calendar.trading_days):
        if td in eligible_dates:
            cur_streak.append(td)
            if len(cur_streak) > len(best_streak):
                best_streak = list(cur_streak)
        else:
            cur_streak = []
    return len(best_streak), best_streak


def _verify_controlled_drills(
    layout: Mapping[str, Path],
    *,
    as_of_utc: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    valid_drills: list[dict[str, Any]] = []
    invalid_drills: list[dict[str, Any]] = []
    drills_dir = layout["drills_dir"]
    if not drills_dir.is_dir() or not layout["correction_db"].is_file():
        return valid_drills, invalid_drills
    for p in sorted(drills_dir.glob("*.drill.json")):
        try:
            doc = _read_json_file(p, "drill_record")
            if str(doc.get("record_kind")) != "drill":
                raise Invalid("drill_record_not_drill_kind")
            verified_ts = normalize_utc_key(str(doc.get("verified_at_utc") or ""))
            if verified_ts > as_of_utc:
                raise Invalid("drill_after_summary_as_of_utc")
            root_id = str(doc["root_id"])
            chain = verify_v3_correction_chain(ledger_path=layout["correction_db"], root_id=root_id)
            if not chain.get("verified") or str(chain.get("record_kind")) != "drill":
                raise Invalid("drill_chain_not_verified")
            sep = query_correction_eval_separation(ledger_path=layout["correction_db"], root_id=root_id)
            rev_id = str(doc["revision_id"])
            all_deltas = list(sep.get("corrected_eval_deltas") or ())
            # Compute effective level BEFORE rev_id so repeated zero-delta revisions cannot spoof effective change (P1-3)
            eff_before_rev = {
                str(r["sector_code"]): str(r["final_level"])
                for r in (sep.get("original_sector_rows_31") or ())
            }
            rev_deltas: list[dict[str, Any]] = []
            seen_target_rev = False
            for d in all_deltas:
                if str(d.get("revision_id")) == rev_id:
                    seen_target_rev = True
                    rev_deltas.append(d)
                elif not seen_target_rev:
                    eff_before_rev[str(d["sector_code"])] = str(d["corrected_final_level"])
            effective_deltas = [
                d
                for d in rev_deltas
                if eff_before_rev.get(str(d.get("sector_code") or "")) != str(d.get("corrected_final_level") or "")
            ]
            with V3CorrectionLedger.open_readonly(layout["correction_db"]) as ledger:
                rev_row = ledger.db.execute(
                    "SELECT corrected_eval_sha256, issued_at_utc FROM v3_correction_revisions WHERE root_id = ? AND revision_id = ?",
                    (root_id, rev_id),
                ).fetchone()
            if rev_row is None or not rev_row["corrected_eval_sha256"] or not rev_deltas:
                raise Invalid("drill_missing_nonempty_separated_eval")
            if not effective_deltas:
                raise Invalid("m3_drill_requires_effective_level_change")
            if normalize_utc_key(str(rev_row["issued_at_utc"])) > as_of_utc:
                raise Invalid("drill_revision_after_summary_as_of_utc")
            if int(doc.get("reminder_acks_written", -1)) != 0:
                raise Invalid("drill_nonzero_acks")
            valid_drills.append(
                {
                    "drill_id": str(doc["drill_id"]),
                    "root_id": root_id,
                    "revision_id": rev_id,
                    "sector_eval_delta_count": len(effective_deltas),
                }
            )
        except (Invalid, KeyError) as exc:
            invalid_drills.append({"file": p.name, "reason": str(exc)})
    return valid_drills, invalid_drills


def _check_ci_attestation(
    layout: Mapping[str, Path],
    *,
    as_of_utc: str,
    expected_head_sha: str | None = None,
) -> dict[str, Any]:
    att_path = layout["ci_attestation_path"]
    if not att_path.is_file():
        return {"verified": False, "reason": "dual_os_ci_attestation_missing", "attestation": None}
    try:
        doc = _read_json_file(att_path, "ci_attestations")
    except Invalid as exc:
        return {"verified": False, "reason": str(exc), "attestation": None}
    atts = doc.get("attestations") or {}
    # P1-6: Default-bind strictly to exact 40-char current repo HEAD SHA (no 7-char prefix matching)
    target_sha = (
        expected_head_sha.strip().lower()
        if expected_head_sha is not None and expected_head_sha.strip()
        else _resolve_repo_head_sha()
    )
    if not target_sha or not _SAFE_SHA_RE.fullmatch(target_sha):
        return {"verified": False, "reason": "cannot_determine_current_head_sha", "attestation": None}

    matched_entry: dict[str, Any] | None = atts.get(target_sha)
    if matched_entry is None:
        return {"verified": False, "reason": "matching_head_sha_ci_attestation_missing", "attestation": None}
    rec_ts = normalize_utc_key(str(matched_entry.get("recorded_at_utc") or ""))
    if rec_ts > as_of_utc:
        return {"verified": False, "reason": "ci_attestation_after_summary_as_of_utc", "attestation": matched_entry}
    ok = (
        str(matched_entry.get("ubuntu_24_04")).lower() == "success"
        and str(matched_entry.get("windows_2022")).lower() == "success"
    )
    return {
        "verified": ok,
        "reason": None if ok else "dual_os_ci_not_both_success",
        "attestation": matched_entry,
    }


def _collect_track2_matured_t5_samples(
    eval_db: Path,
    *,
    as_of_utc: str,
    eligible_formal_run_ids: set[str],
) -> dict[str, Any]:
    """Count deduplicated (trade_date, sector_code) matured T+5 directional formal samples strictly for live formal runs."""
    if not eval_db.is_file() or not eligible_formal_run_ids:
        return {
            "dedup_t5_directional_count": 0,
            "samples": [],
            "buy_count": 0,
            "sell_count": 0,
            "hit_count": 0,
        }
    cutoff_utc = normalize_utc_key(as_of_utc)
    with V3EvaluationStore.open_readonly(eval_db) as store:
        rows = store.db.execute(
            """
            SELECT r.trade_date, r.created_at_utc, r.run_id, s.arm_id, s.sector_code,
                   s.final_level, s.directional_side, o.buy_confusion, o.sell_confusion,
                   o.excess_return, o.settled_at_utc
            FROM formal_eval_outcomes AS o
            JOIN formal_eval_sector_rows AS s
              ON o.run_id = s.run_id AND o.arm_id = s.arm_id AND o.sector_code = s.sector_code
            JOIN formal_eval_runs AS r
              ON o.run_id = r.run_id
            WHERE o.horizon = 5
              AND o.status = 'available'
              AND o.eligible_for_forward_stats = 1
              AND r.replay_tag = 'point_in_time'
              AND r.anchor_eligible_for_forward_stats = 1
              AND s.arm_id = ?
              AND s.in_top3 = 1
              AND s.directional_side IN ('buy', 'sell')
              AND o.settled_at_utc IS NOT NULL
              AND r.as_of_utc <= ?
              AND o.settled_at_utc >= r.as_of_utc
              AND o.settled_at_utc <= ?
            ORDER BY r.trade_date ASC, r.created_at_utc ASC, r.run_id ASC, s.sector_code ASC
            """,
            (FORMAL_ARM_ID, cutoff_utc, cutoff_utc),
        ).fetchall()

    seen: set[tuple[str, str]] = set()
    samples: list[dict[str, Any]] = []
    buy_cnt = sell_cnt = hit_cnt = 0
    for row in rows:
        rid = str(row["run_id"])
        if rid not in eligible_formal_run_ids:
            continue
        key = (str(row["trade_date"]), str(row["sector_code"]))
        if key in seen:
            continue
        seen.add(key)
        side = str(row["directional_side"])
        hit = (side == "buy" and row["buy_confusion"] == "TP") or (
            side == "sell" and row["sell_confusion"] == "TP"
        )
        if side == "buy":
            buy_cnt += 1
        else:
            sell_cnt += 1
        if hit:
            hit_cnt += 1
        samples.append(
            {
                "trade_date": key[0],
                "sector_code": key[1],
                "run_id": rid,
                "final_level": str(row["final_level"]),
                "directional_side": side,
                "excess_return": row["excess_return"],
                "hit": hit,
                "settled_at_utc": str(row["settled_at_utc"]),
            }
        )
    return {
        "dedup_t5_directional_count": len(samples),
        "buy_count": buy_cnt,
        "sell_count": sell_cnt,
        "hit_count": hit_cnt,
        "samples": samples,
    }


def _compute_ablation_overview(
    eval_db: Path,
    *,
    as_of_utc: str,
    eligible_formal_run_ids: set[str],
    shadow_run_ids_by_formal: Mapping[str, str],
    v3_contract: V3ExtensionContract,
) -> dict[str, Any]:
    """Compare formal V3 vs 0-LLM V2 baseline & 0-LLM V3 candidate on common matured sector-horizon samples."""
    horizons = tuple(int(h) for h in v3_contract.evaluation["horizons"])
    fn_buckets = tuple(str(b) for b in v3_contract.evaluation["false_negative_attribution_buckets"])
    empty_out = {
        "formal_runs_evaluated": 0,
        "shadow_pairs_matched": 0,
        "ablation_ready": False,
        "formal_31_sector_totals": {},
        "common_matured_shadow_comparison": {},
    }
    if not eval_db.is_file() or not eligible_formal_run_ids:
        return empty_out

    cutoff_utc = normalize_utc_key(as_of_utc)
    formal_totals: dict[str, Any] = {}
    shadow_comp: dict[str, Any] = {}

    for h in horizons:
        formal_totals[f"T+{h}"] = {
            side: {
                "tp": 0,
                "fp": 0,
                "tn": 0,
                "fn": 0,
                "fpr": None,
                "fnr": None,
                "fn_attribution": {b: 0 for b in fn_buckets},
                "directional_excess_values": [],
            }
            for side in ("buy", "sell")
        }
        shadow_comp[f"T+{h}"] = {
            "common_settled_pairs": 0,
            "v3_formal": {"buy_tp": 0, "buy_fp": 0, "buy_fn": 0, "sell_tp": 0, "sell_fp": 0, "sell_fn": 0},
            "v2_baseline_0llm": {"buy_tp": 0, "buy_fp": 0, "buy_fn": 0, "sell_tp": 0, "sell_fp": 0, "sell_fn": 0},
            "v3_candidate_0llm": {"buy_tp": 0, "buy_fp": 0, "buy_fn": 0, "sell_tp": 0, "sell_fp": 0, "sell_fn": 0},
        }

    matched_pairs = 0
    formal_seen_runs: set[str] = set()
    with V3EvaluationStore.open_readonly(eval_db) as store:
        for rid in sorted(eligible_formal_run_ids):
            f_rows = store.db.execute(
                """
                SELECT s.sector_code, s.in_top3, s.directional_side,
                       o.horizon, o.buy_confusion, o.sell_confusion,
                       o.buy_fn_bucket, o.sell_fn_bucket, o.excess_return
                FROM formal_eval_outcomes AS o
                JOIN formal_eval_sector_rows AS s
                  ON o.run_id = s.run_id AND o.arm_id = s.arm_id AND o.sector_code = s.sector_code
                JOIN formal_eval_runs AS r
                  ON o.run_id = r.run_id
                WHERE o.run_id = ?
                  AND s.arm_id = ?
                  AND o.status = 'available'
                  AND o.eligible_for_forward_stats = 1
                  AND r.replay_tag = 'point_in_time'
                  AND r.anchor_eligible_for_forward_stats = 1
                  AND o.settled_at_utc IS NOT NULL
                  AND o.settled_at_utc >= r.as_of_utc
                  AND o.settled_at_utc <= ?
                """,
                (rid, FORMAL_ARM_ID, cutoff_utc),
            ).fetchall()
            if f_rows:
                formal_seen_runs.add(rid)
            f_map: dict[tuple[int, str], sqlite3.Row] = {}
            for fr in f_rows:
                h = int(fr["horizon"])
                hkey = f"T+{h}"
                if hkey not in formal_totals:
                    continue
                f_map[(h, str(fr["sector_code"]))] = fr
                for side in ("buy", "sell"):
                    ccol = "buy_confusion" if side == "buy" else "sell_confusion"
                    bcol = "buy_fn_bucket" if side == "buy" else "sell_fn_bucket"
                    bucket_dict = formal_totals[hkey][side]
                    cval = fr[ccol]
                    if cval in ("TP", "FP", "TN", "FN"):
                        bucket_dict[cval.lower()] += 1
                    if cval == "FN" and fr[bcol] in bucket_dict["fn_attribution"]:
                        bucket_dict["fn_attribution"][str(fr[bcol])] += 1
                    if fr["in_top3"] and fr["directional_side"] == side:
                        ex = _decimal_opt(fr["excess_return"])
                        if ex is not None:
                            bucket_dict["directional_excess_values"].append(
                                ex if side == "buy" else -ex
                            )

            f_run = store.db.execute(
                "SELECT content_fingerprint FROM formal_eval_runs WHERE run_id = ?",
                (rid,),
            ).fetchone()
            sh_id = shadow_run_ids_by_formal.get(rid)
            if not sh_id or f_run is None:
                continue
            sh_run = store.db.execute(
                "SELECT baseline_arm_id, candidate_arm_id, as_of_utc, content_fingerprint FROM shadow_eval_runs WHERE run_id = ?",
                (sh_id,),
            ).fetchone()
            if sh_run is None or str(sh_run["content_fingerprint"]) != str(f_run["content_fingerprint"]):
                continue
            b_arm = str(sh_run["baseline_arm_id"])
            c_arm = sh_run["candidate_arm_id"]
            if not c_arm or str(c_arm) == b_arm:
                continue
            s_rows = store.db.execute(
                """
                SELECT o.arm_id, o.sector_code, o.horizon, o.buy_confusion, o.sell_confusion
                FROM shadow_eval_outcomes AS o
                JOIN shadow_eval_runs AS r ON o.run_id = r.run_id
                WHERE o.run_id = ?
                  AND o.status = 'available'
                  AND r.replay_tag = 'point_in_time'
                  AND o.settled_at_utc IS NOT NULL
                  AND o.settled_at_utc >= r.as_of_utc
                  AND o.settled_at_utc <= ?
                """,
                (sh_id, cutoff_utc),
            ).fetchall()
            if not s_rows:
                continue
            s_by_arm: dict[tuple[str, int, str], sqlite3.Row] = {
                (str(r["arm_id"]), int(r["horizon"]), str(r["sector_code"])): r for r in s_rows
            }
            pair_hit = False
            for (h, sc), fr in f_map.items():
                br = s_by_arm.get((b_arm, h, sc))
                cr = s_by_arm.get((str(c_arm), h, sc))
                # P1-7: Require ALL THREE arms (formal + baseline + candidate) to have common matured outcomes
                if br is None or cr is None:
                    continue
                pair_hit = True
                slot = shadow_comp[f"T+{h}"]
                slot["common_settled_pairs"] += 1
                for arm_label, rec in (
                    ("v3_formal", fr),
                    ("v2_baseline_0llm", br),
                    ("v3_candidate_0llm", cr),
                ):
                    if rec is None:
                        continue
                    for side in ("buy", "sell"):
                        cval = rec["buy_confusion" if side == "buy" else "sell_confusion"]
                        if cval in ("TP", "FP", "FN"):
                            slot[arm_label][f"{side}_{cval.lower()}"] += 1
            if pair_hit:
                matched_pairs += 1

    # Finalize rates & clean temporary decimal lists
    for hkey, side_map in formal_totals.items():
        for side, stats in side_map.items():
            stats["fpr"] = _rate_str_or_none(stats["fp"], stats["fp"] + stats["tn"])
            stats["fnr"] = _rate_str_or_none(stats["fn"], stats["tp"] + stats["fn"])
            vals = stats.pop("directional_excess_values")
            stats["directional_sample_count"] = len(vals)
            stats["mean_signed_excess_return"] = _mean_decimal_str(vals)

    return {
        "formal_runs_evaluated": len(formal_seen_runs),
        "shadow_pairs_matched": matched_pairs,
        "ablation_ready": matched_pairs > 0 and shadow_comp.get("T+5", {}).get("common_settled_pairs", 0) > 0,
        "formal_31_sector_totals": formal_totals,
        "common_matured_shadow_comparison": shadow_comp,
    }


def summarize_v3_acceptance(
    *,
    data_dir: str | Path | None = None,
    as_of_utc: str | None = None,
    expected_thresholds_sha256: str | None = None,
    expected_v3_contract_fingerprint: str | None = None,
    expected_ci_head_sha: str | None = None,
    calendar: TradingCalendar | None = None,
    v2_contract: V2Contract | None = None,
    v2_taxonomy: V2Taxonomy | None = None,
    v3_contract: V3ExtensionContract | None = None,
) -> dict[str, Any]:
    """Read-only dual-track acceptance readiness dashboard (Track 1 Engineering Closed + Track 2 Research Validated)."""
    tax = v2_taxonomy if v2_taxonomy is not None else load_v2_taxonomy()
    v2_con = v2_contract if v2_contract is not None else load_v2_contract()
    v3_con = (
        v3_contract
        if v3_contract is not None
        else load_v3_extension_contract(v2_contract=v2_con, v2_taxonomy=tax)
    )
    cal = calendar if calendar is not None else load_v3_calendar()
    layout = _resolve_root_layout(data_dir)
    cutoff_utc = (
        normalize_utc_key(as_of_utc) if as_of_utc is not None else normalize_utc_key(stamp(utc_now()))
    )
    exp_thresh = expected_thresholds_sha256 or current_thresholds_sha256(v2_con)
    exp_v3_fp = expected_v3_contract_fingerprint or v3_contract_fingerprint(
        v2_contract=v2_con,
        v2_taxonomy=tax,
        v3_contract=v3_con,
    )

    acc = v3_con.acceptance
    req_t1_days = int(acc["track1_min_consecutive_formal_dual_review_days"])
    req_t1_drills = int(acc["track1_min_controlled_m3_drills"])
    req_t2_days = int(acc["track2_min_live_days"])
    req_t2_samples = int(acc["track2_min_dedup_matured_t5_direction_samples"])

    formal_receipts_dir = layout["receipts_dir"] / "formal"
    inspected_runs: list[dict[str, Any]] = []
    shadow_map: dict[str, str] = {}
    if formal_receipts_dir.is_dir():
        for p in sorted(formal_receipts_dir.glob("*.receipt.json")):
            expected_rid = p.name[: -len(".receipt.json")]
            try:
                rec = _read_json_file(p, "v3_daily_receipt")
            except Invalid as exc:
                inspected_runs.append(
                    {
                        "run_id": expected_rid,
                        "trade_date": "",
                        "as_of_utc": "",
                        "track1_eligible": False,
                        "track1_ineligible_reasons": [str(exc)],
                        "track2_eligible": False,
                        "track2_ineligible_reasons": [str(exc)],
                    }
                )
                continue
            info = _inspect_formal_receipt_eligibility(
                receipt=rec,
                expected_run_id=expected_rid,
                as_of_utc=cutoff_utc,
                layout=layout,
                expected_thresholds_sha256=exp_thresh,
                expected_v3_contract_fingerprint=exp_v3_fp,
            )
            inspected_runs.append(info)
            sh_info = rec.get("shadow_ablation")
            if isinstance(sh_info, Mapping) and sh_info.get("shadow_run_id"):
                shadow_map[info["run_id"]] = str(sh_info["shadow_run_id"])

    # Track 1 calculations
    t1_dates = {r["trade_date"] for r in inspected_runs if r["track1_eligible"] and r["trade_date"]}
    streak_len, streak_dates = _longest_consecutive_trading_streak(t1_dates, cal)
    valid_drills, invalid_drills = _verify_controlled_drills(layout, as_of_utc=cutoff_utc)
    ci_status = _check_ci_attestation(
        layout,
        as_of_utc=cutoff_utc,
        expected_head_sha=expected_ci_head_sha,
    )

    t1_gaps: list[str] = []
    if streak_len < req_t1_days:
        t1_gaps.append(f"consecutive_formal_live_days:{streak_len}/{req_t1_days}")
    if len(valid_drills) < req_t1_drills:
        t1_gaps.append(f"controlled_m3_drills:{len(valid_drills)}/{req_t1_drills}")
    if not ci_status["verified"]:
        t1_gaps.append(str(ci_status["reason"] or "dual_os_ci_unverified"))
    track1_closed = len(t1_gaps) == 0

    # Track 2 calculations
    t2_runs = [r for r in inspected_runs if r["track2_eligible"]]
    t2_run_ids = {r["run_id"] for r in t2_runs}
    t2_dates = sorted({r["trade_date"] for r in t2_runs if r["trade_date"]})
    t2_samples = _collect_track2_matured_t5_samples(
        layout["eval_db"],
        as_of_utc=cutoff_utc,
        eligible_formal_run_ids=t2_run_ids,
    )
    ablation = _compute_ablation_overview(
        layout["eval_db"],
        as_of_utc=cutoff_utc,
        eligible_formal_run_ids=t2_run_ids,
        shadow_run_ids_by_formal=shadow_map,
        v3_contract=v3_con,
    )
    t2_gaps: list[str] = []
    if len(t2_dates) < req_t2_days:
        t2_gaps.append(f"formal_live_days:{len(t2_dates)}/{req_t2_days}")
    if t2_samples["dedup_t5_directional_count"] < req_t2_samples:
        t2_gaps.append(
            f"dedup_matured_t5_direction_samples:{t2_samples['dedup_t5_directional_count']}/{req_t2_samples}"
        )
    if not ablation["ablation_ready"]:
        t2_gaps.append("shadow_ablation_common_matured_t5_missing")
    track2_validated = len(t2_gaps) == 0

    role2_t5 = role2_hit_rates_as_of(
        as_of_utc=cutoff_utc,
        root=layout["root"],
        eval_db=layout["eval_db"],
        horizons=(5,),
    )

    return {
        "schema_version": V3_DAILY_SCHEMA_VERSION,
        "as_of_utc": cutoff_utc,
        "data_dir": str(layout["root"]),
        "thresholds_sha256": exp_thresh,
        "v3_contract_fingerprint": exp_v3_fp,
        "track1_engineering_closed": track1_closed,
        "track1_status": "V3_ENGINEERING_CLOSED" if track1_closed else "PENDING",
        "track1": {
            "required_consecutive_days": req_t1_days,
            "best_consecutive_days": streak_len,
            "best_consecutive_dates": streak_dates,
            "eligible_unique_dates": sorted(t1_dates),
            "required_controlled_m3_drills": req_t1_drills,
            "verified_controlled_m3_drills": valid_drills,
            "invalid_controlled_m3_drills": invalid_drills,
            "dual_os_ci": ci_status,
            "blocking_gaps": t1_gaps,
        },
        "track2_research_validated": track2_validated,
        "track2_status": "V3_RESEARCH_VALIDATED" if track2_validated else "PENDING",
        "track2": {
            "required_live_days": req_t2_days,
            "accumulated_live_days": len(t2_dates),
            "live_dates": t2_dates,
            "required_dedup_matured_t5_samples": req_t2_samples,
            "accumulated_dedup_matured_t5_samples": t2_samples["dedup_t5_directional_count"],
            "t5_buy_samples": t2_samples["buy_count"],
            "t5_sell_samples": t2_samples["sell_count"],
            "t5_hit_count": t2_samples["hit_count"],
            "ablation_ready": ablation["ablation_ready"],
            "role2_t5_hit_rates_view": role2_t5,
            "blocking_gaps": t2_gaps,
        },
        "formal_runs_inspected": inspected_runs,
    }


def generate_v3_research_report(
    *,
    data_dir: str | Path | None = None,
    as_of_utc: str | None = None,
    include_non_live_formal_for_offline_audit: bool = False,
    expected_thresholds_sha256: str | None = None,
    expected_v3_contract_fingerprint: str | None = None,
    calendar: TradingCalendar | None = None,
    v2_contract: V2Contract | None = None,
    v2_taxonomy: V2Taxonomy | None = None,
    v3_contract: V3ExtensionContract | None = None,
) -> dict[str, Any]:
    """Generate comprehensive formal evaluation, 0-LLM Shadow ablation, FN attribution, and M3 separation report."""
    tax = v2_taxonomy if v2_taxonomy is not None else load_v2_taxonomy()
    v2_con = v2_contract if v2_contract is not None else load_v2_contract()
    v3_con = (
        v3_contract
        if v3_contract is not None
        else load_v3_extension_contract(v2_contract=v2_con, v2_taxonomy=tax)
    )
    cal = calendar if calendar is not None else load_v3_calendar()
    layout = _resolve_root_layout(data_dir)
    cutoff_utc = (
        normalize_utc_key(as_of_utc) if as_of_utc is not None else normalize_utc_key(stamp(utc_now()))
    )
    summary = summarize_v3_acceptance(
        data_dir=layout["root"],
        as_of_utc=cutoff_utc,
        expected_thresholds_sha256=expected_thresholds_sha256,
        expected_v3_contract_fingerprint=expected_v3_contract_fingerprint,
        calendar=cal,
        v2_contract=v2_con,
        v2_taxonomy=tax,
        v3_contract=v3_con,
    )

    formal_receipts_dir = layout["receipts_dir"] / "formal"
    shadow_map: dict[str, str] = {}
    selected_run_ids: set[str] = set()
    if formal_receipts_dir.is_dir():
        for p in sorted(formal_receipts_dir.glob("*.receipt.json")):
            try:
                rec = _read_json_file(p, "v3_daily_receipt")
            except Invalid:
                continue
            rid = str(rec.get("run_id") or "")
            sh_info = rec.get("shadow_ablation")
            if isinstance(sh_info, Mapping) and sh_info.get("shadow_run_id"):
                shadow_map[rid] = str(sh_info["shadow_run_id"])
            if include_non_live_formal_for_offline_audit and rec.get("status") == "COMPLETED":
                selected_run_ids.add(rid)

    if not include_non_live_formal_for_offline_audit:
        selected_run_ids = {
            r["run_id"] for r in summary["formal_runs_inspected"] if r["track2_eligible"]
        }

    ablation = _compute_ablation_overview(
        layout["eval_db"],
        as_of_utc=cutoff_utc,
        eligible_formal_run_ids=selected_run_ids,
        shadow_run_ids_by_formal=shadow_map,
        v3_contract=v3_con,
    )
    t5_samples = _collect_track2_matured_t5_samples(
        layout["eval_db"],
        as_of_utc=cutoff_utc,
        eligible_formal_run_ids=selected_run_ids,
    )
    role2_all = role2_hit_rates_as_of(
        as_of_utc=cutoff_utc,
        root=layout["root"],
        eval_db=layout["eval_db"],
        horizons=(1, 3, 5),
    )

    m3_separations: list[dict[str, Any]] = []
    if layout["correction_db"].is_file():
        with V3CorrectionLedger.open_readonly(layout["correction_db"]) as ledger:
            root_rows = ledger.db.execute(
                "SELECT root_id, record_kind, trade_date FROM v3_brief_roots ORDER BY trade_date ASC, root_id ASC"
            ).fetchall()
            rev_issued_map = {
                str(r["revision_id"]): normalize_utc_key(str(r["issued_at_utc"]))
                for r in ledger.db.execute(
                    "SELECT revision_id, issued_at_utc FROM v3_correction_revisions"
                ).fetchall()
            }
        for rr in root_rows:
            sep = query_correction_eval_separation(
                ledger_path=layout["correction_db"],
                root_id=str(rr["root_id"]),
            )
            pit_deltas = [
                d
                for d in (sep.get("corrected_eval_deltas") or ())
                if rev_issued_map.get(str(d.get("revision_id")), "") <= cutoff_utc
            ]
            if pit_deltas:
                m3_separations.append({**sep, "corrected_eval_deltas": pit_deltas})

    per_run_summaries: list[dict[str, Any]] = []
    if layout["eval_db"].is_file():
        for rid in sorted(selected_run_ids):
            try:
                per_run_summaries.append(
                    summarize_evaluation(
                        run_id=rid,
                        record_kind="formal",
                        root=layout["root"],
                        eval_db=layout["eval_db"],
                        as_of_utc=cutoff_utc,
                    )
                )
            except Invalid:
                continue

    return {
        "schema_version": V3_DAILY_SCHEMA_VERSION,
        "as_of_utc": cutoff_utc,
        "scope_mode": (
            "offline_audit_including_non_live"
            if include_non_live_formal_for_offline_audit
            else "strict_live_formal_only"
        ),
        "acceptance_overview": {
            "track1_status": summary["track1_status"],
            "track2_status": summary["track2_status"],
            "track1_blocking_gaps": summary["track1"]["blocking_gaps"],
            "track2_blocking_gaps": summary["track2"]["blocking_gaps"],
        },
        "ablation_and_confusion": ablation,
        "matured_t5_directional_samples": t5_samples,
        "role2_hit_rates_as_of": role2_all,
        "m3_correction_eval_separations": m3_separations,
        "per_run_summaries": per_run_summaries,
    }


def _render_report_markdown(report: Mapping[str, Any]) -> str:
    acc = report["acceptance_overview"]
    abl = report["ablation_and_confusion"]
    t5 = report["matured_t5_directional_samples"]
    lines = [
        "# V3 实盘研究有效性、消融与更正分表报告",
        "",
        f"- 统计截点（UTC）：`{report['as_of_utc']}`",
        f"- 统计口径：`{report['scope_mode']}`",
        f"- 轨 1 工程封版状态：`{acc['track1_status']}`（缺口：{', '.join(acc['track1_blocking_gaps']) or '无'}）",
        f"- 轨 2 研究验证状态：`{acc['track2_status']}`（缺口：{', '.join(acc['track2_blocking_gaps']) or '无'}）",
        f"- 成熟去重 T+5 方向样本：`{t5['dedup_t5_directional_count']}`（多头 {t5['buy_count']} / 空头 {t5['sell_count']} / 命中 {t5['hit_count']}）",
        f"- 0-LLM Shadow 配对天数：`{abl['shadow_pairs_matched']}`（消融就绪：`{abl['ablation_ready']}`）",
        f"- M3 更正分表评估记录数：`{len(report['m3_correction_eval_separations'])}`",
    ]
    return "\n".join(lines) + "\n"


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="V3 Stage 6 daily pipeline orchestrator and dual-track acceptance CLI"
    )
    parser.add_argument(
        "--data-dir",
        default=str(default_v3_data_dir()),
        help="External V3 data directory (must be outside git checkout)",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_run = sub.add_parser("run", help="Run fixed-order V3 daily pipeline")
    p_run.add_argument(
        "--trade-date",
        default=None,
        help="Target A-share trade date (YYYY-MM-DD; defaults to today in Asia/Shanghai, fails closed on non-trading days)",
    )
    p_run.add_argument("--run-id", default=None)
    p_run.add_argument("--as-of-utc", default=None)
    p_run.add_argument("--record-kind", default="formal", choices=sorted(ALLOWED_RECORD_KINDS))
    p_run.add_argument("--input-record-kind", default=None, choices=sorted(ALLOWED_RECORD_KINDS))
    p_run.add_argument("--allow-backfill-replay", action="store_true")
    p_run.add_argument("--policy", default=None)
    p_run.add_argument("--init-policy", action="store_true")
    p_run.add_argument("--allow-external-model-input", action="store_true")
    p_run.add_argument("--allow-network", action="store_true")
    p_run.add_argument("--skip-collect", action="store_true")
    p_run.add_argument("--no-shadow-ablation", action="store_true")
    p_run.add_argument("--shadow-with-llm", action="store_true")
    p_run.add_argument("--shadow-candidate-mode", default=DEFAULT_V3_SHADOW_CANDIDATE_MODE)
    p_run.add_argument(
        "--min-avg-daily-turnover-cny",
        default=str(DEFAULT_F24_MIN_AVG_DAILY_TURNOVER_CNY),
    )
    p_run.add_argument("--model", default=None)
    p_run.add_argument("--max-calls-per-day", type=int, default=DEFAULT_MAX_CALLS_PER_DAY)
    p_run.add_argument("--expected-thresholds-sha256", default=None)
    p_run.add_argument("--expected-v3-contract-fingerprint", default=None)
    p_run.add_argument("--allow-pre-close", action="store_true")
    p_run.add_argument("--local-table", default=None)

    p_bf = sub.add_parser("backfill", help="Backfill historical market data and/or settle matured outcomes")
    p_bf.add_argument("--as-of-utc", required=True)
    p_bf.add_argument("--record-kinds", default="formal,shadow")
    p_bf.add_argument("--run-id", action="append", default=None)
    p_bf.add_argument("--trade-date", action="append", default=[])
    p_bf.add_argument("--history-json", default=None)
    p_bf.add_argument("--macro-csv", default=None)
    p_bf.add_argument("--history-record-kind", default="formal", choices=sorted(ALLOWED_RECORD_KINDS))
    p_bf.add_argument("--allow-network", action="store_true")
    p_bf.add_argument("--allow-backfill-replay", action="store_true")

    p_cf = sub.add_parser("confirm", help="List or resolve Role 0 human verification event queue")
    p_cf.add_argument("--record-kind", default="formal", choices=sorted(ALLOWED_RECORD_KINDS))
    p_cf.add_argument("--list", dest="list_only", action="store_true")
    p_cf.add_argument("--include-resolved", action="store_true")
    p_cf.add_argument("--event-id", default=None)
    p_cf.add_argument("--action", choices=("confirm", "cancel", "reschedule"), default=None)
    p_cf.add_argument("--trade-date", default=None)
    p_cf.add_argument("--as-of-utc", default=None)
    p_cf.add_argument("--direction", default=None)
    p_cf.add_argument("--impact-level", default=None)
    p_cf.add_argument("--impact-sectors", default=None, help="Comma-separated SW L1 sector codes")
    p_cf.add_argument("--actual-event-date", default=None)
    p_cf.add_argument("--rescheduled-date", default=None)
    p_cf.add_argument("--note", default="")

    p_cr = sub.add_parser("correct", help="Issue zero-source M3 supersedes correction or controlled drill")
    p_cr.add_argument("--root-id", required=True)
    p_cr.add_argument("--supersedes-revision-id", default=None)
    p_cr.add_argument("--record-kind", default="formal", choices=sorted(ALLOWED_RECORD_KINDS))
    p_cr.add_argument("--summary-zh", required=True)
    p_cr.add_argument(
        "--factual-json",
        required=True,
        help="JSON array of {field_zh, original_text, corrected_text, reason_zh}",
    )
    p_cr.add_argument(
        "--sector-revisions-json",
        default="[]",
        help="JSON array of {sector_code, corrected_final_level, correction_reason}",
    )
    p_cr.add_argument("--correction-run-id", default=None)
    p_cr.add_argument("--drill", action="store_true")
    p_cr.add_argument("--drill-id", default=None)

    p_so = sub.add_parser("signoff", help="Record hash-bound human signoff for a COMMITTED run")
    p_so.add_argument("--run-id", required=True)
    p_so.add_argument("--record-kind", default="formal", choices=sorted(ALLOWED_RECORD_KINDS))
    p_so.add_argument("--verdict", required=True, choices=("approved", "rejected"))
    p_so.add_argument("--reviewer", required=True)
    p_so.add_argument("--notes", default="")
    p_so.add_argument("--signed-at-utc", default=None)
    p_so.add_argument("--expected-thresholds-sha256", default=None)
    p_so.add_argument("--expected-v3-contract-fingerprint", default=None)

    p_rp = sub.add_parser("report", help="Generate research effectiveness, ablation, and M3 report")
    p_rp.add_argument("--as-of-utc", default=None)
    p_rp.add_argument("--format", choices=("json", "markdown"), default="json")
    p_rp.add_argument("--include-offline-formal", action="store_true")

    p_sm = sub.add_parser("summary", help="Read-only dual-track acceptance readiness dashboard")
    p_sm.add_argument("--as-of-utc", default=None)
    p_sm.add_argument("--expected-thresholds-sha256", default=None)
    p_sm.add_argument("--expected-v3-contract-fingerprint", default=None)
    p_sm.add_argument("--expected-ci-head-sha", default=None)
    p_sm.add_argument("--record-ci-head-sha", default=None)
    p_sm.add_argument("--record-ci-run-id", default=None)
    p_sm.add_argument("--record-ci-run-url", default=None)
    p_sm.add_argument("--record-ci-ubuntu", default=None)
    p_sm.add_argument("--record-ci-windows", default=None)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        if args.cmd == "run":
            out: Any = run_v3_daily_pipeline(
                trade_date=(args.trade_date if args.trade_date else _default_today_cst_date()),
                run_id=args.run_id,
                as_of_utc=args.as_of_utc,
                data_dir=args.data_dir,
                record_kind=args.record_kind,
                input_record_kind=args.input_record_kind,
                allow_backfill_replay=args.allow_backfill_replay,
                policy=args.policy,
                init_policy=args.init_policy,
                allow_external_model_input=args.allow_external_model_input,
                allow_network=args.allow_network,
                skip_collect=args.skip_collect,
                run_shadow_ablation=(False if args.no_shadow_ablation else None),
                shadow_with_llm=args.shadow_with_llm,
                shadow_candidate_mode=args.shadow_candidate_mode,
                min_avg_daily_turnover_cny=args.min_avg_daily_turnover_cny,
                model=args.model,
                max_calls_per_day=args.max_calls_per_day,
                expected_thresholds_sha256=args.expected_thresholds_sha256,
                expected_v3_contract_fingerprint=args.expected_v3_contract_fingerprint,
                allow_pre_close=args.allow_pre_close,
                local_table_path=args.local_table,
            )
            print(json.dumps(out, ensure_ascii=False, indent=2))
            return 0

        if args.cmd == "backfill":
            rks = [s.strip() for s in args.record_kinds.split(",") if s.strip()]
            out = backfill_v3_daily(
                as_of_utc=args.as_of_utc,
                data_dir=args.data_dir,
                record_kinds=rks,
                run_ids=args.run_id,
                trade_dates=args.trade_date,
                history_json_path=args.history_json,
                macro_csv_path=args.macro_csv,
                history_record_kind=args.history_record_kind,
                allow_network=args.allow_network,
                allow_backfill_replay=args.allow_backfill_replay,
            )
            print(json.dumps(out, ensure_ascii=False, indent=2))
            return 0

        if args.cmd == "confirm":
            sectors = (
                [s.strip() for s in args.impact_sectors.split(",") if s.strip()]
                if args.impact_sectors
                else None
            )
            out = confirm_v3_events(
                data_dir=args.data_dir,
                record_kind=args.record_kind,
                list_only=args.list_only,
                include_resolved=args.include_resolved,
                event_id=args.event_id,
                action=args.action,
                trade_date=args.trade_date,
                as_of_utc=args.as_of_utc,
                direction=args.direction,
                impact_level=args.impact_level,
                impact_sectors=sectors,
                actual_event_date=args.actual_event_date,
                rescheduled_date=args.rescheduled_date,
                note=args.note,
            )
            print(json.dumps(out, ensure_ascii=False, indent=2))
            return 0

        if args.cmd == "correct":
            try:
                factual = json.loads(args.factual_json)
                revs = json.loads(args.sector_revisions_json)
            except json.JSONDecodeError as exc:
                raise Invalid("invalid_correction_json_argument") from exc
            out = correct_v3_brief(
                data_dir=args.data_dir,
                root_id=args.root_id,
                supersedes_revision_id=args.supersedes_revision_id,
                record_kind=args.record_kind,
                public_summary_zh=args.summary_zh,
                factual_corrections=factual,
                sector_eval_revisions=revs,
                correction_run_id=args.correction_run_id,
                is_drill=args.drill,
                drill_id=args.drill_id,
            )
            print(json.dumps(out, ensure_ascii=False, indent=2))
            return 0

        if args.cmd == "signoff":
            out = record_v3_signoff(
                run_id=args.run_id,
                verdict=args.verdict,
                reviewer=args.reviewer,
                notes=args.notes,
                record_kind=args.record_kind,
                data_dir=args.data_dir,
                signed_at_utc=args.signed_at_utc,
                expected_thresholds_sha256=args.expected_thresholds_sha256,
                expected_v3_contract_fingerprint=args.expected_v3_contract_fingerprint,
            )
            print(json.dumps(out, ensure_ascii=False, indent=2))
            return 0

        if args.cmd == "report":
            rep = generate_v3_research_report(
                data_dir=args.data_dir,
                as_of_utc=args.as_of_utc,
                include_non_live_formal_for_offline_audit=args.include_offline_formal,
            )
            if args.format == "markdown":
                print(_render_report_markdown(rep), end="")
            else:
                print(json.dumps(rep, ensure_ascii=False, indent=2))
            return 0

        if args.cmd == "summary":
            if args.record_ci_head_sha:
                if not (
                    args.record_ci_run_id
                    and args.record_ci_run_url
                    and args.record_ci_ubuntu
                    and args.record_ci_windows
                ):
                    raise Invalid("incomplete_ci_attestation_arguments")
                record_ci_attestation(
                    data_dir=args.data_dir,
                    head_sha=args.record_ci_head_sha,
                    run_id=args.record_ci_run_id,
                    run_url=args.record_ci_run_url,
                    ubuntu_conclusion=args.record_ci_ubuntu,
                    windows_conclusion=args.record_ci_windows,
                )
            out = summarize_v3_acceptance(
                data_dir=args.data_dir,
                as_of_utc=args.as_of_utc,
                expected_thresholds_sha256=args.expected_thresholds_sha256,
                expected_v3_contract_fingerprint=args.expected_v3_contract_fingerprint,
                expected_ci_head_sha=args.expected_ci_head_sha,
            )
            print(json.dumps(out, ensure_ascii=False, indent=2))
            return 0

        return 1
    except Invalid as exc:
        print(json.dumps({"status": "ERROR", "error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 1


__all__ = [
    "DEFAULT_F24_MIN_AVG_DAILY_TURNOVER_CNY",
    "DEFAULT_V3_SHADOW_CANDIDATE_MODE",
    "FORMAL_ARM_ID",
    "V3_DAILY_SCHEMA_VERSION",
    "backfill_v3_daily",
    "confirm_v3_events",
    "correct_v3_brief",
    "generate_v3_research_report",
    "init_v3_outbound_policy",
    "main",
    "record_ci_attestation",
    "record_v3_signoff",
    "run_v3_daily_pipeline",
    "summarize_v3_acceptance",
]


if __name__ == "__main__":
    raise SystemExit(main())
