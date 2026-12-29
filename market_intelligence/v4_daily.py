"""V4 Layer 1 end-to-end daily pipeline & CLI: collect, replay, dynamic 0/1/2 review, 3-layer brief, blind benchmark & M3."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Any, Callable, Mapping, Sequence

from .models import Invalid
from .v2_contracts import V2Contract, V2Taxonomy, load_v2_contract, load_v2_taxonomy
from .v3_calendar import build_builtin_v3_calendar, prev_trading_day, session_close_utc
from .v3_contracts import V3ExtensionContract, load_v3_extension_contract
from .v3_event_store import V3EventStore
from .v3_market_collect import collect_market_day
from .v3_market_store import V3MarketStore
from .v3_sources import collect_v3_sources
from .v3_transport import assert_non_ci_network_allowed, default_v3_data_dir, normalize_utc_key, resolve_v3_env_secrets
from .v4_blind import V4BlindBenchmarkStore
from .v4_brief import (
    _exclusive_publish_immutable,
    _safe_run_dir,
    publish_v4_correction_addendum,
    render_and_publish_v4_brief,
    verify_review_result_digest,
)
from .v4_contracts import V4Contract, load_v4_contract
from .v4_events import build_minimal_scenarios, evaluate_events_6d_and_radar
from .v4_ledger import V4ResearchLedger
from .v4_market import _is_valid_trading_day, analyze_market_window
from .v4_review import DEFAULT_MAX_CALLS_PER_DAY, run_v4_dynamic_review
from .v4_snapshot import (
    V4DualSourceReader,
    assert_market_snapshots_permitted,
    build_evidence_registry,
    build_research_claim,
    build_research_snapshot,
    filter_events_by_permission,
    v4_paths,
    validate_record_kind,
)


def _build_deterministic_core_claims(
    *,
    trade_date: str,
    market_analysis: Mapping[str, Any],
    events_analysis: Mapping[str, Any],
    scenarios: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Build verified deterministic Layer 1 ResearchClaims (zero L1-L5 grades, explicit invalidation)."""
    mkt_ref = str(market_analysis["market_evidence_ref"])
    state_3d = market_analysis.get("market_state_3d") or {}
    up_cnt = market_analysis.get("up_sector_count")
    univ = market_analysis.get("universe_size", 31)
    claims: list[dict[str, Any]] = [
        build_research_claim(
            kind="fact",
            subject_id="A_SHARE_MARKET",
            time_window="post_close",
            statement=(
                f"{trade_date} 市场结构为{state_3d.get('structure_zh', '未知')}、"
                f"演变处于{state_3d.get('evolution_zh', '冷启动')}，"
                f"{univ}个申万一级行业中{up_cnt if up_cnt is not None else '未知'}个上涨"
            ),
            evidence_refs=[mkt_ref],
            grade="verified_fact",
            invalidation="若交易所收盘复核修订导致31行业上涨广度跨过结构分界阈值则本事实描述失效",
        )
    ]

    for anom in (market_analysis.get("anomalies") or [])[:3]:
        claims.append(
            build_research_claim(
                kind="fact",
                subject_id=str(anom["subject_id"]),
                time_window="post_close",
                statement=str(anom["summary"]),
                evidence_refs=[mkt_ref],
                grade="verified_fact",
                invalidation="若后续两个交易日量价背离消失或对应成交分母经修订不再满足背离阈值则解除",
            )
        )

    for ev in (events_analysis.get("selected_radar") or [])[:3]:
        ev_refs = list(ev.get("evidence_refs") or [])
        if not ev_refs:
            continue
        claims.append(
            build_research_claim(
                kind="scenario",
                subject_id=str(ev["event_id"]),
                time_window="future",
                statement=f"关注{ev['time_bucket_zh']}待验证事件：{ev['title']}（6D桶内分={ev['bucket_score']}）",
                evidence_refs=ev_refs,
                grade="verifiable_hypothesis",
                invalidation="若事件官方取消、无实质进展延期或落地结果不及冻结预期则本跟踪假设失效",
            )
        )

    if scenarios:
        base_sc = scenarios[0]
        claims.append(
            build_research_claim(
                kind="scenario",
                subject_id="A_SHARE_MARKET",
                time_window="future",
                statement=f"明日基准推演：{base_sc['expected_transmission']}",
                evidence_refs=[mkt_ref],
                grade="verifiable_hypothesis",
                invalidation=str(base_sc["invalidation_condition"]),
            )
        )

    return claims


def _extract_sector_states_from_analysis(analysis: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    return {
        str(s["sector_code"]): {
            "confirmed_group": s["confirmed_group"],
            "confirmed_state": s["confirmed_state"],
            "pending_candidate_state": s["pending_candidate_state"],
            "pending_candidate_key": s.get("pending_candidate_key"),
            "pending_streak": s["pending_streak"],
            "immediate_downgraded": s["immediate_downgraded"],
            "is_confirmed": s["is_confirmed"],
        }
        for s in (analysis.get("sectors") or [])
    }


def _compact_replay_response(
    *,
    snapshot: Mapping[str, Any],
    persist_result: Mapping[str, Any] | None,
    ev_load_stats: Mapping[str, Any],
    perm_stats: Mapping[str, Any],
    idempotent_hit: bool = False,
) -> dict[str, Any]:
    mkt = snapshot["market_analysis"]
    ev = snapshot["events_analysis"]
    return {
        "status": "OK",
        "mode": "zero_llm_replay",
        "llm_posts_used": 0,
        "idempotent_hit": idempotent_hit,
        "snapshot_id": snapshot["snapshot_id"],
        "snapshot_digest": snapshot["snapshot_digest"],
        "trade_date": snapshot["trade_date"],
        "as_of_utc": snapshot["as_of_utc"],
        "record_kind": snapshot["record_kind"],
        "replay_tag": snapshot["replay_tag"],
        "eligible_for_forward_stats": snapshot["eligible_for_forward_stats"],
        "persist_result": persist_result,
        "event_load_stats": dict(ev_load_stats),
        "permission_filter_stats": dict(perm_stats),
        "market_state_3d": mkt["market_state_3d"],
        "anomaly_count": len(mkt["anomalies"]),
        "radar_count": len(ev["selected_radar"]),
        "total_evaluated_candidates": ev["total_evaluated_candidates"],
        "delta_count": len(snapshot["deltas"]),
        "claim_count": len(snapshot["claims"]),
        "judgment_settlements_count": len(snapshot["judgment_settlements"]),
        "coverage_gaps": list(snapshot["coverage_gaps"]),
        "snapshot": snapshot,
    }


def replay_v4_day(
    *,
    trade_date: str,
    as_of_utc: str | None = None,
    v4_data_dir: str | Path | None = None,
    v3_data_dir: str | Path | None = None,
    record_kind: str = "replay",
    input_record_kind: str = "formal",
    allow_backfill_replay: bool = True,
    persist: bool = True,
    major_negative_sectors: Sequence[str] = (),
    expectation_benchmarks: Mapping[str, Mapping[str, Any]] | None = None,
    verified_fundamental_facts: Mapping[str, Mapping[str, Any]] | None = None,
    calendar: Any | None = None,
    permission_policy: Mapping[str, Mapping[str, bool]] | None = None,
    v2_taxonomy: V2Taxonomy | None = None,
    v2_contract: V2Contract | None = None,
    v3_contract: V3ExtensionContract | None = None,
    v4_contract: V4Contract | None = None,
) -> dict[str, Any]:
    """Execute zero-LLM point-in-time historical replay over V4 + read-only V3 baseline stores.

    Enforces:
    - Formal outputs strictly forbid non-formal inputs (P0-01)
    - Full backfill propagation across rolling windows & prior states (P0-01)
    - V4 workspace isolation from V1/V2/V3 roots & descendants (P0-02)
    - Strict 4D local_storage permission enforcement before calculation/persistence (P0-03)
    - PIT watchlist reconstruction & prior snapshot bounded by as_of_utc <= cutoff (P0-06 & P1-15)
    - Step-by-step intermediate session state advancement & full-history prior-60 Z lookback (P1-06 & P1-08)
    - Atomic snapshot + settlement commit with idempotent retry (P1-03 & P1-04)
    - Truly read-only zero-creation execution when persist=False (P2-2)
    """
    rk = validate_record_kind(record_kind)
    in_rk = validate_record_kind(input_record_kind)
    # P0-01: Formal runs MUST NEVER consume non-formal inputs!
    if rk == "formal" and in_rk != "formal":
        raise Invalid(f"v4_formal_cannot_consume_non_formal_input:{in_rk}")

    cutoff = normalize_utc_key(as_of_utc if as_of_utc is not None else session_close_utc(trade_date))
    cal = calendar if calendar is not None else build_builtin_v3_calendar()
    tax = v2_taxonomy if v2_taxonomy is not None else load_v2_taxonomy()
    v2_con = v2_contract if v2_contract is not None else load_v2_contract()
    v3_con = v3_contract if v3_contract is not None else load_v3_extension_contract(
        v2_contract=v2_con, v2_taxonomy=tax
    )
    v4_con = v4_contract if v4_contract is not None else load_v4_contract(
        v2_contract=v2_con, v2_taxonomy=tax, v3_contract=v3_con
    )

    # P0-02: Validate V4 dir isolation against V3 root & descendants upfront
    v4_paths(v4_data_dir, v3_data_dir=v3_data_dir)

    # P2-2: Open ledger strictly read-only when persist=False (zero directory/DB/WAL creation!)
    ledger_cm = (
        V4ResearchLedger(v4_data_dir, v3_data_dir=v3_data_dir)
        if persist
        else V4ResearchLedger.open_readonly(v4_data_dir, v3_data_dir=v3_data_dir)
    )
    try:
        # P1-03: Idempotent retry — if an identical (record_kind, trade_date, as_of_utc) snapshot is already frozen, return it
        if persist:
            existing_frozen = ledger_cm.get_snapshot_by_date_and_cutoff(trade_date, cutoff, record_kind=rk)
            if existing_frozen is not None:
                return _compact_replay_response(
                    snapshot=existing_frozen,
                    persist_result={
                        "snapshot_id": existing_frozen["snapshot_id"],
                        "status": "already_exists_identical",
                        "snapshot_digest": existing_frozen["snapshot_digest"],
                        "settlements_written": 0,
                    },
                    ev_load_stats={},
                    perm_stats={},
                    idempotent_hit=True,
                )

        # P1-06 / P1-08: Load ALL available historical snapshots <= trade_date so intermediate sessions
        # advancing after prior_snapshot also have full 60-session Z lookback without premature truncation!
        with V4DualSourceReader(
            v4_data_dir=v4_data_dir,
            v3_data_dir=v3_data_dir,
            taxonomy=tax,
            v2_contract=v2_con,
            v3_contract=v3_con,
        ) as reader:
            all_dates = [d for d in reader.list_trade_dates(record_kind=in_rk) if d <= trade_date]
            snapshots_asc: list[dict[str, Any]] = []
            for d in all_dates:
                snap = reader.load_market_snapshot_as_of(
                    d, cutoff, record_kind=in_rk, allow_backfill_replay=allow_backfill_replay
                )
                if snap is not None:
                    snapshots_asc.append(snap)

            if not snapshots_asc or snapshots_asc[-1]["trade_date"] != trade_date:
                raise Invalid(f"v4_replay_market_snapshot_not_found:{trade_date}")

            raw_events_unfiltered, ev_load_stats = reader.load_events_as_of(cutoff, record_kind=in_rk, active_only=False)

        # P0-03: Enforce actual 4D local_storage permission BEFORE calculation, settlement, or persistence!
        assert_market_snapshots_permitted(snapshots_asc, purpose="local_storage", policy=permission_policy)
        raw_events, perm_stats = filter_events_by_permission(
            raw_events_unfiltered, purpose="local_storage", policy=permission_policy
        )

        # P0-06 & P1-15: Select unique prior snapshot bounded by as_of_utc <= cutoff, and load sector states from that SAME snapshot!
        prior_snapshot = ledger_cm.load_latest_snapshot_before(trade_date, cutoff, record_kind=rk)
        prior_sector_states: dict[str, dict[str, Any]] = {}
        prior_events_by_id: dict[str, Mapping[str, Any]] = {}
        prior_date: str | None = None
        if prior_snapshot is not None:
            prior_date = str(prior_snapshot["trade_date"])
            prior_sector_states = ledger_cm.load_sector_states_for_snapshot(
                str(prior_snapshot["snapshot_id"]), record_kind=rk
            )
            if not prior_sector_states:
                prior_sector_states = _extract_sector_states_from_analysis(prior_snapshot.get("market_analysis") or {})
            for pe in ((prior_snapshot.get("events_analysis") or {}).get("all_candidates") or []):
                prior_events_by_id[str(pe["event_id"])] = pe
                for mid in (pe.get("merged_event_ids") or []):
                    if mid:
                        prior_events_by_id[str(mid)] = pe

        # P0-06: Reconstruct watchlist strictly as of `cutoff`!
        tracked_events = ledger_cm.list_tracked_events_as_of(cutoff, include_archived=False)

        # P1-06 & P2-02: Advance sector states step-by-step AND track exact per-sector contributing snapshot indices
        # so an unrelated ancient neutral backfill NEVER taints later clean live sessions!
        rolling_states = dict(prior_sector_states)
        state_origin_indices: dict[str, set[int]] = {}
        market_analysis_by_date: dict[str, Mapping[str, Any]] = {}
        start_step_idx = 0
        if prior_date is not None:
            start_step_idx = next(
                (i for i, s in enumerate(snapshots_asc) if str(s["trade_date"]) > prior_date),
                len(snapshots_asc) - 1,
            )

        def _sector_step_window_indices(end_idx: int, sr: Mapping[str, Any]) -> set[int]:
            """Exact snapshot indices read when computing a sector's metrics at `end_idx` (including 6-session delta_r5/avg_5d_share!)."""
            idxs: set[int] = {end_idx}
            if sr.get("r5_pct") is not None:
                idxs.update(range(max(0, end_idx - 4), end_idx + 1))
            if sr.get("delta_r5_pct") is not None or sr.get("turnover_share_5d_avg") is not None:
                idxs.update(range(max(0, end_idx - 5), end_idx + 1))
            if sr.get("r20_pct") is not None:
                idxs.update(range(max(0, end_idx - 19), end_idx + 1))
            if sr.get("z_score_60d") is not None:
                prior_valid = [
                    k for k in range(0, end_idx) if _is_valid_trading_day(cal, str(snapshots_asc[k]["trade_date"]))
                ]
                idxs.update(prior_valid[-60:])
            return idxs

        for end_i in range(start_step_idx, len(snapshots_asc) - 1):
            step_snap_date = str(snapshots_asc[end_i]["trade_date"])
            prev_ref_date = str(snapshots_asc[end_i - 1]["trade_date"]) if end_i > 0 else prior_date
            if prev_ref_date is not None:
                exp_prev = prev_trading_day(cal, step_snap_date)
                if exp_prev is not None and prev_ref_date != exp_prev:
                    rolling_states = {
                        sc: {**st, "pending_candidate_state": None, "pending_candidate_key": None, "pending_streak": 0}
                        for sc, st in rolling_states.items()
                    }
                    for sc, st in rolling_states.items():
                        if str(st.get("confirmed_state") or "unconfirmed") == "unconfirmed":
                            state_origin_indices.pop(sc, None)
            sub_analysis = analyze_market_window(
                snapshots_asc=snapshots_asc[: end_i + 1],
                prior_sector_states=rolling_states,
                taxonomy=tax,
                calendar=cal,
            )
            market_analysis_by_date[step_snap_date] = sub_analysis
            rolling_states = _extract_sector_states_from_analysis(sub_analysis)
            sub_sec_map = {str(sr["sector_code"]): sr for sr in (sub_analysis.get("sectors") or [])}
            for sc, st in rolling_states.items():
                is_active_state = (
                    str(st.get("confirmed_state") or "unconfirmed") != "unconfirmed"
                    or int(st.get("pending_streak") or 0) > 0
                )
                if not is_active_state:
                    state_origin_indices.pop(sc, None)
                else:
                    origins = state_origin_indices.setdefault(sc, set())
                    origins.update(_sector_step_window_indices(end_i, sub_sec_map.get(sc) or {}))

        # Check immediate calendar gap before target trade_date
        expected_prev_td = prev_trading_day(cal, trade_date)
        prev_available_td = (
            str(snapshots_asc[-2]["trade_date"]) if len(snapshots_asc) >= 2 else prior_date
        )
        has_prev_calendar_gap = bool(
            expected_prev_td is not None and prev_available_td is not None and prev_available_td != expected_prev_td
        )
        if has_prev_calendar_gap and rolling_states:
            rolling_states = {
                sc: {**st, "pending_candidate_state": None, "pending_candidate_key": None, "pending_streak": 0}
                for sc, st in rolling_states.items()
            }
            for sc, st in rolling_states.items():
                if str(st.get("confirmed_state") or "unconfirmed") == "unconfirmed":
                    state_origin_indices.pop(sc, None)

        market_analysis = analyze_market_window(
            snapshots_asc=snapshots_asc,
            prior_sector_states=rolling_states,
            major_negative_sectors=major_negative_sectors,
            taxonomy=tax,
            calendar=cal,
        )
        market_analysis_by_date[trade_date] = market_analysis

        events_analysis = evaluate_events_6d_and_radar(
            events=raw_events,
            trade_date=trade_date,
            as_of_utc=cutoff,
            tracked_events=tracked_events,
            prior_events_by_id=prior_events_by_id,
            expectation_benchmarks=expectation_benchmarks,
            calendar=cal,
        )
        scenarios = build_minimal_scenarios(
            trade_date=trade_date,
            market_analysis=market_analysis,
            events_analysis=events_analysis,
            calendar=cal,
        )

        # P1-14: Tracked watchlist changes ONLY emit when matched event actually changed since prior snapshot,
        # and cancelled events accurately emit delta_type="cancelled" (never "added")!
        tracked_changes: list[dict[str, Any]] = []
        tracked_by_id = {str(t["tracked_id"]): t for t in tracked_events}
        for cand in events_analysis["all_candidates"]:
            if not cand.get("changed_since_prior"):
                continue
            for tid in cand.get("matched_tracked_ids") or []:
                te = tracked_by_id.get(tid)
                if te is None:
                    continue
                ev_st = str(cand.get("effective_status") or "")
                is_inconsistent_unverified = cand.get("decision") == "unverified_queue"
                can_emit_realized = bool(
                    ev_st == "confirmed"
                    and not is_inconsistent_unverified
                    and cand.get("has_tier_a_confirmation") is True
                    and int((cand.get("scores_6d") or {}).get("C", 0)) >= 2
                )
                if ev_st == "cancelled":
                    dtype = "cancelled"
                elif can_emit_realized:
                    dtype = "realized"
                elif ev_st == "rescheduled":
                    dtype = "delayed"
                elif any(mid in prior_events_by_id for mid in ([cand["event_id"]] + list(cand.get("merged_event_ids") or []))):
                    dtype = "revised"
                else:
                    dtype = "added"
                tracked_changes.append(
                    {
                        "tracked_id": tid,
                        "theme_id": te["theme_id"],
                        "title": te["title"],
                        "delta_type": dtype,
                        "prior_status": te["status"],
                        "current_status": ev_st or te["status"],
                        "summary": f"关注跟踪「{te['title']}」命中关联动态（{dtype}）：{cand['title']}",
                        "evidence_refs": cand["evidence_refs"],
                    }
                )

        # Wave 0.1: Accurately track which historical snapshots ACTUALLY contributed to trade_date calculations
        # (never let an unrelated 60+ session old backfill permanently taint clean forward runs, while strictly
        # preserving backfill_assisted_replay whenever target day OR any active rolling window / inherited state uses backfill!).
        def _snap_has_backfill(s: Mapping[str, Any]) -> bool:
            return bool(
                s.get("replay_tag") == "backfill_assisted_replay"
                or any(d.get("origin_kind") == "historical_backfill" for d in (s.get("domains") or {}).values())
            )

        target_idx = len(snapshots_asc) - 1
        contributing_indices: set[int] = {target_idx}
        sec_rows = list(market_analysis.get("sectors") or [])
        m_dims = {str(d.get("dim_key") or ""): d for d in (market_analysis.get("market_dimensions_5") or [])}
        used_prev_day = not has_prev_calendar_gap and len(snapshots_asc) >= 2
        if used_prev_day:
            contributing_indices.add(target_idx - 1)
        if m_dims.get("liquidity", {}).get("ratio_5d") is not None:
            contributing_indices.update(range(max(0, target_idx - 5), target_idx + 1))
        for sr in sec_rows:
            contributing_indices.update(_sector_step_window_indices(target_idx, sr))
        # Also include 4-session shrinking_3d window whenever 4 contiguous trading sessions exist at target_idx
        if target_idx >= 3:
            c4_ok = all(
                prev_trading_day(cal, str(snapshots_asc[k]["trade_date"])) == str(snapshots_asc[k - 1]["trade_date"])
                for k in range(target_idx - 2, target_idx + 1)
            )
            if c4_ok:
                contributing_indices.update(range(target_idx - 3, target_idx + 1))
        # P2-02: Add ONLY exact per-sector state origin indices for sectors that actually carried active state into trade_date!
        for sc, st in rolling_states.items():
            if str(st.get("confirmed_state") or "unconfirmed") != "unconfirmed" or int(st.get("pending_streak") or 0) > 0:
                contributing_indices.update(state_origin_indices.get(sc, ()))

        backfill_contributing_dates = sorted(
            str(snapshots_asc[i]["trade_date"]) for i in contributing_indices if _snap_has_backfill(snapshots_asc[i])
        )
        window_has_backfill = bool(backfill_contributing_dates)
        prior_has_backfill = bool(
            prior_snapshot is not None and str(prior_snapshot.get("replay_tag", "")) == "backfill_assisted_replay"
        )
        has_any_backfill = bool(window_has_backfill or prior_has_backfill)

        # Build verified evidence_registry BEFORE judgment evaluation so fundamental facts must resolve against permitted registry (P0-03/P0-07)!
        evidence_registry = build_evidence_registry(
            market_snapshot=snapshots_asc[-1],
            market_snapshots=snapshots_asc,
            events=raw_events,
            as_of_utc=cutoff,
            policy=permission_policy,
        )

        # P0-01 & P1-03: Pure evaluation before validation/commit; formal ledger NEVER settles using backfill-contaminated runs!
        settlements: list[dict[str, Any]] = []
        if persist and not (rk == "formal" and has_any_backfill):
            settlements = ledger_cm.evaluate_due_judgments(
                trade_date=trade_date,
                as_of_utc=cutoff,
                market_analysis=market_analysis,
                events_analysis=events_analysis,
                evidence_registry=evidence_registry,
                market_analysis_by_date=market_analysis_by_date,
                verified_fundamental_facts=verified_fundamental_facts,
                record_kind=rk,
            )

        claims = _build_deterministic_core_claims(
            trade_date=trade_date,
            market_analysis=market_analysis,
            events_analysis=events_analysis,
            scenarios=scenarios,
        )
        extra_gaps: list[str] = []
        if has_prev_calendar_gap:
            extra_gaps.append(f"missing_prior_trading_session:{expected_prev_td}")
        if ev_load_stats["time_travel_evidence_filtered"] > 0:
            extra_gaps.append(f"time_travel_evidence_filtered:{ev_load_stats['time_travel_evidence_filtered']}")
        if perm_stats["permission_denied_events_dropped"] > 0:
            extra_gaps.append(f"permission_denied_events_dropped:{perm_stats['permission_denied_events_dropped']}")
        if has_any_backfill:
            extra_gaps.append("backfill_assisted_replay_excluded_from_forward_stats")
            if backfill_contributing_dates:
                extra_gaps.append(f"backfill_contributing_dates:{','.join(backfill_contributing_dates)}")
            if rk == "formal":
                extra_gaps.append("formal_settlement_suppressed_due_to_backfill_dependency")

        snapshot = build_research_snapshot(
            trade_date=trade_date,
            as_of_utc=cutoff,
            record_kind=rk,
            input_record_kind=in_rk,
            market_snapshot=snapshots_asc[-1],
            market_analysis=market_analysis,
            events_analysis=events_analysis,
            judgment_settlements=settlements,
            tracked_changes=tracked_changes[:5],
            scenarios=scenarios,
            claims=claims,
            evidence_registry=evidence_registry,
            prior_snapshot=prior_snapshot,
            window_has_backfill=window_has_backfill,
            prior_has_backfill=prior_has_backfill,
            coverage_gaps=extra_gaps,
            v4_contract=v4_con,
            v2_taxonomy=tax,
            v2_contract=v2_con,
            v3_contract=v3_con,
        )

        # P1-03: Single atomic transaction committing snapshot + sector states + events + judgment settlements!
        persist_result = None
        if persist:
            persist_result = ledger_cm.commit_snapshot_and_settlements(
                snapshot, settlements, created_at_utc=cutoff
            )

        return _compact_replay_response(
            snapshot=snapshot,
            persist_result=persist_result,
            ev_load_stats=ev_load_stats,
            perm_stats=perm_stats,
            idempotent_hit=False,
        )
    finally:
        ledger_cm.close()


def collect_v4_day(
    *,
    trade_date: str,
    run_id: str,
    as_of_utc: str | None = None,
    v4_data_dir: str | Path | None = None,
    v3_data_dir: str | Path | None = None,
    record_kind: str = "formal",
    allow_network: bool = False,
    include_market: bool = True,
    include_events: bool = True,
    include_official: bool = True,
    include_fast_news: bool = True,
    tushare_token: str | None = None,
    api_key_369: str | None = None,
    market_transport: Callable[..., Any] | None = None,
    source_transport: Callable[..., Any] | None = None,
    akshare_runner: Callable[..., Any] | None = None,
    local_table_path: str | Path | None = None,
    calendar_path: str | Path | None = None,
    clock: Callable[[], Any] | None = None,
) -> dict[str, Any]:
    """Reuse existing V3 collectors while writing strictly into isolated v4/{market,events}.sqlite3.

    When `as_of_utc` is omitted (None), live collection uses runtime clock without failing due to capture duration
    and returns the actual max completion UTC timestamp as `as_of_utc`; when explicitly supplied, strict PIT ceiling holds!
    """
    rk = validate_record_kind(record_kind)
    if type(allow_network) is not bool:
        raise Invalid("v4_allow_network_must_be_bool")
    if allow_network:
        assert_non_ci_network_allowed()

    paths = v4_paths(v4_data_dir, v3_data_dir=v3_data_dir)
    paths.root.mkdir(parents=True, exist_ok=True)
    explicit_cutoff = normalize_utc_key(as_of_utc) if as_of_utc is not None else None
    tax = load_v2_taxonomy()
    v2_con = load_v2_contract()
    v3_con = load_v3_extension_contract(v2_contract=v2_con, v2_taxonomy=tax)

    mkt_store = V3MarketStore(paths.market_db, taxonomy=tax, contract=v3_con)
    ev_store = V3EventStore(paths.events_db, taxonomy=tax)
    try:
        market_receipt = None
        events_receipt = None
        observed_ts: list[str] = []
        if include_market:
            resolved_369 = api_key_369
            resolved_ts = tushare_token
            if allow_network and market_transport is None and local_table_path is None:
                secrets = resolve_v3_env_secrets(require_369=False, require_tushare=False, require_deepseek=False)
                if resolved_369 is None:
                    resolved_369 = secrets.get("api_key_369")
                if resolved_ts is None:
                    resolved_ts = secrets.get("tushare_token")
            market_receipt = collect_market_day(
                trade_date=trade_date,
                store=mkt_store,
                as_of_utc=explicit_cutoff,
                run_id=run_id,
                record_kind=rk,
                origin_kind="live_capture",
                allow_network=allow_network,
                transport=market_transport,
                tushare_token=resolved_ts,
                api_key_369=resolved_369,
                akshare_runner=akshare_runner,
                local_table_path=local_table_path,
                calendar_path=calendar_path,
                clock=clock,
            )
            if isinstance(market_receipt, Mapping) and market_receipt.get("received_at_utc"):
                observed_ts.append(normalize_utc_key(str(market_receipt["received_at_utc"])))
        if include_events:
            events_receipt = collect_v3_sources(
                event_store=ev_store,
                market_store=mkt_store,  # Routes BLS macro observations safely into v4/market.sqlite3
                as_of_utc=explicit_cutoff,
                run_id=run_id,
                record_kind=rk,
                allow_network=allow_network,
                transport=source_transport,
                include_official=include_official,
                include_fast_news=include_fast_news,
                clock=clock,
            )
            if isinstance(events_receipt, Mapping) and events_receipt.get("received_at_utc"):
                observed_ts.append(normalize_utc_key(str(events_receipt["received_at_utc"])))
        effective_as_of = explicit_cutoff if explicit_cutoff is not None else (
            max(observed_ts) if observed_ts else normalize_utc_key(session_close_utc(trade_date))
        )
        return {
            "status": "OK",
            "trade_date": trade_date,
            "as_of_utc": effective_as_of,
            "record_kind": rk,
            "v4_market_db": str(paths.market_db),
            "v4_events_db": str(paths.events_db),
            "market_receipt": market_receipt,
            "events_receipt": events_receipt,
        }
    finally:
        mkt_store.close()
        ev_store.close()


def run_v4_daily(
    *,
    trade_date: str,
    run_id: str,
    as_of_utc: str | None = None,
    v4_data_dir: str | Path | None = None,
    v3_data_dir: str | Path | None = None,
    record_kind: str = "formal",
    input_record_kind: str = "formal",
    collect_first: bool = False,
    allow_network: bool = False,
    allow_llm: bool = False,
    allow_backfill_replay: bool = False,
    shadow_with_llm: bool = False,
    shadow_budget_dir: str | Path | None = None,
    persist: bool = True,
    publish: bool = True,
    model: str | None = None,
    max_calls_per_day: int = DEFAULT_MAX_CALLS_PER_DAY,
    llm_transport: Callable[..., Any] | None = None,
    market_transport: Callable[..., Any] | None = None,
    source_transport: Callable[..., Any] | None = None,
    akshare_runner: Callable[..., Any] | None = None,
    local_table_path: str | Path | None = None,
    major_negative_sectors: Sequence[str] = (),
    expectation_benchmarks: Mapping[str, Mapping[str, Any]] | None = None,
    verified_fundamental_facts: Mapping[str, Mapping[str, Any]] | None = None,
    controlled_watchlist_slot: Sequence[Mapping[str, Any]] = (),
    verified_security_master: Mapping[str, str] | None = None,
    mature_hit_rates: Mapping[str, Any] | None = None,
    permission_policy: Mapping[str, Mapping[str, bool]] | None = None,
    personal_extension_enabled: bool = False,
    calendar: Any | None = None,
    clock: Callable[[], str] | None = None,
) -> dict[str, Any]:
    """Execute full V4 Layer 1 post-close pipeline: (optional collect) -> PIT snapshot -> 0/1/2 review -> guarded 3-layer publish.

    Two-layer decoupling guarantee (N06):
    - `personal_extension_enabled` is accepted strictly as a no-op boundary parameter for Wave 0;
      toggling it NEVER alters Layer 1 snapshot, review verdicts, or any of the 3 reading layers!
    """
    _ = bool(personal_extension_enabled)  # Explicitly unused inside Layer 1 intelligence_core
    rk = validate_record_kind(record_kind)
    if type(allow_network) is not bool or type(allow_llm) is not bool:
        raise Invalid("v4_run_network_and_llm_flags_must_be_bool")
    if allow_network:
        assert_non_ci_network_allowed()

    explicit_cutoff = normalize_utc_key(as_of_utc) if as_of_utc is not None else None
    # P1-05: Check for an existing digest-verified review checkpoint BEFORE re-collecting when as_of_utc is omitted,
    # so crash-recovery retries on the same run_id reuse the exact original cutoff with 0 extra network calls / 0 extra POSTs!
    preloaded_review_res: dict[str, Any] | None = None
    cand_run_dir: Path | None = None
    if publish:
        paths_chk = v4_paths(v4_data_dir, v3_data_dir=v3_data_dir)
        cand_run_dir = _safe_run_dir(paths_chk.runs_dir, rk, run_id)
        for ckpt_name, nested_key in (("review_audit.json", "review_result"), ("review_checkpoint.json", None)):
            ckpt_path = cand_run_dir / ckpt_name
            if not ckpt_path.is_file():
                continue
            saved_obj = json.loads(ckpt_path.read_text(encoding="utf-8"))
            saved_rev = saved_obj.get(nested_key) if nested_key else saved_obj
            if not isinstance(saved_rev, dict):
                raise Invalid(f"v4_corrupt_saved_review:{ckpt_name}")
            verify_review_result_digest(saved_rev)
            saved_as_of = normalize_utc_key(str(saved_rev["as_of_utc"])) if saved_rev.get("as_of_utc") else None
            if (
                str(saved_rev.get("run_id") or "") != run_id
                or str(saved_rev.get("trade_date") or "") != trade_date
                or str(saved_rev.get("record_kind") or rk) != rk
                or (explicit_cutoff is not None and saved_as_of is not None and saved_as_of != explicit_cutoff)
            ):
                raise Invalid(f"v4_saved_review_identity_mismatch:{ckpt_name}")
            if preloaded_review_res is None:
                preloaded_review_res = saved_rev
                if explicit_cutoff is None and saved_as_of is not None:
                    explicit_cutoff = saved_as_of
            else:
                prev_as_of = (
                    normalize_utc_key(str(preloaded_review_res["as_of_utc"]))
                    if preloaded_review_res.get("as_of_utc")
                    else None
                )
                if (
                    saved_as_of != prev_as_of
                    or str(saved_rev.get("snapshot_id") or "") != str(preloaded_review_res.get("snapshot_id") or "")
                    or str(saved_rev.get("snapshot_digest") or "") != str(preloaded_review_res.get("snapshot_digest") or "")
                    or str(saved_rev.get("review_digest") or "") != str(preloaded_review_res.get("review_digest") or "")
                ):
                    raise Invalid(f"v4_saved_review_identity_mismatch:{ckpt_name}")

    collect_receipt = None
    if collect_first and preloaded_review_res is None:
        collect_receipt = collect_v4_day(
            trade_date=trade_date,
            run_id=run_id,
            as_of_utc=explicit_cutoff,
            v4_data_dir=v4_data_dir,
            v3_data_dir=v3_data_dir,
            record_kind=rk,
            allow_network=allow_network,
            market_transport=market_transport,
            source_transport=source_transport,
            akshare_runner=akshare_runner,
            local_table_path=local_table_path,
            clock=clock,
        )
    if explicit_cutoff is not None:
        cutoff = explicit_cutoff
    elif collect_receipt is not None and collect_receipt.get("as_of_utc"):
        cutoff = normalize_utc_key(str(collect_receipt["as_of_utc"]))
    else:
        cutoff = normalize_utc_key(session_close_utc(trade_date))

    replay_res = replay_v4_day(
        trade_date=trade_date,
        as_of_utc=cutoff,
        v4_data_dir=v4_data_dir,
        v3_data_dir=v3_data_dir,
        record_kind=rk,
        input_record_kind=input_record_kind,
        allow_backfill_replay=allow_backfill_replay,
        persist=persist,
        major_negative_sectors=major_negative_sectors,
        expectation_benchmarks=expectation_benchmarks,
        verified_fundamental_facts=verified_fundamental_facts,
        calendar=calendar,
        permission_policy=permission_policy,
    )
    snapshot = replay_res["snapshot"]

    # P1-09: Crash-recovery reuse — verify cryptographic review_digest AND exact snapshot binding!
    review_res: dict[str, Any] | None = None
    if publish and cand_run_dir is not None:
        for ckpt_name, nested_key in (("review_audit.json", "review_result"), ("review_checkpoint.json", None)):
            ckpt_path = cand_run_dir / ckpt_name
            if not ckpt_path.is_file():
                continue
            saved_obj = json.loads(ckpt_path.read_text(encoding="utf-8"))
            saved_rev = saved_obj.get(nested_key) if nested_key else saved_obj
            if not isinstance(saved_rev, dict):
                raise Invalid(f"v4_corrupt_saved_review:{ckpt_name}")
            verify_review_result_digest(saved_rev)
            if (
                str(saved_rev.get("run_id") or "") != run_id
                or str(saved_rev.get("snapshot_id") or "") != str(snapshot["snapshot_id"])
                or str(saved_rev.get("snapshot_digest") or "") != str(snapshot["snapshot_digest"])
            ):
                raise Invalid(f"v4_saved_review_snapshot_mismatch:{ckpt_name}")
            if review_res is None:
                review_res = saved_rev

    if review_res is None:
        review_res = run_v4_dynamic_review(
            snapshot,
            run_id=run_id,
            v4_data_dir=v4_data_dir,
            v3_data_dir=v3_data_dir,
            allow_llm=allow_llm,
            allow_network=allow_network,
            shadow_with_llm=shadow_with_llm,
            shadow_budget_dir=shadow_budget_dir,
            model=model,
            max_calls_per_day=max_calls_per_day,
            transport=llm_transport,
            permission_policy=permission_policy,
            mature_hit_rates=mature_hit_rates,
            clock=clock,
        )
        # Immediately seal immutable review_checkpoint.json BEFORE brief render/publish so any mid-publish crash recovers with 0 extra POSTs!
        if publish and cand_run_dir is not None:
            cand_run_dir.mkdir(parents=True, exist_ok=True)
            ckpt_bytes = (json.dumps(dict(review_res), ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8")
            _exclusive_publish_immutable(cand_run_dir / "review_checkpoint.json", ckpt_bytes)

    # P1-05: Filter any M3 corrections strictly by created_at_utc <= cutoff (never leak future corrections!)
    corr_summaries: list[dict[str, Any]] = []
    if persist:
        with V4ResearchLedger.open_readonly(v4_data_dir, v3_data_dir=v3_data_dir) as ro_led:
            prior_id = snapshot.get("prior_snapshot_id")
            if prior_id:
                for c_item in ro_led.list_corrections(str(prior_id), record_kind=rk):
                    c_ts = c_item.get("created_at_utc")
                    if type(c_ts) is str and normalize_utc_key(c_ts) <= cutoff:
                        corr_summaries.append(c_item)

    brief_res = render_and_publish_v4_brief(
        snapshot=snapshot,
        review_result=review_res,
        run_id=run_id,
        v4_data_dir=v4_data_dir,
        v3_data_dir=v3_data_dir,
        publish=publish,
        controlled_watchlist_slot=controlled_watchlist_slot,
        verified_security_master=verified_security_master,
        correction_summaries=corr_summaries,
        permission_policy=permission_policy,
    )

    return {
        "status": "OK",
        "run_id": run_id,
        "trade_date": trade_date,
        "as_of_utc": cutoff,
        "record_kind": rk,
        "snapshot_id": snapshot["snapshot_id"],
        "snapshot_digest": snapshot["snapshot_digest"],
        "replay_tag": snapshot["replay_tag"],
        "eligible_for_forward_stats": snapshot["eligible_for_forward_stats"],
        "collect_receipt": collect_receipt,
        "review_mode": review_res["review_mode"],
        "llm_posts_used": review_res["llm_posts_used"],
        "degraded": review_res["degraded"],
        "degraded_reason": review_res["degraded_reason"],
        "publish_status": brief_res["status"],
        "run_dir": brief_res["run_dir"],
        "rendered_modules": brief_res["rendered_modules"],
        "quick_summary_chars": brief_res["quick_summary_chars"],
        "standard_brief_chars": brief_res["standard_brief_chars"],
        "guard_passed": brief_res["guard_report"]["passed"],
        "review_result": review_res,
        "brief_result": brief_res,
        "snapshot": snapshot,
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Market Intelligence V4 Layer 1 CLI (Wave 0 Complete).")
    sub = parser.add_subparsers(dest="command", required=True)

    rn = sub.add_parser("run", help="Run full V4 post-close pipeline: snapshot -> dynamic 0/1/2 review -> guarded 3-layer brief.")
    rn.add_argument("--trade-date", required=True)
    rn.add_argument("--run-id", required=True)
    rn.add_argument("--as-of-utc", default=None)
    rn.add_argument("--v4-data-dir", default=None)
    rn.add_argument("--v3-data-dir", default=None)
    rn.add_argument("--record-kind", default="formal")
    rn.add_argument("--input-record-kind", default="formal")
    rn.add_argument("--collect-first", action="store_true")
    rn.add_argument("--allow-network", action="store_true")
    rn.add_argument("--allow-llm", action="store_true")
    rn.add_argument("--allow-backfill-replay", action="store_true")
    rn.add_argument("--shadow-with-llm", action="store_true")
    rn.add_argument("--shadow-budget-dir", default=None)
    rn.add_argument("--no-persist", action="store_true")
    rn.add_argument("--no-publish", action="store_true")
    rn.add_argument("--model", default=None)
    rn.add_argument("--max-calls-per-day", type=int, default=DEFAULT_MAX_CALLS_PER_DAY)
    rn.add_argument("--json", action="store_true", dest="as_json")

    bm = sub.add_parser("benchmark", help="Paired blind benchmark kit vs ChatGPT Scheduled Tasks.")
    bm.add_argument("action", choices=("init", "prereq", "seal", "score", "audit", "evaluate"))
    bm.add_argument("--v4-data-dir", default=None)
    bm.add_argument("--window-id", required=True)
    bm.add_argument("--payload-json", default=None, help="JSON string or @path to JSON payload for action.")
    bm.add_argument("--json", action="store_true", dest="as_json")

    rp = sub.add_parser("replay", help="Zero-LLM point-in-time historical replay over V4 + read-only V3 stores.")
    rp.add_argument("--trade-date", required=True)
    rp.add_argument("--as-of-utc", default=None)
    rp.add_argument("--v4-data-dir", default=None)
    rp.add_argument("--v3-data-dir", default=None)
    rp.add_argument("--record-kind", default="replay")
    rp.add_argument("--input-record-kind", default="formal")
    rp.add_argument("--no-backfill-replay", action="store_true")
    rp.add_argument("--no-persist", action="store_true")
    rp.add_argument("--json", action="store_true", dest="as_json")

    cl = sub.add_parser("collect", help="Reuse V3 collectors writing strictly into isolated v4/{market,events}.sqlite3.")
    cl.add_argument("--trade-date", required=True)
    cl.add_argument("--run-id", required=True)
    cl.add_argument("--as-of-utc", default=None)
    cl.add_argument("--v4-data-dir", default=None)
    cl.add_argument("--v3-data-dir", default=None)
    cl.add_argument("--record-kind", default="formal")
    cl.add_argument("--allow-network", action="store_true")
    cl.add_argument("--local-table-path", default=None)
    cl.add_argument("--json", action="store_true", dest="as_json")

    wt = sub.add_parser("watch", help="Manage user long-term tracked events (<=10 active).")
    wt.add_argument("action", choices=("list", "add", "update"))
    wt.add_argument("--v4-data-dir", default=None)
    wt.add_argument("--tracked-id", default=None)
    wt.add_argument("--theme-id", default="general")
    wt.add_argument("--title", default=None)
    wt.add_argument("--reason", default=None)
    wt.add_argument("--key-variables", default=None)
    wt.add_argument("--next-node", default=None)
    wt.add_argument("--status", default=None)
    wt.add_argument("--summary", default=None)
    wt.add_argument("--timestamp-utc", default=None)
    wt.add_argument("--json", action="store_true", dest="as_json")

    fb = sub.add_parser("feedback", help="Record append-only 10-second user feedback.")
    fb.add_argument("--v4-data-dir", default=None)
    fb.add_argument("--record-kind", default="formal")
    fb.add_argument("--target-kind", required=True)
    fb.add_argument("--target-id", required=True)
    fb.add_argument("--action", required=True)
    fb.add_argument("--timestamp-utc", required=True)
    fb.add_argument("--note", default="")
    fb.add_argument("--json", action="store_true", dest="as_json")

    cr = sub.add_parser("correct", help="Append an M3 supersedes correction record.")
    cr.add_argument("--v4-data-dir", default=None)
    cr.add_argument("--record-kind", default="formal")
    cr.add_argument("--target-kind", required=True, choices=("snapshot", "judgment"))
    cr.add_argument("--root-id", required=True)
    cr.add_argument("--supersedes-id", required=True)
    cr.add_argument("--timestamp-utc", required=True)
    cr.add_argument("--error-reason", required=True)
    cr.add_argument("--affected-object", action="append", required=True)
    cr.add_argument("--evidence-change", action="append", required=True)
    cr.add_argument("--summary", required=True)
    cr.add_argument("--publish-addendum", action="store_true")
    cr.add_argument("--json", action="store_true", dest="as_json")

    return parser


def _load_cli_json_payload(raw: str | None) -> dict[str, Any]:
    if not raw:
        raise Invalid("v4_cli_payload_json_required")
    if raw.startswith("@"):
        data = json.loads(Path(raw[1:]).read_text(encoding="utf-8"))
    else:
        data = json.loads(raw)
    if not isinstance(data, dict):
        raise Invalid("v4_cli_payload_must_be_json_object")
    return data


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "run":
            v3_dir = args.v3_data_dir if args.v3_data_dir is not None else default_v3_data_dir()
            res = run_v4_daily(
                trade_date=args.trade_date,
                run_id=args.run_id,
                as_of_utc=args.as_of_utc,
                v4_data_dir=args.v4_data_dir,
                v3_data_dir=v3_dir,
                record_kind=args.record_kind,
                input_record_kind=args.input_record_kind,
                collect_first=bool(args.collect_first),
                allow_network=bool(args.allow_network),
                allow_llm=bool(args.allow_llm),
                allow_backfill_replay=bool(args.allow_backfill_replay),
                shadow_with_llm=bool(args.shadow_with_llm),
                shadow_budget_dir=args.shadow_budget_dir,
                persist=not args.no_persist,
                publish=not args.no_publish,
                model=args.model,
                max_calls_per_day=int(args.max_calls_per_day),
            )
            compact = {k: v for k, v in res.items() if k not in ("snapshot", "review_result", "brief_result")}
            if args.as_json:
                print(json.dumps(compact, ensure_ascii=False, sort_keys=True))
            else:
                print(
                    f"V4 盘后流水线完成｜{compact['trade_date']}｜mode={compact['review_mode']}｜"
                    f"POST={compact['llm_posts_used']}｜status={compact['publish_status']}｜"
                    f"modules={len(compact['rendered_modules'])}｜dir={compact['run_dir']}"
                )
            return 0

        if args.command == "benchmark":
            with V4BlindBenchmarkStore(args.v4_data_dir) as bstore:
                if args.action == "evaluate":
                    out_b: Any = {"status": "OK", "evaluation": bstore.evaluate_window(args.window_id)}
                else:
                    payload = _load_cli_json_payload(args.payload_json)
                    if args.action == "init":
                        out_b = {"status": "OK", "window": bstore.create_window(window_id=args.window_id, **payload)}
                    elif args.action == "prereq":
                        out_b = {"status": "OK", "prereq": bstore.register_day_prerequisites(window_id=args.window_id, **payload)}
                    elif args.action == "seal":
                        out_b = {"status": "OK", "blind_packet": bstore.seal_pair_and_blind(window_id=args.window_id, **payload)}
                    elif args.action == "score":
                        out_b = {"status": "OK", "unblinded": bstore.record_blind_scores(window_id=args.window_id, **payload)}
                    else:
                        out_b = {"status": "OK", "audit": bstore.record_objective_audit(window_id=args.window_id, **payload)}
            print(json.dumps(out_b, ensure_ascii=False, sort_keys=True))
            return 0
        if args.command == "replay":
            v3_dir = args.v3_data_dir if args.v3_data_dir is not None else default_v3_data_dir()
            res = replay_v4_day(
                trade_date=args.trade_date,
                as_of_utc=args.as_of_utc,
                v4_data_dir=args.v4_data_dir,
                v3_data_dir=v3_dir,
                record_kind=args.record_kind,
                input_record_kind=args.input_record_kind,
                allow_backfill_replay=not args.no_backfill_replay,
                persist=not args.no_persist,
            )
            compact = {k: v for k, v in res.items() if k != "snapshot"}
            if args.as_json:
                print(json.dumps(compact, ensure_ascii=False, sort_keys=True))
            else:
                st = compact["market_state_3d"]
                print(
                    f"V4 零模型回放完成｜{compact['trade_date']}｜快照={compact['snapshot_id']}｜"
                    f"市场={st.get('structure_zh')}/{st.get('evolution_zh')}｜"
                    f"背离={compact['anomaly_count']}｜七日雷达={compact['radar_count']}/{compact['total_evaluated_candidates']}｜"
                    f"Delta={compact['delta_count']}"
                )
            return 0

        if args.command == "collect":
            res = collect_v4_day(
                trade_date=args.trade_date,
                run_id=args.run_id,
                as_of_utc=args.as_of_utc,
                v4_data_dir=args.v4_data_dir,
                v3_data_dir=args.v3_data_dir,
                record_kind=args.record_kind,
                allow_network=bool(args.allow_network),
                local_table_path=args.local_table_path,
            )
            if args.as_json:
                print(json.dumps(res, ensure_ascii=False, sort_keys=True, default=str))
            else:
                print(f"V4 采集完成｜{res['trade_date']}｜market={res['v4_market_db']}｜events={res['v4_events_db']}")
            return 0

        if args.command == "watch":
            if args.action == "list":
                with V4ResearchLedger.open_readonly(args.v4_data_dir) as ledger:
                    out: Any = {"status": "OK", "items": ledger.list_tracked_events()}
            else:
                with V4ResearchLedger(args.v4_data_dir) as ledger:
                    if args.action == "add":
                        out = {
                            "status": "OK",
                            "item": ledger.add_tracked_event(
                                theme_id=args.theme_id,
                                title=args.title,
                                reason=args.reason,
                                key_variables=args.key_variables,
                                next_verification_node=args.next_node,
                                created_at_utc=args.timestamp_utc,
                            ),
                        }
                    else:
                        out = {
                            "status": "OK",
                            "item": ledger.update_tracked_event(
                                tracked_id=args.tracked_id,
                                updated_at_utc=args.timestamp_utc,
                                status=args.status,
                                last_change_summary=args.summary,
                                next_verification_node=args.next_node,
                            ),
                        }
            if args.as_json:
                print(json.dumps(out, ensure_ascii=False, sort_keys=True))
            else:
                print(json.dumps(out, ensure_ascii=False))
            return 0

        if args.command == "feedback":
            with V4ResearchLedger(args.v4_data_dir) as ledger:
                item = ledger.record_feedback(
                    record_kind=args.record_kind,
                    target_kind=args.target_kind,
                    target_id=args.target_id,
                    action=args.action,
                    created_at_utc=args.timestamp_utc,
                    note=args.note,
                )
            out = {"status": "OK", "feedback": item}
            print(json.dumps(out, ensure_ascii=False, sort_keys=True))
            return 0

        if args.command == "correct":
            with V4ResearchLedger(args.v4_data_dir) as ledger:
                item = ledger.record_m3_correction(
                    record_kind=args.record_kind,
                    target_kind=args.target_kind,
                    root_id=args.root_id,
                    supersedes_id=args.supersedes_id,
                    created_at_utc=args.timestamp_utc,
                    error_reason=args.error_reason,
                    affected_objects=args.affected_object,
                    evidence_changes=args.evidence_change,
                    corrected_summary=args.summary,
                )
            addendum = None
            if args.publish_addendum:
                addendum = publish_v4_correction_addendum(
                    correction_record=item,
                    v4_data_dir=args.v4_data_dir,
                )
            out = {"status": "OK", "correction": item, "addendum": addendum}
            print(json.dumps(out, ensure_ascii=False, sort_keys=True))
            return 0
    except Invalid as exc:
        if getattr(args, "as_json", False):
            print(json.dumps({"status": "ERROR", "error": str(exc)}, ensure_ascii=False, sort_keys=True))
        else:
            print(f"V4 执行失败：{exc}")
        return 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
