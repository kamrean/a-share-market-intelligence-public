"""Pre-LLM dual-evidence adjudicator locking max_allowed_level (L1-L5) for V2 Stage 3."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
import json
from pathlib import Path
from typing import Any

from .models import digest, instant
from .v2_contracts import V2Contract, V2Taxonomy, load_v2_contract, load_v2_taxonomy
from .v2_event_ingest import SHANGHAI_TZ
from .v2_event_store import TradingCalendar
from .v2_formulas import ComponentResult, Stage3FormulaBundle, _fmt_dec, evaluate_all_formulas
from .v2_stage3_snapshot import (
    DEFAULT_LOOKBACK_DAYS,
    MacroSeriesInput,
    PointInTimeEvent,
    Stage3InputSnapshot,
    load_stage3_snapshot,
)

_ZERO = Decimal("0")
_HUNDRED = Decimal("100")

_MARKET_REQUIRED_KEYS = (
    ("f1_ret_1d", 1),
    ("f1_ret_5d", 1),
    ("f2_ratio_5d", 2),
    ("f3_style_spread_1d_pct", 3),
)

_SECTOR_REQUIRED_KEYS = (
    ("f6_rs_1d", 6),
    ("f6_rs_5d", 6),
    ("f7_turnover_share", 7),
    ("f7_turnover_share_delta_5d_pct", 7),
    ("f8_sector_turnover_ratio_5d", 8),
    ("f9_price_volume_state", 9),
    ("f10_return_percentile", 10),
    ("f10_return_streak", 10),
)


def _dedup_refs(refs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    seen: set[str] = set()
    unique: list[dict[str, Any]] = []
    for ref in refs:
        key = json.dumps(ref, sort_keys=True, ensure_ascii=False)
        if key not in seen:
            seen.add(key)
            unique.append(ref)
    return unique


def _evaluate_pv_strength(
    sec_comps: dict[str, ComponentResult],
    contract: V2Contract,
) -> tuple[str, list[str], list[dict[str, Any]]]:
    """Classify price-volume regime strictly within single 'price_volume' dimension."""
    th = contract.thresholds
    strong_bull_rs5 = Decimal(str(th["strong_bull_rs5_min"]))
    bull_rs5 = Decimal(str(th["bull_rs5_min"]))
    bear_rs5 = Decimal(str(th["bear_rs5_max"]))
    strong_bear_rs5 = Decimal(str(th["strong_bear_rs5_max"]))
    flat_band = Decimal(str(th["flat_return_band_pct"])) / _HUNDRED

    rs_5 = sec_comps["f6_rs_5d"].value_decimal
    rs_1 = sec_comps["f6_rs_1d"].value_decimal
    f9 = sec_comps["f9_price_volume_state"]
    r_1 = Decimal(str(f9.intermediates["sector_ret_1d"]))
    vr_5d = sec_comps["f8_sector_turnover_ratio_5d"].value_decimal
    assert rs_5 is not None and rs_1 is not None and vr_5d is not None

    state = str(f9.value)
    is_stagnation = bool(f9.intermediates.get("is_stagnation"))
    is_heavy_drop = bool(f9.intermediates.get("is_heavy_drop"))

    flags: list[dict[str, Any]] = []
    triggers: list[str] = []

    if is_stagnation or state == "volume_surge_stagnation":
        flags.append(
            {
                "code": "pv_stagnation",
                "severity": "blocking_buy",
                "formula_id": 9,
                "detail": f"turnover_ratio={_fmt_dec(vr_5d)}, ret_1d={_fmt_dec(r_1)}",
            }
        )
    if is_heavy_drop:
        flags.append(
            {
                "code": "pv_heavy_drop",
                "severity": "advisory",
                "formula_id": 9,
                "detail": f"turnover_ratio={_fmt_dec(vr_5d)}, ret_1d={_fmt_dec(r_1)}",
            }
        )
    if state == "volume_surge_drop":
        flags.append(
            {
                "code": "pv_volume_surge_drop",
                "severity": "blocking_buy",
                "formula_id": 9,
                "detail": f"turnover_ratio={_fmt_dec(vr_5d)}, ret_1d={_fmt_dec(r_1)}",
            }
        )
    if state == "volume_shrink_rise":
        flags.append(
            {
                "code": "pv_volume_shrink_rise",
                "severity": "advisory",
                "formula_id": 9,
                "detail": f"shrink_rise blocks L1 strong buy (vr={_fmt_dec(vr_5d)})",
            }
        )

    if (
        rs_5 >= strong_bull_rs5
        and rs_1 >= _ZERO
        and state == "volume_surge_rise"
        and not is_stagnation
        and not is_heavy_drop
    ):
        triggers.extend(["rs_5d_strong_bull", "f9_volume_surge_rise", "rs_1d_non_negative"])
        return "strong_bull", triggers, flags

    if (
        rs_5 >= bull_rs5
        and r_1 > -flat_band
        and state not in ("volume_surge_stagnation", "volume_surge_drop", "volume_shrink_pullback")
        and not is_stagnation
        and not is_heavy_drop
    ):
        triggers.extend(["rs_5d_bull", f"f9_{state}"])
        return "bull", triggers, flags

    if rs_5 <= strong_bear_rs5 and rs_1 <= _ZERO and is_heavy_drop and state == "volume_surge_drop":
        triggers.extend(["rs_5d_strong_bear", "f9_heavy_drop", "rs_1d_non_positive"])
        return "strong_bear", triggers, flags

    if (
        rs_5 <= bear_rs5
        and state != "volume_surge_rise"
        and (
            state
            in ("volume_surge_drop", "volume_surge_stagnation", "normal_volume_drop", "volume_shrink_pullback")
            or rs_1 < -flat_band
        )
    ):
        triggers.extend(["rs_5d_bear", f"f9_{state}"])
        return "bear", triggers, flags

    return "neutral", triggers, flags


def _screen_sector_events(
    *,
    sector_code: str,
    snapshot: Stage3InputSnapshot,
    bundle: Stage3FormulaBundle,
    contract: V2Contract,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    trade_d = date.fromisoformat(snapshot.trade_date)
    max_td = int(contract.events_and_archive["awaiting_verification_max_trading_days"])

    qualified_bull: list[dict[str, Any]] = []
    qualified_bear: list[dict[str, Any]] = []
    excluded: list[dict[str, Any]] = []

    for ev in snapshot.events_as_of:
        if sector_code not in ev.impact_sectors:
            continue

        f13 = bundle.resonance_components.get((ev.event_id, sector_code))
        f12 = bundle.event_components.get(ev.event_id)

        excl_reason: str | None = None
        if ev.effective_conflict:
            excl_reason = "event_conflict"
        elif ev.historical_state_unverifiable:
            excl_reason = ev.unverifiable_reason or "historical_state_unverifiable"
        elif ev.effective_status in ("upcoming", "rescheduled"):
            excl_reason = "future_reminder_not_realized_evidence"
        elif ev.effective_status == "awaiting_verification":
            excl_reason = "awaiting_verification_not_confirmed"
        elif ev.effective_status != "confirmed":
            excl_reason = f"event_status_{ev.effective_status}"
        elif ev.impact_level not in ("high", "medium"):
            excl_reason = f"insufficient_event_impact:{ev.impact_level}"
        elif ev.effective_direction not in ("bullish", "bearish"):
            excl_reason = f"non_directional_event:{ev.effective_direction}"
        elif ev.resonance_anchor_utc is None:
            excl_reason = "missing_confirmation_timestamp"
        else:
            anchor_d = instant(ev.resonance_anchor_utc).astimezone(SHANGHAI_TZ).date()
            if anchor_d > trade_d:
                excl_reason = "future_event_anchor"
            elif (trade_d - anchor_d).days > 7:
                excl_reason = "stale_confirmed_event_over_7d"
            elif f13 is not None and f13.intermediates.get("stale_window"):
                excl_reason = f"stale_confirmed_event_over_{max_td}td"

        if excl_reason is not None:
            excluded.append(
                {
                    "event_id": ev.event_id,
                    "title": ev.title,
                    "effective_status": ev.effective_status,
                    "effective_direction": ev.effective_direction,
                    "impact_level": ev.impact_level,
                    "reason": excl_reason,
                }
            )
            continue

        res_status = f13.status if f13 is not None else "missing"
        res_passed = bool(f13 is not None and f13.status == "ok" and f13.intermediates.get("resonance_passed"))
        res_reason = f13.reason_code if f13 is not None else "missing_resonance_component"
        if f13 is not None and f13.status == "ok" and not res_passed:
            res_reason = "resonance_threshold_not_met"

        entry = {
            "event_id": ev.event_id,
            "canonical_key": ev.canonical_key,
            "title": ev.title,
            "impact_level": ev.impact_level,
            "direction": ev.effective_direction,
            "direction_source": ev.direction_source,
            "confirmed_at_utc": ev.confirmed_at_utc,
            "resonance_anchor_utc": ev.resonance_anchor_utc,
            "f12_heat": f12.value if (f12 is not None and f12.status == "ok") else None,
            "f13_status": res_status,
            "f13_passed": res_passed,
            "f13_reason": res_reason,
            "f13_abnormal_return": f13.intermediates.get("abnormal_return") if f13 is not None else None,
            "f13_abnormal_volume_ratio": f13.intermediates.get("abnormal_volume_ratio") if f13 is not None else None,
            "evidence_refs": list(ev.evidence_refs),
        }
        if ev.effective_direction == "bullish":
            qualified_bull.append(entry)
        else:
            qualified_bear.append(entry)

    return qualified_bull, qualified_bear, excluded


def _missing_short_core_requirements(
    market_comps: dict[str, ComponentResult],
    sec_comps: dict[str, ComponentResult],
) -> list[str]:
    missing: list[str] = []
    for key, fid in _MARKET_REQUIRED_KEYS:
        comp = market_comps[key]
        if comp.status != "ok":
            missing.append(f"missing_required_f{fid}:{key}:{comp.reason_code}")
    for key, fid in _SECTOR_REQUIRED_KEYS:
        comp = sec_comps[key]
        if comp.status != "ok":
            missing.append(f"missing_required_f{fid}:{key}:{comp.reason_code}")
    return missing


def _auxiliary_flags(
    market_comps: dict[str, ComponentResult],
    sec_comps: dict[str, ComponentResult],
    bundle: Stage3FormulaBundle,
) -> list[dict[str, Any]]:
    flags: list[dict[str, Any]] = []
    long_missing = []
    for k in ("f1_ret_20d", "f2_ratio_20d", "f4_bias_20d", "f4_bias_60d", "f5_log_vol_20d", "f5_max_drawdown_20d"):
        if market_comps[k].status != "ok":
            long_missing.append(f"{k}:{market_comps[k].reason_code}")
    if sec_comps["f11_vol_adjusted_momentum"].status != "ok":
        long_missing.append(
            f"f11_vol_adjusted_momentum:{sec_comps['f11_vol_adjusted_momentum'].reason_code}"
        )
    if long_missing:
        flags.append(
            {
                "code": "long_window_unavailable",
                "severity": "advisory",
                "formula_id": None,
                "detail": ",".join(long_missing[:4]),
            }
        )

    macro_non_ok = [
        f"{sid}:{comp.reason_code}"
        for sid, comp in sorted(bundle.macro_components.items())
        if comp.status != "ok"
    ]
    if macro_non_ok:
        flags.append(
            {
                "code": "macro_unavailable",
                "severity": "advisory",
                "formula_id": 14,
                "detail": ",".join(macro_non_ok[:3]),
            }
        )
    return flags


def adjudicate_stage3(
    snapshot: Stage3InputSnapshot,
    bundle: Stage3FormulaBundle,
    *,
    contract: V2Contract | None = None,
    taxonomy: V2Taxonomy | None = None,
) -> dict[str, Any]:
    """Compute pre-LLM max_allowed_level and traceable dual-evidence verdicts across all 31 sectors."""
    con = contract if contract is not None else load_v2_contract()
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    sell_semantics = str(con.signals["sell_semantics_non_holder"])

    future_reminders_by_sector: dict[str, list[str]] = {s.sector_code: [] for s in tax.sectors}
    for rem in snapshot.due_reminders_as_of.get("due_reminders", ()):
        for sc in rem.get("impact_sectors", ()):
            if sc in future_reminders_by_sector:
                future_reminders_by_sector[sc].append(str(rem["event_id"]))

    adjudications: list[dict[str, Any]] = []
    level_counts = {lvl: 0 for lvl in con.signals["levels"]}

    for entry in tax.sectors:
        sec_code = entry.sector_code
        sec_comps = bundle.sector_components[sec_code]
        missing_req = _missing_short_core_requirements(bundle.market_components, sec_comps)
        qualified_bull, qualified_bear, excluded_events = _screen_sector_events(
            sector_code=sec_code,
            snapshot=snapshot,
            bundle=bundle,
            contract=con,
        )

        aux_flags = _auxiliary_flags(bundle.market_components, sec_comps, bundle)
        pv_refs: list[dict[str, Any]] = []
        for comp in (*bundle.market_components.values(), *sec_comps.values()):
            pv_refs.extend(comp.input_refs)

        if missing_req:
            pv_strength = "unavailable"
            pv_triggers: list[str] = []
            pv_flags: list[dict[str, Any]] = []
            lock_reasons = list(missing_req)
            tier_downgrade_reasons: list[str] = []
            max_level = "L3"
            directional_side = "observe"
        else:
            pv_strength, pv_triggers, pv_flags = _evaluate_pv_strength(sec_comps, con)
            lock_reasons = []
            tier_downgrade_reasons = []
            max_level = "L3"
            directional_side = "observe"

            if qualified_bull and qualified_bear:
                ev_dir = "conflict"
            elif qualified_bull:
                ev_dir = "bullish"
            elif qualified_bear:
                ev_dir = "bearish"
            else:
                ev_dir = "none"

            if pv_strength == "neutral":
                lock_reasons.append("price_volume_neutral_or_mixed")
            elif ev_dir == "conflict":
                lock_reasons.append("conflicting_verified_events_for_sector")
            elif pv_strength in ("strong_bull", "bull"):
                if ev_dir == "none":
                    if future_reminders_by_sector[sec_code] or any(
                        e["reason"] == "future_reminder_not_realized_evidence" for e in excluded_events
                    ):
                        lock_reasons.append("only_future_or_unconfirmed_events_not_realized_evidence")
                    else:
                        lock_reasons.append("missing_verified_bullish_event")
                elif ev_dir == "bearish":
                    lock_reasons.append("price_volume_event_direction_conflict")
                else:
                    l1_candidates = [
                        e
                        for e in qualified_bull
                        if e["impact_level"] == "high" and e["f13_passed"]
                    ]
                    if pv_strength == "strong_bull" and l1_candidates:
                        max_level = "L1"
                        directional_side = "buy"
                    else:
                        max_level = "L2"
                        directional_side = "buy"
                        if pv_strength != "strong_bull":
                            tier_downgrade_reasons.append("pv_strength_below_strong_bull")
                        if not any(e["impact_level"] == "high" for e in qualified_bull):
                            tier_downgrade_reasons.append("no_high_impact_bullish_event_for_l1")
                        elif not l1_candidates:
                            reasons_f13 = [e["f13_reason"] or e["f13_status"] for e in qualified_bull if e["impact_level"] == "high"]
                            tier_downgrade_reasons.append(f"f13_l1_blocked:{reasons_f13[0]}")
            elif pv_strength in ("strong_bear", "bear"):
                if ev_dir == "none":
                    if future_reminders_by_sector[sec_code] or any(
                        e["reason"] == "future_reminder_not_realized_evidence" for e in excluded_events
                    ):
                        lock_reasons.append("only_future_or_unconfirmed_events_not_realized_evidence")
                    else:
                        lock_reasons.append("missing_verified_bearish_event")
                elif ev_dir == "bullish":
                    lock_reasons.append("price_volume_event_direction_conflict")
                else:
                    l5_candidates = [
                        e
                        for e in qualified_bear
                        if e["impact_level"] == "high" and e["f13_passed"]
                    ]
                    if pv_strength == "strong_bear" and l5_candidates:
                        max_level = "L5"
                        directional_side = "sell"
                    else:
                        max_level = "L4"
                        directional_side = "sell"
                        if pv_strength != "strong_bear":
                            tier_downgrade_reasons.append("pv_strength_below_strong_bear")
                        if not any(e["impact_level"] == "high" for e in qualified_bear):
                            tier_downgrade_reasons.append("no_high_impact_bearish_event_for_l5")
                        elif not l5_candidates:
                            reasons_f13 = [e["f13_reason"] or e["f13_status"] for e in qualified_bear if e["impact_level"] == "high"]
                            tier_downgrade_reasons.append(f"f13_l5_blocked:{reasons_f13[0]}")

        supporting_events = qualified_bull if directional_side == "buy" else (
            qualified_bear if directional_side == "sell" else (qualified_bull + qualified_bear)
        )
        ev_refs: list[dict[str, Any]] = []
        res_refs: list[dict[str, Any]] = []
        for ev_item in supporting_events:
            ev_refs.extend(ev_item["evidence_refs"])
            f13_comp = bundle.resonance_components.get((ev_item["event_id"], sec_code))
            if f13_comp is not None:
                res_refs.extend(f13_comp.input_refs)

        level_counts[max_level] += 1
        adjudications.append(
            {
                "sector_code": sec_code,
                "name_zh": entry.name_zh,
                "max_allowed_level": max_level,
                "directional_side": directional_side,
                "sell_semantics": sell_semantics if max_level in ("L4", "L5") else None,
                "dimensions_satisfied": (
                    ["price_volume", "verified_event"]
                    if max_level != "L3"
                    else (["price_volume"] if not missing_req and pv_strength != "neutral" else [])
                ),
                "price_volume_dimension": {
                    "dimension_group": con.signals["price_volume_single_dimension_group"],
                    "strength": pv_strength,
                    "triggers": pv_triggers,
                    "f6_rs_1d": sec_comps["f6_rs_1d"].value,
                    "f6_rs_5d": sec_comps["f6_rs_5d"].value,
                    "f7_turnover_share": sec_comps["f7_turnover_share"].value,
                    "f7_turnover_share_delta_5d_pct": sec_comps["f7_turnover_share_delta_5d_pct"].value,
                    "f8_turnover_ratio_5d": sec_comps["f8_sector_turnover_ratio_5d"].value,
                    "f9_state": sec_comps["f9_price_volume_state"].value,
                    "f10_return_percentile": sec_comps["f10_return_percentile"].value,
                    "f10_return_streak": sec_comps["f10_return_streak"].value,
                    "f11_vol_adjusted_momentum": sec_comps["f11_vol_adjusted_momentum"].value,
                },
                "event_dimension": {
                    "qualified_bull_events": [
                        {k: v for k, v in e.items() if k != "evidence_refs"} for e in qualified_bull
                    ],
                    "qualified_bear_events": [
                        {k: v for k, v in e.items() if k != "evidence_refs"} for e in qualified_bear
                    ],
                    "excluded_events": excluded_events,
                    "future_due_reminder_ids": future_reminders_by_sector[sec_code],
                },
                "lock_reasons": lock_reasons,
                "tier_downgrade_reasons": tier_downgrade_reasons,
                "risk_flags": pv_flags + aux_flags,
                "evidence_refs": {
                    "price_volume": _dedup_refs(pv_refs),
                    "events": _dedup_refs(ev_refs),
                    "resonance": _dedup_refs(res_refs),
                },
            }
        )

    snapshot_digest = digest(
        {
            "trade_date": snapshot.trade_date,
            "as_of_utc": snapshot.as_of_utc,
            "taxonomy_version": snapshot.taxonomy_version,
            "market_dates": sorted(snapshot.market_by_date.keys()),
            "sector_dates": sorted(snapshot.sector_panels_by_date.keys()),
            "event_ids": [e.event_id for e in snapshot.events_as_of],
            "macro_ids": [m.series_id for m in snapshot.macro_series],
        }
    )

    return {
        "schema_version": 1,
        "run_id": snapshot.run_id,
        "trade_date": snapshot.trade_date,
        "as_of_utc": snapshot.as_of_utc,
        "taxonomy_version": snapshot.taxonomy_version,
        "contract_version": snapshot.contract_version,
        "market_history_note": snapshot.market_history_note,
        "input_digest": snapshot_digest,
        "calendar_status": {
            "calendar_covers_trade_date": snapshot.calendar_covers_trade_date,
            "trade_date_is_trading_day": snapshot.trade_date_is_trading_day,
            "aligned_trading_days_count": len(snapshot.aligned_trading_dates),
            "warnings": list(snapshot.snapshot_warnings),
        },
        "coverage_summary": {
            **bundle.cross_section_meta,
            "market_days_loaded": len(snapshot.market_by_date),
            "sector_panel_days_loaded": len(snapshot.sector_panels_by_date),
            "visible_events_count": len(snapshot.events_as_of),
            "due_reminders_count": len(snapshot.due_reminders_as_of.get("due_reminders", ())),
        },
        "market_formulas": {k: v.to_dict() for k, v in bundle.market_components.items()},
        "benchmark_summaries": {
            sym: {k: v.to_dict() for k, v in comps.items()}
            for sym, comps in bundle.benchmark_summaries.items()
        },
        "sector_formulas": {
            sc: {k: v.to_dict() for k, v in comps.items()}
            for sc, comps in bundle.sector_components.items()
        },
        "event_formulas": {
            "f12_heat_proximity": {eid: c.to_dict() for eid, c in bundle.event_components.items()},
            "f13_resonance": {
                f"{eid}:{sc}": c.to_dict()
                for (eid, sc), c in sorted(bundle.resonance_components.items())
            },
        },
        "macro_formula": {k: v.to_dict() for k, v in bundle.macro_components.items()},
        "sector_adjudications": adjudications,
        "summary_counts": {
            "levels": level_counts,
            "directional_sectors": [
                {
                    "sector_code": a["sector_code"],
                    "name_zh": a["name_zh"],
                    "max_allowed_level": a["max_allowed_level"],
                    "directional_side": a["directional_side"],
                }
                for a in adjudications
                if a["max_allowed_level"] != "L3"
            ],
            "forced_observe_count": level_counts["L3"],
        },
    }


def run_stage3_pipeline(
    *,
    market_db_path: str | Path,
    event_db_path: str | Path,
    calendar: TradingCalendar | str | Path,
    trade_date: str,
    as_of_utc: str,
    run_id: str | None = None,
    taxonomy_version: str | None = None,
    lookback_days: int = DEFAULT_LOOKBACK_DAYS,
    macro_json_path: str | Path | None = None,
    macro_series: tuple[MacroSeriesInput, ...] = (),
    event_annotations_path: str | Path | None = None,
    event_annotations: list[dict[str, str]] | None = None,
    contract: V2Contract | None = None,
    taxonomy: V2Taxonomy | None = None,
) -> dict[str, Any]:
    """Read-only end-to-end Stage 3 runner returning the full adjudicated private diagnostic JSON."""
    con = contract if contract is not None else load_v2_contract()
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    snapshot = load_stage3_snapshot(
        market_db_path=market_db_path,
        event_db_path=event_db_path,
        calendar=calendar,
        trade_date=trade_date,
        as_of_utc=as_of_utc,
        run_id=run_id,
        taxonomy_version=taxonomy_version,
        lookback_days=lookback_days,
        macro_json_path=macro_json_path,
        macro_series=macro_series,
        event_annotations_path=event_annotations_path,
        event_annotations=event_annotations,
        contract=con,
        taxonomy=tax,
    )
    bundle = evaluate_all_formulas(snapshot, contract=con, taxonomy=tax)
    return adjudicate_stage3(snapshot, bundle, contract=con, taxonomy=tax)
