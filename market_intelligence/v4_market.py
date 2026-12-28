"""V4 Layer 1 deterministic market structure, 31-sector rotation, 4-state hysteresis & Wave 0 anomalies."""

from __future__ import annotations

from decimal import Decimal, ROUND_HALF_UP
from fractions import Fraction
from typing import Any, Mapping, Sequence

from .models import Invalid
from .v2_contracts import V2Taxonomy, load_v2_taxonomy
from .v3_calendar import build_builtin_v3_calendar, prev_trading_day

DEFAULT_BENCHMARK = "000001.SH"
EXPECTED_UNIVERSE_SIZE = 31

STATE_LABELS_ZH: dict[str, str] = {
    "relative_weak": "相对弱势",
    "relative_improving": "相对改善",
    "sustained_strong": "持续强势",
    "strength_weakening": "强势减弱",
}

STRUCTURE_LABELS_ZH: dict[str, str] = {
    "broad_rally": "普涨",
    "broad_decline": "普跌",
    "divergent": "分化",
    "rangebound": "震荡",
    "unknown": "数据不足",
}

EVOLUTION_LABELS_ZH: dict[str, str] = {
    "initiating": "启动",
    "diffusing": "扩散",
    "accelerating": "加速",
    "fading": "衰减",
    "repairing": "修复",
    "unknown_cold_start": "冷启动待对比",
}

STRONG_ENTER_R5 = Decimal("1.0")
STRONG_EXIT_R5 = Decimal("0.0")
STRONG_WEAKENING_DELTA_R5 = Decimal("-0.5")
IMMEDIATE_DOWNGRADE_R1 = Decimal("-2.0")
IMMEDIATE_DOWNGRADE_Z = Decimal("-2.0")
TURNOVER_SURGE_RATIO = Decimal("0.20")
SHRINKING_TURNOVER_MIN_R5 = Decimal("1.0")
BREADTH_DROP_MIN_SECTORS = 6
Z_LOOKBACK_SESSIONS = 60
CONFIRM_CONSECUTIVE_SESSIONS = 2


def _to_dec(val: Any) -> Decimal | None:
    if val is None or type(val) is bool:
        return None
    if isinstance(val, Decimal):
        return val if val.is_finite() else None
    try:
        d = Decimal(str(val))
    except Exception:
        return None
    return d if d.is_finite() else None


def _q4(val: Decimal | None) -> str | None:
    if val is None:
        return None
    return str(val.quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP))


def _exact_str(val: Decimal | None) -> str | None:
    return str(val) if val is not None else None


def _compound_return_pct(pct_series: Sequence[Decimal]) -> Decimal:
    """Compound daily percentage returns accurately using Decimal."""
    factor = Decimal("1")
    for p in pct_series:
        factor *= Decimal("1") + (p / Decimal("100"))
    return (factor - Decimal("1")) * Decimal("100")


def _extract_benchmark_pct(snap: Mapping[str, Any], symbol: str = DEFAULT_BENCHMARK) -> Decimal | None:
    for b in snap.get("benchmarks") or []:
        if b.get("symbol") == symbol:
            return _to_dec(b.get("pct_change"))
    return None


def _extract_sector_map(snap: Mapping[str, Any]) -> dict[str, Mapping[str, Any]]:
    return {str(s["sector_code"]): s for s in (snap.get("sectors") or [])}


def _verify_complete_sector_returns(
    snap: Mapping[str, Any], expected_codes: frozenset[str]
) -> tuple[dict[str, Decimal] | None, str | None]:
    """Verify all 31 unique SW L1 sectors exist with is_valid_for_coverage=True and finite pct_change."""
    sectors = snap.get("sectors") or []
    seen: dict[str, Decimal] = {}
    for s in sectors:
        sc = str(s.get("sector_code") or "")
        if sc not in expected_codes:
            continue
        if sc in seen:
            return None, "duplicate_sector_code"
        if not s.get("is_valid_for_coverage"):
            return None, "sector_not_valid_for_coverage"
        pct = _to_dec(s.get("pct_change"))
        if pct is None:
            return None, "missing_sector_pct_change"
        seen[sc] = pct
    if len(seen) != len(expected_codes):
        return None, f"incomplete_sector_universe({len(seen)}/{len(expected_codes)})"
    return seen, None


def _frac_to_q4(val: Fraction | None) -> str | None:
    if val is None:
        return None
    d = Decimal(val.numerator) / Decimal(val.denominator)
    return str(d.quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP))


def _frac_to_exact_str(val: Fraction | None) -> str | None:
    if val is None:
        return None
    return f"{val.numerator}/{val.denominator}" if val.denominator != 1 else str(val.numerator)


def _extract_valid_sse_szse_turnover(snap: Mapping[str, Any]) -> Decimal | None:
    """Return positive SSE_SZSE total_turnover_cny ONLY when canonical market_scope & turnover_status are explicitly valid (R3-P1-03)."""
    ms = snap.get("market_summary")
    if not isinstance(ms, Mapping):
        return None
    scope = ms.get("market_scope")
    if type(scope) is not str or scope != "SSE_SZSE":
        return None
    t_status = ms.get("turnover_status")
    if type(t_status) is not str or t_status != "obtained":
        return None
    total = _to_dec(ms.get("total_turnover_cny"))
    if total is None or total <= Decimal("0"):
        return None
    return total


def _compute_sector_turnover_shares(
    snap: Mapping[str, Any], expected_codes: frozenset[str]
) -> tuple[dict[str, Fraction] | None, str | None]:
    """Compute exact rational 31-sector turnover shares using canonical SSE_SZSE total turnover (R3-P1-03)."""
    ms = snap.get("market_summary")
    if not isinstance(ms, Mapping):
        return None, "missing_market_summary_denominator"
    scope = ms.get("market_scope")
    if type(scope) is not str or scope != "SSE_SZSE":
        return None, f"invalid_turnover_scope:{scope or 'missing'}"
    t_status = ms.get("turnover_status")
    if type(t_status) is not str or t_status != "obtained":
        return None, f"market_turnover_status_not_obtained:{t_status or 'missing'}"
    market_total = _to_dec(ms.get("total_turnover_cny"))
    if market_total is None or market_total <= Decimal("0"):
        return None, "nonpositive_market_turnover_denominator"

    total_frac = Fraction(market_total)
    sectors = snap.get("sectors") or []
    raw_turns: dict[str, Fraction] = {}
    for s in sectors:
        sc = str(s.get("sector_code") or "")
        if sc not in expected_codes:
            continue
        if sc in raw_turns:
            return None, "duplicate_sector_code"
        if not s.get("is_valid_for_coverage"):
            return None, "incomplete_valid_sector_coverage"
        t = _to_dec(s.get("turnover_cny"))
        if t is None or t < Decimal("0"):
            return None, "missing_sector_turnover"
        raw_turns[sc] = Fraction(t)
    if len(raw_turns) != len(expected_codes):
        return None, "incomplete_sector_universe"
    return {sc: (t / total_frac) for sc, t in raw_turns.items()}, None


def _is_valid_trading_day(cal: Any, day_str: str) -> bool:
    """Verify day_str itself belongs to the official trading calendar (P1-06)."""
    if hasattr(cal, "is_trading_day"):
        return bool(cal.is_trading_day(day_str))
    days_attr = getattr(cal, "trading_days", None)
    if days_attr is not None:
        return day_str in days_attr
    if isinstance(cal, (list, tuple, set, frozenset)):
        return day_str in cal
    return False


def _is_calendar_contiguous(dates: Sequence[str], start_idx: int, end_idx: int, calendar: Any) -> bool:
    """Return True iff every day in dates[start_idx..end_idx] is a valid trading day with zero missing sessions."""
    if start_idx < 0 or end_idx >= len(dates) or start_idx > end_idx:
        return False
    for i in range(start_idx, end_idx + 1):
        if not _is_valid_trading_day(calendar, dates[i]):
            return False
    for i in range(start_idx + 1, end_idx + 1):
        exp_prev = prev_trading_day(calendar, dates[i])
        if exp_prev is None or dates[i - 1] != exp_prev:
            return False
    return True


def _compute_z_score_prior_60(prior_r1_series: Sequence[Decimal], current_r1: Decimal | None) -> tuple[Decimal | None, str]:
    """Compute Z-score strictly over the prior 60 valid sessions (excluding current day)."""
    if current_r1 is None:
        return None, "missing_current_r1"
    if len(prior_r1_series) < Z_LOOKBACK_SESSIONS:
        return None, f"insufficient_history({len(prior_r1_series)}/{Z_LOOKBACK_SESSIONS})"
    window = list(prior_r1_series[-Z_LOOKBACK_SESSIONS:])
    n = Decimal(len(window))
    mean = sum(window, Decimal("0")) / n
    variance = sum((x - mean) ** 2 for x in window) / n
    if variance <= Decimal("0"):
        return None, "zero_std"
    std = variance.sqrt()
    if std <= Decimal("0"):
        return None, "zero_std"
    return (current_r1 - mean) / std, "computed"


def evaluate_sector_hysteresis_state(
    *,
    prior_state: Mapping[str, Any] | None,
    r1_pct: Decimal | None,
    r5_pct: Decimal | None,
    delta_r5_pct: Decimal | None,
    z_score: Decimal | None,
    major_negative_falsification: bool = False,
) -> dict[str, Any]:
    """Advance one sector's 4-state hysteresis machine strictly per BLUEPRINT_V4 §5.2."""
    prior_confirmed_group = (
        str(prior_state.get("confirmed_group"))
        if prior_state is not None and prior_state.get("confirmed_group") in ("strong", "non_strong")
        else "non_strong"
    )
    prior_confirmed_state = (
        str(prior_state.get("confirmed_state"))
        if prior_state is not None and prior_state.get("confirmed_state") in STATE_LABELS_ZH
        else None
    )
    prior_pending_candidate = (
        str(prior_state.get("pending_candidate_state"))
        if prior_state is not None and prior_state.get("pending_candidate_state") in STATE_LABELS_ZH
        else None
    )
    prior_streak = int(prior_state.get("pending_streak", 0)) if prior_state is not None else 0

    # Immediate downgrade trigger (major negative falsification, R1 <= -2%, or valid Z <= -2)
    immediate_reasons: list[str] = []
    if major_negative_falsification:
        immediate_reasons.append("major_negative_falsification")
    if r1_pct is not None and r1_pct <= IMMEDIATE_DOWNGRADE_R1:
        immediate_reasons.append("r1_le_minus_2pct")
    if z_score is not None and z_score <= IMMEDIATE_DOWNGRADE_Z:
        immediate_reasons.append("z_le_minus_2")

    if immediate_reasons:
        if prior_confirmed_group == "strong" and r5_pct is not None and r5_pct > Decimal("0"):
            new_state = "strength_weakening"
            new_group = "non_strong"
        else:
            new_state = "relative_weak"
            new_group = "non_strong"
        return {
            "candidate_state": new_state,
            "candidate_state_zh": STATE_LABELS_ZH[new_state],
            "confirmed_group": new_group,
            "confirmed_state": new_state,
            "confirmed_state_zh": STATE_LABELS_ZH[new_state],
            "is_confirmed": True,
            "pending_candidate_state": None,
            "pending_streak": 0,
            "immediate_downgraded": True,
            "immediate_downgrade_reasons": immediate_reasons,
            "missing_data_broke_streak": False,
        }

    # Missing data breaks confirmation streak and keeps prior confirmed state (or unconfirmed)
    if r5_pct is None or delta_r5_pct is None:
        return {
            "candidate_state": None,
            "candidate_state_zh": "未确认",
            "confirmed_group": prior_confirmed_group,
            "confirmed_state": prior_confirmed_state,
            "confirmed_state_zh": STATE_LABELS_ZH[prior_confirmed_state] if prior_confirmed_state else "未确认",
            "is_confirmed": prior_confirmed_state is not None,
            "pending_candidate_state": None,
            "pending_streak": 0,
            "immediate_downgraded": False,
            "immediate_downgrade_reasons": [],
            "missing_data_broke_streak": True,
        }

    # Hysteresis strong/non-strong grouping
    if r5_pct >= STRONG_ENTER_R5:
        candidate_group = "strong"
    elif r5_pct <= STRONG_EXIT_R5:
        candidate_group = "non_strong"
    else:
        candidate_group = prior_confirmed_group

    if candidate_group == "strong":
        candidate_state = "sustained_strong" if delta_r5_pct > STRONG_WEAKENING_DELTA_R5 else "strength_weakening"
    else:
        candidate_state = "relative_improving" if delta_r5_pct > Decimal("0") else "relative_weak"

    # P1-07: Shortcut hold ONLY when BOTH confirmed_state AND confirmed_group already match!
    # Recovering `strong` group after an immediate downgrade MUST re-accumulate 2 consecutive valid sessions.
    if (
        prior_confirmed_state is not None
        and candidate_state == prior_confirmed_state
        and candidate_group == prior_confirmed_group
    ):
        return {
            "candidate_state": candidate_state,
            "candidate_state_zh": STATE_LABELS_ZH[candidate_state],
            "confirmed_group": candidate_group,
            "confirmed_state": prior_confirmed_state,
            "confirmed_state_zh": STATE_LABELS_ZH[prior_confirmed_state],
            "is_confirmed": True,
            "pending_candidate_state": None,
            "pending_streak": 0,
            "immediate_downgraded": False,
            "immediate_downgrade_reasons": [],
            "missing_data_broke_streak": False,
        }

    # Track pending streak by (candidate_group, candidate_state) key represented cleanly when transitioning
    candidate_key = f"{candidate_group}:{candidate_state}"
    prior_key = (
        str(prior_state.get("pending_candidate_key") or f"{prior_confirmed_group}:{prior_pending_candidate}")
        if (prior_state is not None and prior_pending_candidate is not None)
        else None
    )
    new_streak = (prior_streak + 1) if (prior_key == candidate_key or (prior_state is not None and prior_state.get("pending_candidate_key") is None and prior_pending_candidate == candidate_state)) else 1
    if new_streak >= CONFIRM_CONSECUTIVE_SESSIONS:
        confirmed_group = "strong" if candidate_state in ("sustained_strong", "strength_weakening") else "non_strong"
        return {
            "candidate_state": candidate_state,
            "candidate_state_zh": STATE_LABELS_ZH[candidate_state],
            "confirmed_group": confirmed_group,
            "confirmed_state": candidate_state,
            "confirmed_state_zh": STATE_LABELS_ZH[candidate_state],
            "is_confirmed": True,
            "pending_candidate_state": None,
            "pending_candidate_key": None,
            "pending_streak": 0,
            "immediate_downgraded": False,
            "immediate_downgrade_reasons": [],
            "missing_data_broke_streak": False,
        }

    return {
        "candidate_state": candidate_state,
        "candidate_state_zh": STATE_LABELS_ZH[candidate_state],
        "confirmed_group": prior_confirmed_group,
        "confirmed_state": prior_confirmed_state,
        "confirmed_state_zh": STATE_LABELS_ZH[prior_confirmed_state] if prior_confirmed_state else "未确认",
        "is_confirmed": prior_confirmed_state is not None,
        "pending_candidate_state": candidate_state,
        "pending_candidate_key": candidate_key,
        "pending_streak": new_streak,
        "immediate_downgraded": False,
        "immediate_downgrade_reasons": [],
        "missing_data_broke_streak": False,
    }


def _classify_market_state_3d(
    *,
    bench_pct: Decimal | None,
    up_count: int | None,
    outperform_count: int | None,
    prev_up_count: int | None,
    market_turnover: Decimal | None,
    avg_5d_turnover: Decimal | None,
    top5_share: Decimal | None,
    dispersion_pct: Decimal | None,
) -> dict[str, Any]:
    """Classify market state into 3 separate dimensions (structure, evolution, extreme_flags) + 5D table."""
    if up_count is None:
        return {
            "structure": "unknown",
            "structure_zh": STRUCTURE_LABELS_ZH["unknown"],
            "evolution": "unknown_cold_start",
            "evolution_zh": EVOLUTION_LABELS_ZH["unknown_cold_start"],
            "extreme_flags": [],
            "dimensions_5": [],
        }

    if up_count >= 24:
        structure = "broad_rally"
    elif up_count <= 7:
        structure = "broad_decline"
    elif dispersion_pct is not None and dispersion_pct >= Decimal("3.0"):
        structure = "divergent"
    else:
        structure = "rangebound"

    if prev_up_count is None:
        evolution = "unknown_cold_start"
    else:
        delta_up = up_count - prev_up_count
        if prev_up_count <= 10 and delta_up >= 6:
            evolution = "repairing"
        elif up_count >= 20 and delta_up >= 4:
            evolution = "diffusing"
        elif bench_pct is not None and bench_pct >= Decimal("1.0") and delta_up >= 0:
            evolution = "accelerating"
        elif delta_up <= -6:
            evolution = "fading"
        elif delta_up > 0:
            evolution = "initiating"
        else:
            evolution = "fading"

    extreme_flags: list[str] = []
    if up_count <= 3 or (bench_pct is not None and bench_pct <= Decimal("-2.0") and up_count <= 7):
        extreme_flags.append("panic")
    turnover_ratio = (
        (market_turnover / avg_5d_turnover)
        if (market_turnover is not None and avg_5d_turnover is not None and avg_5d_turnover > Decimal("0"))
        else None
    )
    if turnover_ratio is not None and turnover_ratio >= Decimal("1.40") and up_count >= 27:
        extreme_flags.append("overheated")
    if (turnover_ratio is not None and turnover_ratio <= Decimal("0.75")) or (
        top5_share is not None and top5_share >= Decimal("0.50")
    ):
        extreme_flags.append("liquidity_anomaly")

    sentiment_state = "偏强" if up_count >= 20 else ("偏弱" if up_count <= 11 else "中性")
    sentiment_dir = (
        "冷启动待对比"
        if prev_up_count is None
        else ("较昨日改善" if up_count > prev_up_count else ("较昨日恶化" if up_count < prev_up_count else "与昨日持平"))
    )
    liq_state = (
        "放量"
        if (turnover_ratio is not None and turnover_ratio >= Decimal("1.10"))
        else ("缩量" if (turnover_ratio is not None and turnover_ratio <= Decimal("0.90")) else "平稳/历史不足")
    )
    conc_state = (
        "偏高"
        if (top5_share is not None and top5_share >= Decimal("0.40"))
        else ("适中" if top5_share is not None else "未知")
    )
    consistency_state = "较高" if (up_count >= 24 or up_count <= 7) else "较低"
    risk_appetite = (
        "偏高"
        if (outperform_count is not None and outperform_count >= 20)
        else ("偏低" if up_count <= 10 else "中性")
    )

    return {
        "structure": structure,
        "structure_zh": STRUCTURE_LABELS_ZH[structure],
        "evolution": evolution,
        "evolution_zh": EVOLUTION_LABELS_ZH[evolution],
        "extreme_flags": extreme_flags,
        "dimensions_5": [
            {"dimension": "市场情绪", "state": sentiment_state, "direction": sentiment_dir},
            {"dimension": "风险偏好", "state": risk_appetite, "direction": sentiment_dir},
            {"dimension": "市场流动性", "state": liq_state, "direction": f"相对5日均值比={_q4(turnover_ratio) or 'insufficient_history'}"},
            {"dimension": "主线集中度", "state": conc_state, "direction": f"前5行业成交占比={_q4(top5_share) or 'invalid_denominator'}"},
            {"dimension": "趋势一致性", "state": consistency_state, "direction": f"上涨行业={up_count}/{EXPECTED_UNIVERSE_SIZE}"},
        ],
    }


def analyze_market_window(
    *,
    snapshots_asc: Sequence[Mapping[str, Any]],
    prior_sector_states: Mapping[str, Mapping[str, Any]] | None = None,
    major_negative_sectors: Sequence[str] = (),
    benchmark_symbol: str = DEFAULT_BENCHMARK,
    taxonomy: V2Taxonomy | None = None,
    calendar: Any | None = None,
) -> dict[str, Any]:
    """Analyze chronological PIT market snapshots ending at the target trade_date with calendar contiguity checks."""
    if not snapshots_asc:
        raise Invalid("v4_market_snapshots_empty")
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    cal = calendar if calendar is not None else build_builtin_v3_calendar()
    expected_codes = frozenset(s.sector_code for s in tax.sectors)
    expected_universe = len(expected_codes)
    if expected_universe != EXPECTED_UNIVERSE_SIZE:
        raise Invalid(f"v4_unexpected_universe_size:{expected_universe}")

    # Enforce strict ascending unique trade_date order
    seen_dates: list[str] = []
    for s in snapshots_asc:
        td = str(s["trade_date"])
        if seen_dates and td <= seen_dates[-1]:
            raise Invalid("v4_market_snapshots_must_be_strictly_ascending")
        seen_dates.append(td)

    current = snapshots_asc[-1]
    prev_snap = snapshots_asc[-2] if len(snapshots_asc) >= 2 else None
    cur_idx = len(snapshots_asc) - 1
    trade_date = str(current["trade_date"])
    mkt_ref = f"mkt:{trade_date}:{current['core_batch_id']}"
    neg_set = frozenset(major_negative_sectors)
    coverage_gaps: list[str] = []

    bench_series: list[Decimal | None] = [_extract_benchmark_pct(s, benchmark_symbol) for s in snapshots_asc]
    sector_maps = [_extract_sector_map(s) for s in snapshots_asc]

    # Compute canonical SSE_SZSE turnover shares & verified 31-sector return maps per session
    share_series: list[dict[str, Fraction] | None] = []
    share_errors: list[str | None] = []
    verified_returns_series: list[dict[str, Decimal] | None] = []
    verified_returns_errors: list[str | None] = []
    for s in snapshots_asc:
        sh, err = _compute_sector_turnover_shares(s, expected_codes)
        share_series.append(sh)
        share_errors.append(err)
        vr, verr = _verify_complete_sector_returns(s, expected_codes)
        verified_returns_series.append(vr)
        verified_returns_errors.append(verr)

    if share_errors[-1] is not None:
        coverage_gaps.append(f"sector_turnover_share_unavailable:{share_errors[-1]}")

    # R3-P1-04: Track exact calendar validity per date so non-trading days NEVER pollute Z60 lookback!
    valid_td_flags = [_is_valid_trading_day(cal, d) for d in seen_dates]
    if not valid_td_flags[-1]:
        coverage_gaps.append(f"target_date_not_in_trading_calendar:{trade_date}")

    # Compute per-day R1 for each sector across all available history
    r1_history: dict[str, list[Decimal | None]] = {s.sector_code: [] for s in tax.sectors}
    pct_history: dict[str, list[Decimal | None]] = {s.sector_code: [] for s in tax.sectors}
    for idx, smap in enumerate(sector_maps):
        b_pct = bench_series[idx]
        for sec_spec in tax.sectors:
            sc = sec_spec.sector_code
            row = smap.get(sc)
            s_pct = _to_dec(row.get("pct_change")) if (row is not None and row.get("is_valid_for_coverage")) else None
            pct_history[sc].append(s_pct)
            r1_history[sc].append((s_pct - b_pct) if (s_pct is not None and b_pct is not None) else None)

    # P1-06: Strict calendar contiguity required for rolling windows (R5, prev_R5, R20, 5d turnover avg, 3d shrink, prev breadth)
    r5_contiguous = _is_calendar_contiguous(seen_dates, cur_idx - 4, cur_idx, cal)
    prev_r5_contiguous = _is_calendar_contiguous(seen_dates, cur_idx - 5, cur_idx - 1, cal)
    r20_contiguous = _is_calendar_contiguous(seen_dates, cur_idx - 19, cur_idx, cal)
    prior_5_contiguous = _is_calendar_contiguous(seen_dates, cur_idx - 5, cur_idx, cal)
    shrink_3d_contiguous = _is_calendar_contiguous(seen_dates, cur_idx - 3, cur_idx, cal)
    prev_day_contiguous = _is_calendar_contiguous(seen_dates, cur_idx - 1, cur_idx, cal)

    if len(snapshots_asc) >= 5 and not r5_contiguous:
        coverage_gaps.append("calendar_gap_broke_r5_window")
    if len(snapshots_asc) < 20:
        coverage_gaps.append(f"r20_insufficient_history:{len(snapshots_asc)}/20_sessions")
    elif not r20_contiguous:
        coverage_gaps.append("calendar_gap_broke_r20_window")

    def _window_excess(sc: str, end_idx: int, window_len: int, is_contiguous: bool) -> Decimal | None:
        if not is_contiguous or end_idx + 1 < window_len:
            return None
        start_idx = end_idx - window_len + 1
        s_slice = pct_history[sc][start_idx : end_idx + 1]
        b_slice = bench_series[start_idx : end_idx + 1]
        if any(v is None for v in s_slice) or any(v is None for v in b_slice):
            return None
        s_ret = _compound_return_pct([v for v in s_slice if v is not None])
        b_ret = _compound_return_pct([v for v in b_slice if v is not None])
        return s_ret - b_ret

    min_prior_valid_z = min(
        sum(1 for idx_k, v in enumerate(r1_history[sc][:-1]) if v is not None and valid_td_flags[idx_k])
        for sc in r1_history
    )
    if min_prior_valid_z < Z_LOOKBACK_SESSIONS:
        coverage_gaps.append(f"z60_insufficient_history:{min_prior_valid_z}/{Z_LOOKBACK_SESSIONS}_prior_sessions")

    sector_results: list[dict[str, Any]] = []
    anomalies: list[dict[str, Any]] = []

    for sec_spec in tax.sectors:
        sc = sec_spec.sector_code
        cur_row = sector_maps[-1].get(sc) or {}
        r1 = r1_history[sc][-1]
        r5 = _window_excess(sc, cur_idx, 5, r5_contiguous)
        prev_r5 = _window_excess(sc, cur_idx - 1, 5, prev_r5_contiguous) if (cur_idx >= 1 and prev_day_contiguous) else None
        delta_r5 = (r5 - prev_r5) if (r5 is not None and prev_r5 is not None) else None
        r20 = _window_excess(sc, cur_idx, 20, r20_contiguous)

        # R3-P1-04 & P1-08: Use ONLY prior valid trading-day R1 sessions (excluding non-trading days & current day)!
        prior_valid_r1 = [
            v for idx_k, v in enumerate(r1_history[sc][:-1]) if v is not None and valid_td_flags[idx_k]
        ]
        if not valid_td_flags[-1]:
            z_val, z_status = None, "invalid_target_trading_day"
        else:
            z_val, z_status = _compute_z_score_prior_60(prior_valid_r1, r1)

        # Turnover share metrics (exact rational Fraction over canonical SSE_SZSE denominator; activity proxy only)
        cur_share: Fraction | None = share_series[-1].get(sc) if share_series[-1] is not None else None
        avg_5d_share: Fraction | None = None
        share_vs_5d_ratio: Fraction | None = None
        if cur_share is not None and prior_5_contiguous:
            prior_5_shares = [
                share_series[k][sc]
                for k in range(cur_idx - 5, cur_idx)
                if share_series[k] is not None and sc in share_series[k]  # type: ignore[operator]
            ]
            if len(prior_5_shares) == 5:
                avg_5d_share = sum(prior_5_shares, Fraction(0)) / Fraction(5)
                if avg_5d_share > 0:
                    share_vs_5d_ratio = (cur_share - avg_5d_share) / avg_5d_share

        # 3 consecutive shrinking turnover share sessions: t < t-1 < t-2 < t-3 (contiguous calendar required)
        shrinking_3d = False
        if shrink_3d_contiguous and all(share_series[cur_idx - k] is not None for k in range(4)):
            s0 = share_series[cur_idx][sc]  # type: ignore[index]
            s1 = share_series[cur_idx - 1][sc]  # type: ignore[index]
            s2 = share_series[cur_idx - 2][sc]  # type: ignore[index]
            s3 = share_series[cur_idx - 3][sc]  # type: ignore[index]
            shrinking_3d = bool(s0 < s1 < s2 < s3)

        # Break pending streak if calendar gap occurred right before target trade_date
        prior_st = (prior_sector_states or {}).get(sc)
        if prior_st is not None and prev_snap is not None and not prev_day_contiguous:
            prior_st = {**prior_st, "pending_candidate_state": None, "pending_candidate_key": None, "pending_streak": 0}

        hyst = evaluate_sector_hysteresis_state(
            prior_state=prior_st,
            r1_pct=r1,
            r5_pct=r5,
            delta_r5_pct=delta_r5,
            z_score=z_val,
            major_negative_falsification=(sc in neg_set),
        )

        # Forced dual-review numeric trigger check (|R1| >= 2% or valid |Z| >= 2, exact Decimal)
        triggers_dual_review = bool(
            (r1 is not None and abs(r1) >= Decimal("2.0"))
            or (z_val is not None and abs(z_val) >= Decimal("2.0"))
        )

        # Wave 0 Anomaly 1: exact rational turnover surge (>= 1/5 == +20% vs prior 5d avg) with stalled return (R5 <= 0)
        if share_vs_5d_ratio is not None and share_vs_5d_ratio >= Fraction(1, 5) and r5 is not None and r5 <= Decimal("0"):
            anomalies.append(
                {
                    "anomaly_type": "turnover_surge_stalled_return",
                    "anomaly_name_zh": "成交活跃但相对收益停滞",
                    "subject_id": sc,
                    "subject_name_zh": sec_spec.name_zh,
                    "summary": (
                        f"{sec_spec.name_zh}成交占比相对前5日均值放大{_frac_to_q4(share_vs_5d_ratio * 100)}%，"
                        f"但5日相对超额收益为{_q4(r5)}个百分点（停滞/偏弱）"
                    ),
                    "metrics": {
                        "turnover_share_vs_5d_ratio": _frac_to_q4(share_vs_5d_ratio),
                        "turnover_share_vs_5d_ratio_exact": _frac_to_exact_str(share_vs_5d_ratio),
                        "r5_pct": _q4(r5),
                        "r5_pct_exact": _exact_str(r5),
                        "activity_proxy_only": True,
                    },
                }
            )

        # Wave 0 Anomaly 2: price strength (R5 >= 1%) with 3 consecutive sessions shrinking turnover share
        if r5 is not None and r5 >= SHRINKING_TURNOVER_MIN_R5 and shrinking_3d:
            anomalies.append(
                {
                    "anomaly_type": "price_strength_shrinking_turnover",
                    "anomaly_name_zh": "相对价格走强但成交份额收缩",
                    "subject_id": sc,
                    "subject_name_zh": sec_spec.name_zh,
                    "summary": f"{sec_spec.name_zh}5日相对超额收益达+{_q4(r5)}个百分点，但成交占比连续3个交易日收缩",
                    "metrics": {
                        "r5_pct": _q4(r5),
                        "r5_pct_exact": _exact_str(r5),
                        "shrinking_turnover_sessions": 3,
                        "activity_proxy_only": True,
                    },
                }
            )

        sector_results.append(
            {
                "sector_code": sc,
                "name_zh": sec_spec.name_zh,
                "is_valid_for_coverage": bool(cur_row.get("is_valid_for_coverage") and pct_history[sc][-1] is not None),
                "pct_change_pct": _q4(_to_dec(cur_row.get("pct_change"))),
                "pct_change_pct_exact": _exact_str(_to_dec(cur_row.get("pct_change"))),
                "r1_pct": _q4(r1),
                "r1_pct_exact": _exact_str(r1),
                "r5_pct": _q4(r5),
                "r5_pct_exact": _exact_str(r5),
                "delta_r5_pct": _q4(delta_r5),
                "delta_r5_pct_exact": _exact_str(delta_r5),
                "r20_pct": _q4(r20),
                "r20_pct_exact": _exact_str(r20),
                "r5_status": "computed" if r5 is not None else ("calendar_gap" if len(snapshots_asc) >= 5 and not r5_contiguous else "insufficient_history"),
                "r20_status": "computed" if r20 is not None else ("calendar_gap" if len(snapshots_asc) >= 20 and not r20_contiguous else "insufficient_history"),
                "z_score_60d": _q4(z_val),
                "z_score_60d_exact": _exact_str(z_val),
                "z_status": z_status,
                "turnover_share": _frac_to_q4(cur_share),
                "turnover_share_exact": _frac_to_exact_str(cur_share),
                "turnover_share_5d_avg": _frac_to_q4(avg_5d_share),
                "turnover_share_5d_avg_exact": _frac_to_exact_str(avg_5d_share),
                "turnover_share_vs_5d_ratio": _frac_to_q4(share_vs_5d_ratio),
                "turnover_share_vs_5d_ratio_exact": _frac_to_exact_str(share_vs_5d_ratio),
                "turnover_share_shrinking_3d": shrinking_3d,
                "turnover_share_is_activity_proxy_only": True,
                "triggers_forced_dual_review_numeric": triggers_dual_review,
                **hyst,
            }
        )

    # Wave 0 Anomaly 3: benchmark up but sector breadth contraction (>= 6 sectors drop)
    # P1-05 & P1-06: Must verify actual 31 unique valid sector returns on BOTH today and contiguous previous session!
    cur_ret_map = verified_returns_series[-1]
    prev_ret_map = verified_returns_series[-2] if (prev_snap is not None and prev_day_contiguous) else None
    up_count: int | None = None
    outperform_count: int | None = None
    prev_up_count: int | None = None
    prev_outperform_count: int | None = None

    if cur_ret_map is not None and bench_series[-1] is not None:
        up_count = sum(1 for v in cur_ret_map.values() if v > Decimal("0"))
        outperform_count = sum(1 for v in cur_ret_map.values() if (v - bench_series[-1]) > Decimal("0"))
    else:
        coverage_gaps.append(f"breadth_incomplete_universe_today:{verified_returns_errors[-1] or 'missing_bench'}")

    if prev_ret_map is not None and bench_series[-2] is not None:
        prev_up_count = sum(1 for v in prev_ret_map.values() if v > Decimal("0"))
        prev_outperform_count = sum(1 for v in prev_ret_map.values() if (v - bench_series[-2]) > Decimal("0"))
    elif prev_snap is not None:
        reason = "calendar_gap" if not prev_day_contiguous else (verified_returns_errors[-2] or "missing_bench")
        coverage_gaps.append(f"breadth_incomplete_universe_prev:{reason}")

    if (
        bench_series[-1] is not None
        and bench_series[-1] > Decimal("0")
        and up_count is not None
        and prev_up_count is not None
        and outperform_count is not None
        and prev_outperform_count is not None
    ):
        up_drop = prev_up_count - up_count
        out_drop = prev_outperform_count - outperform_count
        if up_drop >= BREADTH_DROP_MIN_SECTORS or out_drop >= BREADTH_DROP_MIN_SECTORS:
            anomalies.append(
                {
                    "anomaly_type": "benchmark_up_breadth_contraction",
                    "anomaly_name_zh": "基准走强但行业广度收缩",
                    "subject_id": benchmark_symbol,
                    "subject_name_zh": "全市场31行业广度",
                    "summary": (
                        f"基准{benchmark_symbol}上涨+{_q4(bench_series[-1])}%，但上涨行业数由{prev_up_count}降至{up_count}"
                        f"（变动{-up_drop:+d}），跑赢基准行业数由{prev_outperform_count}降至{outperform_count}（变动{-out_drop:+d}）"
                    ),
                    "metrics": {
                        "benchmark_pct_change": _q4(bench_series[-1]),
                        "up_count": up_count,
                        "prev_up_count": prev_up_count,
                        "outperform_count": outperform_count,
                        "prev_outperform_count": prev_outperform_count,
                        "universe_size": expected_universe,
                    },
                }
            )

    # Top-5 turnover concentration & market liquidity vs contiguous prior 5 sessions (strict SSE_SZSE scope only!)
    top5_share: Decimal | None = None
    if share_series[-1] is not None:
        top5_frac = sum(sorted(share_series[-1].values(), reverse=True)[:5], Fraction(0))
        top5_share = Decimal(top5_frac.numerator) / Decimal(top5_frac.denominator)

    market_turnovers = [_extract_valid_sse_szse_turnover(s) for s in snapshots_asc]
    cur_turnover = market_turnovers[-1]
    avg_5d_turnover: Decimal | None = None
    if cur_turnover is not None and prior_5_contiguous:
        prior_5_turns = [v for v in market_turnovers[cur_idx - 5 : cur_idx] if v is not None and v > Decimal("0")]
        if len(prior_5_turns) == 5:
            avg_5d_turnover = sum(prior_5_turns, Decimal("0")) / Decimal("5")

    dispersion_pct = (
        (max(cur_ret_map.values()) - min(cur_ret_map.values())) if cur_ret_map is not None else None
    )

    market_state_3d = _classify_market_state_3d(
        bench_pct=bench_series[-1],
        up_count=up_count,
        outperform_count=outperform_count,
        prev_up_count=prev_up_count,
        market_turnover=cur_turnover,
        avg_5d_turnover=avg_5d_turnover,
        top5_share=top5_share,
        dispersion_pct=dispersion_pct,
    )

    verified_valid_count = len(cur_ret_map) if cur_ret_map is not None else sum(
        1 for sc in pct_history if pct_history[sc][-1] is not None
    )

    return {
        "trade_date": trade_date,
        "benchmark_symbol": benchmark_symbol,
        "benchmark_pct_change": _q4(bench_series[-1]),
        "benchmark_pct_change_exact": _exact_str(bench_series[-1]),
        "market_evidence_ref": mkt_ref,
        "history_session_count": len(snapshots_asc),
        "universe_size": expected_universe,
        "valid_sector_count": verified_valid_count,
        "up_sector_count": up_count,
        "outperform_benchmark_count": outperform_count,
        "top5_turnover_share": _q4(top5_share),
        "turnover_share_is_activity_proxy_only": True,
        "market_state_3d": market_state_3d,
        "sectors": sector_results,
        "anomalies": anomalies,
        "coverage_gaps": coverage_gaps,
    }
