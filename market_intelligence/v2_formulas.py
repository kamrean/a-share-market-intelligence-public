"""Deterministic 14-formula engine with component-level cold-start decoupling for V2 Stage 3."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal, ROUND_HALF_UP
import math
import statistics
from typing import Any, Callable

from .models import Invalid, instant
from .v2_contracts import V2Contract, V2Taxonomy, load_v2_contract, load_v2_taxonomy
from .v2_event_ingest import SHANGHAI_TZ
from .v2_market_ingest import decimal_to_str
from .v2_stage3_snapshot import MacroObservation, MacroSeriesInput, PointInTimeEvent, Stage3InputSnapshot

_ZERO = Decimal("0")
_ONE = Decimal("1")
_HUNDRED = Decimal("100")
_SQRT_5 = Decimal(str(math.sqrt(5.0)))
_EPSILON_STD = Decimal("1e-12")
_IMPACT_BASE_WEIGHTS = {
    "high": Decimal("1.0"),
    "medium": Decimal("0.6"),
    "low": Decimal("0.2"),
    "unknown": Decimal("0.1"),
}


@dataclass(frozen=True)
class ComponentResult:
    """Deterministic calculation output for one formula component."""

    component_id: str
    formula_id: int
    code: str
    status: str
    value: str | bool | None
    value_decimal: Decimal | None
    unit: str
    reason_code: str | None
    sample_count: int
    required_samples: int
    window_start: str | None
    window_end: str | None
    intermediates: dict[str, Any]
    input_refs: tuple[dict[str, Any], ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "component_id": self.component_id,
            "formula_id": self.formula_id,
            "code": self.code,
            "status": self.status,
            "value": self.value,
            "unit": self.unit,
            "reason_code": self.reason_code,
            "sample_count": self.sample_count,
            "required_samples": self.required_samples,
            "window_start": self.window_start,
            "window_end": self.window_end,
            "intermediates": self.intermediates,
            "input_refs": list(self.input_refs),
        }


@dataclass(frozen=True)
class Stage3FormulaBundle:
    """Complete bundle of all 14 deterministic formulas evaluated at snapshot cutoff."""

    trade_date: str
    as_of_utc: str
    taxonomy_version: str
    contract_version: str
    market_components: dict[str, ComponentResult]
    benchmark_summaries: dict[str, dict[str, ComponentResult]]
    sector_components: dict[str, dict[str, ComponentResult]]
    event_components: dict[str, ComponentResult]
    resonance_components: dict[tuple[str, str], ComponentResult]
    macro_components: dict[str, ComponentResult]
    cross_section_meta: dict[str, Any]


def _fmt_dec(val: Decimal | None) -> str | None:
    if val is None:
        return None
    if not val.is_finite():
        raise Invalid("nonfinite_formula_value")
    norm = val.normalize()
    exp = norm.as_tuple().exponent
    if isinstance(exp, int) and exp < -10:
        norm = norm.quantize(Decimal("0.0000000001"), rounding=ROUND_HALF_UP)
    return decimal_to_str(norm)


def _missing_component(
    *,
    component_id: str,
    formula_id: int,
    code: str,
    unit: str,
    reason_code: str,
    sample_count: int,
    required_samples: int,
    window_start: str | None = None,
    window_end: str | None = None,
    value: str | bool | None = None,
    status: str = "missing",
    intermediates: dict[str, Any] | None = None,
    input_refs: tuple[dict[str, Any], ...] = (),
) -> ComponentResult:
    return ComponentResult(
        component_id=component_id,
        formula_id=formula_id,
        code=code,
        status=status,
        value=value,
        value_decimal=None,
        unit=unit,
        reason_code=reason_code,
        sample_count=sample_count,
        required_samples=required_samples,
        window_start=window_start,
        window_end=window_end,
        intermediates=dict(intermediates or {}),
        input_refs=input_refs,
    )


def _ok_decimal_component(
    *,
    component_id: str,
    formula_id: int,
    code: str,
    val_dec: Decimal,
    unit: str,
    sample_count: int,
    required_samples: int,
    window_start: str | None,
    window_end: str | None,
    intermediates: dict[str, Any] | None = None,
    input_refs: tuple[dict[str, Any], ...] = (),
) -> ComponentResult:
    return ComponentResult(
        component_id=component_id,
        formula_id=formula_id,
        code=code,
        status="ok",
        value=_fmt_dec(val_dec),
        value_decimal=val_dec,
        unit=unit,
        reason_code=None,
        sample_count=sample_count,
        required_samples=required_samples,
        window_start=window_start,
        window_end=window_end,
        intermediates=dict(intermediates or {}),
        input_refs=input_refs,
    )


def _calendar_gate_reason(snapshot: Stage3InputSnapshot) -> str | None:
    if not snapshot.calendar_covers_trade_date:
        return "calendar_gap"
    if not snapshot.trade_date_is_trading_day:
        return "trade_date_not_trading_day"
    if not snapshot.aligned_trading_dates or snapshot.aligned_trading_dates[-1] != snapshot.trade_date:
        return "calendar_gap"
    return None


def _classify_missing_window_reason(
    window_dates: tuple[str, ...],
    missing_dates: list[str],
    existing_dates: set[str],
    *,
    shortage_reason: str,
) -> str:
    if not existing_dates:
        return shortage_reason
    earliest = min(existing_dates)
    for md in missing_dates:
        if md > earliest:
            return "date_gap_in_window"
    return shortage_reason


def _collect_consecutive_window(
    snapshot: Stage3InputSnapshot,
    required_days: int,
    available_dates: set[str],
    *,
    shortage_reason: str,
) -> tuple[tuple[str, ...] | None, str | None, int, str | None, str | None]:
    cal_err = _calendar_gate_reason(snapshot)
    if cal_err is not None:
        return None, cal_err, 0, None, None
    dates = snapshot.aligned_trading_dates
    if len(dates) < required_days:
        present = [d for d in dates if d in available_dates]
        return (
            None,
            shortage_reason,
            len(present),
            dates[0] if dates else None,
            dates[-1] if dates else None,
        )
    window = dates[-required_days:]
    missing = [d for d in window if d not in available_dates]
    if missing:
        reason = _classify_missing_window_reason(
            window, missing, available_dates, shortage_reason=shortage_reason
        )
        return (
            None,
            reason,
            required_days - len(missing),
            window[0],
            window[-1],
        )
    return window, None, required_days, window[0], window[-1]


def _benchmark_window_closes(
    snapshot: Stage3InputSnapshot,
    symbol: str,
    required_days: int,
    *,
    shortage_reason: str,
) -> tuple[tuple[str, ...] | None, list[Decimal] | None, tuple[dict[str, Any], ...], str | None, int]:
    bars = snapshot.benchmarks_by_symbol.get(symbol, {})
    valid_dates = {d for d, b in bars.items() if b.close > _ZERO}
    window, err, cnt, _, _ = _collect_consecutive_window(
        snapshot, required_days, valid_dates, shortage_reason=shortage_reason
    )
    if err is not None or window is None:
        return None, None, (), err, cnt
    closes = [bars[d].close for d in window]
    refs = tuple(
        {
            "kind": "benchmark_bar",
            "symbol": symbol,
            "trade_date": d,
            "batch_id": bars[d].batch_id,
            "source_id": bars[d].source_id,
            "source_license": bars[d].source_license,
        }
        for d in window
    )
    return window, closes, refs, None, cnt


def _sector_window_closes(
    snapshot: Stage3InputSnapshot,
    sector_code: str,
    required_days: int,
    *,
    shortage_reason: str,
) -> tuple[tuple[str, ...] | None, list[Decimal] | None, tuple[dict[str, Any], ...], str | None, int]:
    panels = snapshot.sector_panels_by_date
    valid_dates: set[str] = set()
    for d, p in panels.items():
        row = p.sectors.get(sector_code)
        if row is not None and row.close is not None and row.close > _ZERO:
            valid_dates.add(d)
    window, err, cnt, _, _ = _collect_consecutive_window(
        snapshot, required_days, valid_dates, shortage_reason=shortage_reason
    )
    if err is not None or window is None:
        return None, None, (), err, cnt
    closes = []
    refs = []
    for d in window:
        p = panels[d]
        row = p.sectors[sector_code]
        assert row.close is not None
        closes.append(row.close)
        refs.append(
            {
                "kind": "sector_bar",
                "sector_code": sector_code,
                "trade_date": d,
                "batch_id": p.batch_id,
                "source_id": p.source_id,
                "source_license": p.source_license,
            }
        )
    return window, closes, tuple(refs), None, cnt


def _sector_daily_return_at(
    snapshot: Stage3InputSnapshot,
    sector_code: str,
    date_idx: int,
) -> tuple[Decimal | None, str | None, tuple[dict[str, Any], ...], str]:
    """Compute exact 1-day return for sector at aligned_trading_dates[date_idx]."""
    dates = snapshot.aligned_trading_dates
    if date_idx < 1 or date_idx >= len(dates):
        return None, "insufficient_sector_history", (), "none"
    d_prev = dates[date_idx - 1]
    d_curr = dates[date_idx]
    panels = snapshot.sector_panels_by_date
    p_curr = panels.get(d_curr)
    p_prev = panels.get(d_prev)
    existing_panel_dates = set(panels.keys())

    if p_curr is None or p_prev is None:
        missing_d = [d for d in (d_prev, d_curr) if d not in existing_panel_dates]
        reason = _classify_missing_window_reason(
            (d_prev, d_curr), missing_d, existing_panel_dates, shortage_reason="insufficient_sector_history"
        )
        return None, reason, (), "none"

    row_curr = p_curr.sectors.get(sector_code)
    row_prev = p_prev.sectors.get(sector_code)
    if row_curr is None:
        return None, "missing_sector_row", (), "none"

    refs = (
        {
            "kind": "sector_bar",
            "sector_code": sector_code,
            "trade_date": d_prev,
            "batch_id": p_prev.batch_id,
            "source_id": p_prev.source_id,
            "source_license": p_prev.source_license,
        },
        {
            "kind": "sector_bar",
            "sector_code": sector_code,
            "trade_date": d_curr,
            "batch_id": p_curr.batch_id,
            "source_id": p_curr.source_id,
            "source_license": p_curr.source_license,
        },
    )
    if (
        row_curr.close is not None
        and row_curr.close > _ZERO
        and row_prev is not None
        and row_prev.close is not None
        and row_prev.close > _ZERO
    ):
        return (row_curr.close / row_prev.close) - _ONE, None, refs, "close_ratio"
    if row_curr.is_valid_for_coverage and row_curr.pct_change is not None:
        return row_curr.pct_change / _HUNDRED, None, refs, "pct_change"
    return None, "insufficient_sector_history", refs, "none"


def _compute_sector_turnover_ratio_on_date(
    snapshot: Stage3InputSnapshot,
    sector_code: str,
    target_date: str,
) -> ComponentResult:
    """Formula 8: sector当日成交额 / 前5日(不含当日)均额."""
    cal_err = _calendar_gate_reason(snapshot)
    if cal_err is not None:
        return _missing_component(
            component_id=f"{sector_code}:f8_sector_turnover_ratio",
            formula_id=8,
            code="sector_turnover_ratio",
            unit="ratio",
            reason_code=cal_err,
            sample_count=0,
            required_samples=6,
        )
    dates = snapshot.aligned_trading_dates
    try:
        idx = dates.index(target_date)
    except ValueError:
        return _missing_component(
            component_id=f"{sector_code}:f8_sector_turnover_ratio",
            formula_id=8,
            code="sector_turnover_ratio",
            unit="ratio",
            reason_code="calendar_gap",
            sample_count=0,
            required_samples=6,
        )

    panels = snapshot.sector_panels_by_date
    valid_dates = {
        d
        for d, p in panels.items()
        if sector_code in p.sectors
        and p.sectors[sector_code].turnover_cny is not None
        and p.sectors[sector_code].turnover_cny >= _ZERO
    }
    if idx < 5:
        avail = sum(1 for d in dates[: idx + 1] if d in valid_dates)
        return _missing_component(
            component_id=f"{sector_code}:f8_sector_turnover_ratio",
            formula_id=8,
            code="sector_turnover_ratio",
            unit="ratio",
            reason_code="insufficient_sector_turnover",
            sample_count=avail,
            required_samples=6,
            window_start=dates[0],
            window_end=target_date,
        )

    window = dates[idx - 5 : idx + 1]
    missing = [d for d in window if d not in valid_dates]
    if missing:
        reason = _classify_missing_window_reason(
            window, missing, valid_dates, shortage_reason="insufficient_sector_turnover"
        )
        return _missing_component(
            component_id=f"{sector_code}:f8_sector_turnover_ratio",
            formula_id=8,
            code="sector_turnover_ratio",
            unit="ratio",
            reason_code=reason,
            sample_count=6 - len(missing),
            required_samples=6,
            window_start=window[0],
            window_end=window[-1],
        )

    prior_turnovers: list[Decimal] = []
    refs: list[dict[str, Any]] = []
    for d in window[:-1]:
        p = panels[d]
        val = p.sectors[sector_code].turnover_cny
        assert val is not None
        prior_turnovers.append(val)
        refs.append(
            {
                "kind": "sector_turnover",
                "sector_code": sector_code,
                "trade_date": d,
                "batch_id": p.batch_id,
                "source_id": p.source_id,
                "source_license": p.source_license,
            }
        )
    p_curr = panels[target_date]
    curr_val = p_curr.sectors[sector_code].turnover_cny
    assert curr_val is not None
    refs.append(
        {
            "kind": "sector_turnover",
            "sector_code": sector_code,
            "trade_date": target_date,
            "batch_id": p_curr.batch_id,
            "source_id": p_curr.source_id,
            "source_license": p_curr.source_license,
        }
    )

    prior_avg = sum(prior_turnovers, _ZERO) / Decimal(len(prior_turnovers))
    if prior_avg <= _ZERO:
        return _missing_component(
            component_id=f"{sector_code}:f8_sector_turnover_ratio",
            formula_id=8,
            code="sector_turnover_ratio",
            unit="ratio",
            reason_code="zero_denominator",
            sample_count=6,
            required_samples=6,
            window_start=window[0],
            window_end=window[-1],
            input_refs=tuple(refs),
        )

    ratio = curr_val / prior_avg
    return _ok_decimal_component(
        component_id=f"{sector_code}:f8_sector_turnover_ratio",
        formula_id=8,
        code="sector_turnover_ratio",
        val_dec=ratio,
        unit="ratio",
        sample_count=6,
        required_samples=6,
        window_start=window[0],
        window_end=window[-1],
        intermediates={
            "current_turnover_cny": _fmt_dec(curr_val),
            "prior_5d_avg_cny": _fmt_dec(prior_avg),
            "exclude_current_day": True,
        },
        input_refs=tuple(refs),
    )


def _compute_f1_multi_horizon(
    snapshot: Stage3InputSnapshot, symbol: str
) -> dict[str, ComponentResult]:
    out: dict[str, ComponentResult] = {}
    horizons = (
        ("ret_1d", 1, "insufficient_history"),
        ("ret_5d", 5, "insufficient_history"),
        ("ret_20d", 20, "insufficient_long_history"),
    )
    for name, n, shortage_reason in horizons:
        req_days = n + 1
        comp_id = f"{symbol}:f1_{name}"
        window, closes, refs, err, cnt = _benchmark_window_closes(
            snapshot, symbol, req_days, shortage_reason=shortage_reason
        )
        if err is not None or closes is None or window is None:
            out[name] = _missing_component(
                component_id=comp_id,
                formula_id=1,
                code="market_multi_horizon_return",
                unit="ratio",
                reason_code=err or shortage_reason,
                sample_count=cnt,
                required_samples=req_days,
            )
            continue
        ret = (closes[-1] / closes[0]) - _ONE
        out[name] = _ok_decimal_component(
            component_id=comp_id,
            formula_id=1,
            code="market_multi_horizon_return",
            val_dec=ret,
            unit="ratio",
            sample_count=req_days,
            required_samples=req_days,
            window_start=window[0],
            window_end=window[-1],
            intermediates={"start_close": _fmt_dec(closes[0]), "end_close": _fmt_dec(closes[-1])},
            input_refs=refs,
        )
    return out


def _compute_f2_market_turnover_ratio(snapshot: Stage3InputSnapshot) -> dict[str, ComponentResult]:
    out: dict[str, ComponentResult] = {}
    market = snapshot.market_by_date
    valid_dates = {
        d
        for d, m in market.items()
        if m.total_turnover_cny is not None and m.total_turnover_cny >= _ZERO
    }
    specs = (
        ("ratio_5d", 5, "insufficient_market_turnover"),
        ("ratio_20d", 20, "insufficient_long_history"),
    )
    for name, prior_n, shortage_reason in specs:
        req_days = prior_n + 1
        comp_id = f"market:f2_{name}"
        window, err, cnt, w_start, w_end = _collect_consecutive_window(
            snapshot, req_days, valid_dates, shortage_reason=shortage_reason
        )
        if err is not None or window is None:
            out[name] = _missing_component(
                component_id=comp_id,
                formula_id=2,
                code="market_turnover_ratio",
                unit="ratio",
                reason_code=err or shortage_reason,
                sample_count=cnt,
                required_samples=req_days,
                window_start=w_start,
                window_end=w_end,
            )
            continue
        scopes = {market[d].market_scope for d in window}
        if len(scopes) > 1:
            out[name] = _missing_component(
                component_id=comp_id,
                formula_id=2,
                code="market_turnover_ratio",
                unit="ratio",
                reason_code="market_scope_mismatch",
                sample_count=req_days,
                required_samples=req_days,
                window_start=window[0],
                window_end=window[-1],
                intermediates={"observed_scopes": sorted(scopes)},
            )
            continue
        prior_vals = [market[d].total_turnover_cny for d in window[:-1]]
        curr_val = market[window[-1]].total_turnover_cny
        assert all(v is not None for v in prior_vals) and curr_val is not None
        prior_avg = sum(prior_vals, _ZERO) / Decimal(len(prior_vals))  # type: ignore[arg-type]
        refs = tuple(
            {
                "kind": "market_turnover",
                "trade_date": d,
                "market_scope": market[d].market_scope,
                "batch_id": market[d].batch_id,
                "source_id": market[d].source_id,
                "source_license": market[d].source_license,
            }
            for d in window
        )
        if prior_avg <= _ZERO:
            out[name] = _missing_component(
                component_id=comp_id,
                formula_id=2,
                code="market_turnover_ratio",
                unit="ratio",
                reason_code="zero_denominator",
                sample_count=req_days,
                required_samples=req_days,
                window_start=window[0],
                window_end=window[-1],
                input_refs=refs,
            )
            continue
        out[name] = _ok_decimal_component(
            component_id=comp_id,
            formula_id=2,
            code="market_turnover_ratio",
            val_dec=curr_val / prior_avg,
            unit="ratio",
            sample_count=req_days,
            required_samples=req_days,
            window_start=window[0],
            window_end=window[-1],
            intermediates={
                "market_scope": next(iter(scopes)),
                "current_turnover_cny": _fmt_dec(curr_val),
                "prior_avg_cny": _fmt_dec(prior_avg),
                "exclude_current_day": True,
            },
            input_refs=refs,
        )
    return out


def _compute_f3_style_spread(
    snapshot: Stage3InputSnapshot, taxonomy: V2Taxonomy
) -> ComponentResult:
    grow_sym, value_sym = taxonomy.style_spread_pair
    w_g, c_g, refs_g, err_g, cnt_g = _benchmark_window_closes(
        snapshot, grow_sym, 2, shortage_reason="missing_benchmark_pair"
    )
    w_v, c_v, refs_v, err_v, cnt_v = _benchmark_window_closes(
        snapshot, value_sym, 2, shortage_reason="missing_benchmark_pair"
    )
    if err_g is not None or c_g is None or err_v is not None or c_v is None or w_g is None or w_v is None:
        reason = err_g if err_g == "date_gap_in_window" or err_v == "date_gap_in_window" else (err_g or err_v or "missing_benchmark_pair")
        return _missing_component(
            component_id="market:f3_style_spread_1d",
            formula_id=3,
            code="benchmark_style_spread",
            unit="pct_points",
            reason_code=reason,
            sample_count=min(cnt_g, cnt_v),
            required_samples=2,
        )
    ret_g = (c_g[-1] / c_g[0]) - _ONE
    ret_v = (c_v[-1] / c_v[0]) - _ONE
    spread_pct = (ret_g - ret_v) * _HUNDRED
    return _ok_decimal_component(
        component_id="market:f3_style_spread_1d",
        formula_id=3,
        code="benchmark_style_spread",
        val_dec=spread_pct,
        unit="pct_points",
        sample_count=2,
        required_samples=2,
        window_start=w_g[0],
        window_end=w_g[-1],
        intermediates={
            "growth_symbol": grow_sym,
            "value_symbol": value_sym,
            "growth_ret_1d_pct": _fmt_dec(ret_g * _HUNDRED),
            "value_ret_1d_pct": _fmt_dec(ret_v * _HUNDRED),
        },
        input_refs=refs_g + refs_v,
    )


def _compute_f4_ma_bias(snapshot: Stage3InputSnapshot, symbol: str) -> dict[str, ComponentResult]:
    out: dict[str, ComponentResult] = {}
    ma_vals: dict[int, Decimal] = {}
    refs_60: tuple[dict[str, Any], ...] = ()
    w_60: tuple[str, ...] | None = None

    for n, comp_key in ((20, "bias_20d"), (60, "bias_60d")):
        window, closes, refs, err, cnt = _benchmark_window_closes(
            snapshot, symbol, n, shortage_reason="insufficient_long_history"
        )
        comp_id = f"market:f4_{comp_key}"
        if err is not None or closes is None or window is None:
            out[comp_key] = _missing_component(
                component_id=comp_id,
                formula_id=4,
                code="benchmark_ma_bias",
                unit="ratio",
                reason_code=err or "insufficient_long_history",
                sample_count=cnt,
                required_samples=n,
            )
            continue
        ma_n = sum(closes, _ZERO) / Decimal(n)
        if ma_n <= _ZERO:
            out[comp_key] = _missing_component(
                component_id=comp_id,
                formula_id=4,
                code="benchmark_ma_bias",
                unit="ratio",
                reason_code="zero_denominator",
                sample_count=n,
                required_samples=n,
                window_start=window[0],
                window_end=window[-1],
                input_refs=refs,
            )
            continue
        ma_vals[n] = ma_n
        if n == 60:
            ma_vals[5] = sum(closes[-5:], _ZERO) / Decimal("5")
            refs_60 = refs
            w_60 = window
        bias = (closes[-1] / ma_n) - _ONE
        out[comp_key] = _ok_decimal_component(
            component_id=comp_id,
            formula_id=4,
            code="benchmark_ma_bias",
            val_dec=bias,
            unit="ratio",
            sample_count=n,
            required_samples=n,
            window_start=window[0],
            window_end=window[-1],
            intermediates={"close_t": _fmt_dec(closes[-1]), f"ma_{n}": _fmt_dec(ma_n)},
            input_refs=refs,
        )

    if 5 in ma_vals and 20 in ma_vals and 60 in ma_vals and w_60 is not None:
        bullish = ma_vals[5] > ma_vals[20] > ma_vals[60]
        bearish = ma_vals[5] < ma_vals[20] < ma_vals[60]
        out["ma_bullish_alignment"] = ComponentResult(
            component_id="market:f4_ma_bullish_alignment",
            formula_id=4,
            code="benchmark_ma_bias",
            status="ok",
            value=bullish,
            value_decimal=None,
            unit="bool",
            reason_code=None,
            sample_count=60,
            required_samples=60,
            window_start=w_60[0],
            window_end=w_60[-1],
            intermediates={
                "ma_5": _fmt_dec(ma_vals[5]),
                "ma_20": _fmt_dec(ma_vals[20]),
                "ma_60": _fmt_dec(ma_vals[60]),
                "ma_bearish_alignment": bearish,
            },
            input_refs=refs_60,
        )
    else:
        bias60_res = out["bias_60d"]
        out["ma_bullish_alignment"] = _missing_component(
            component_id="market:f4_ma_bullish_alignment",
            formula_id=4,
            code="benchmark_ma_bias",
            unit="bool",
            reason_code=bias60_res.reason_code or "insufficient_long_history",
            sample_count=bias60_res.sample_count,
            required_samples=60,
        )
    return out


def _compute_f5_vol_drawdown(snapshot: Stage3InputSnapshot, symbol: str) -> dict[str, ComponentResult]:
    window_21, closes_21, refs_21, err_21, cnt_21 = _benchmark_window_closes(
        snapshot, symbol, 21, shortage_reason="insufficient_long_history"
    )
    if err_21 is not None or closes_21 is None or window_21 is None:
        log_vol_res = _missing_component(
            component_id="market:f5_log_vol_20d",
            formula_id=5,
            code="benchmark_vol_drawdown_20d",
            unit="ratio",
            reason_code=err_21 or "insufficient_long_history",
            sample_count=cnt_21,
            required_samples=21,
        )
    else:
        log_rets = [math.log(float(closes_21[i] / closes_21[i - 1])) for i in range(1, len(closes_21))]
        vol_dec = Decimal(str(statistics.stdev(log_rets)))
        log_vol_res = _ok_decimal_component(
            component_id="market:f5_log_vol_20d",
            formula_id=5,
            code="benchmark_vol_drawdown_20d",
            val_dec=vol_dec,
            unit="ratio",
            sample_count=21,
            required_samples=21,
            window_start=window_21[0],
            window_end=window_21[-1],
            intermediates={"daily_log_returns": len(log_rets), "ddof": 1},
            input_refs=refs_21,
        )

    window_20, closes_20, refs_20, err_20, cnt_20 = _benchmark_window_closes(
        snapshot, symbol, 20, shortage_reason="insufficient_long_history"
    )
    if err_20 is not None or closes_20 is None or window_20 is None:
        dd_res = _missing_component(
            component_id="market:f5_max_drawdown_20d",
            formula_id=5,
            code="benchmark_vol_drawdown_20d",
            unit="ratio",
            reason_code=err_20 or "insufficient_long_history",
            sample_count=cnt_20,
            required_samples=20,
        )
    else:
        peak = closes_20[0]
        max_dd = _ZERO
        for c in closes_20:
            if c > peak:
                peak = c
            dd = (c / peak) - _ONE
            if dd < max_dd:
                max_dd = dd
        dd_res = _ok_decimal_component(
            component_id="market:f5_max_drawdown_20d",
            formula_id=5,
            code="benchmark_vol_drawdown_20d",
            val_dec=max_dd,
            unit="ratio",
            sample_count=20,
            required_samples=20,
            window_start=window_20[0],
            window_end=window_20[-1],
            intermediates={"window_peak": _fmt_dec(peak), "end_close": _fmt_dec(closes_20[-1])},
            input_refs=refs_20,
        )
    return {"log_vol_20d": log_vol_res, "max_drawdown_20d": dd_res}


def _compute_f6_sector_rs(
    snapshot: Stage3InputSnapshot,
    sector_code: str,
    benchmark_symbol: str,
) -> dict[str, ComponentResult]:
    out: dict[str, ComponentResult] = {}
    for key, n in (("rs_1d", 1), ("rs_5d", 5)):
        req_days = n + 1
        comp_id = f"{sector_code}:f6_{key}"
        w_s, c_s, refs_s, err_s, cnt_s = _sector_window_closes(
            snapshot, sector_code, req_days, shortage_reason="insufficient_sector_history"
        )
        w_b, c_b, refs_b, err_b, cnt_b = _benchmark_window_closes(
            snapshot, benchmark_symbol, req_days, shortage_reason="insufficient_history"
        )
        if err_s is not None or c_s is None or err_b is not None or c_b is None or w_s is None:
            if err_s == "date_gap_in_window" or err_b == "date_gap_in_window":
                reason = "date_gap_in_window"
            else:
                reason = err_s or err_b or "insufficient_sector_history"
            out[key] = _missing_component(
                component_id=comp_id,
                formula_id=6,
                code="sector_relative_strength",
                unit="ratio",
                reason_code=reason,
                sample_count=min(cnt_s, cnt_b),
                required_samples=req_days,
            )
            continue
        sec_ret = (c_s[-1] / c_s[0]) - _ONE
        bench_ret = (c_b[-1] / c_b[0]) - _ONE
        rs = sec_ret - bench_ret
        out[key] = _ok_decimal_component(
            component_id=comp_id,
            formula_id=6,
            code="sector_relative_strength",
            val_dec=rs,
            unit="ratio",
            sample_count=req_days,
            required_samples=req_days,
            window_start=w_s[0],
            window_end=w_s[-1],
            intermediates={
                "sector_return": _fmt_dec(sec_ret),
                "benchmark_return": _fmt_dec(bench_ret),
                "benchmark_symbol": benchmark_symbol,
            },
            input_refs=refs_s + refs_b,
        )
    return out


def _compute_f7_turnover_share(
    snapshot: Stage3InputSnapshot, sector_code: str
) -> dict[str, ComponentResult]:
    out: dict[str, ComponentResult] = {}
    panels = snapshot.sector_panels_by_date
    market = snapshot.market_by_date
    valid_dates: set[str] = set()
    for d in snapshot.aligned_trading_dates:
        p = panels.get(d)
        m = market.get(d)
        if (
            p is not None
            and m is not None
            and sector_code in p.sectors
            and p.sectors[sector_code].turnover_cny is not None
            and m.total_turnover_cny is not None
            and m.total_turnover_cny > _ZERO
        ):
            valid_dates.add(d)

    w1, err1, cnt1, _, _ = _collect_consecutive_window(
        snapshot, 1, valid_dates, shortage_reason="insufficient_turnover_share"
    )
    if err1 is not None or w1 is None:
        out["turnover_share"] = _missing_component(
            component_id=f"{sector_code}:f7_turnover_share",
            formula_id=7,
            code="sector_turnover_share",
            unit="ratio",
            reason_code=err1 or "insufficient_turnover_share",
            sample_count=cnt1,
            required_samples=1,
        )
    else:
        d_t = w1[0]
        p_t = panels[d_t]
        m_t = market[d_t]
        sec_turn = p_t.sectors[sector_code].turnover_cny
        tot_turn = m_t.total_turnover_cny
        assert sec_turn is not None and tot_turn is not None
        share_t = sec_turn / tot_turn
        refs_1 = (
            {
                "kind": "sector_turnover",
                "sector_code": sector_code,
                "trade_date": d_t,
                "batch_id": p_t.batch_id,
                "source_id": p_t.source_id,
                "source_license": p_t.source_license,
            },
            {
                "kind": "market_turnover",
                "trade_date": d_t,
                "market_scope": m_t.market_scope,
                "batch_id": m_t.batch_id,
                "source_id": m_t.source_id,
                "source_license": m_t.source_license,
            },
        )
        out["turnover_share"] = _ok_decimal_component(
            component_id=f"{sector_code}:f7_turnover_share",
            formula_id=7,
            code="sector_turnover_share",
            val_dec=share_t,
            unit="ratio",
            sample_count=1,
            required_samples=1,
            window_start=d_t,
            window_end=d_t,
            intermediates={"market_scope": m_t.market_scope},
            input_refs=refs_1,
        )

    w6, err6, cnt6, _, _ = _collect_consecutive_window(
        snapshot, 6, valid_dates, shortage_reason="insufficient_turnover_share"
    )
    if err6 is not None or w6 is None:
        out["turnover_share_delta_5d_pct"] = _missing_component(
            component_id=f"{sector_code}:f7_turnover_share_delta_5d_pct",
            formula_id=7,
            code="sector_turnover_share",
            unit="pct_points",
            reason_code=err6 or "insufficient_turnover_share",
            sample_count=cnt6,
            required_samples=6,
        )
    else:
        scopes = {market[d].market_scope for d in w6}
        if len(scopes) > 1:
            out["turnover_share_delta_5d_pct"] = _missing_component(
                component_id=f"{sector_code}:f7_turnover_share_delta_5d_pct",
                formula_id=7,
                code="sector_turnover_share",
                unit="pct_points",
                reason_code="market_scope_mismatch",
                sample_count=6,
                required_samples=6,
                window_start=w6[0],
                window_end=w6[-1],
                intermediates={"observed_scopes": sorted(scopes)},
            )
        else:
            d_0, d_t = w6[0], w6[-1]
            sh_0 = panels[d_0].sectors[sector_code].turnover_cny / market[d_0].total_turnover_cny  # type: ignore[operator]
            sh_t = panels[d_t].sectors[sector_code].turnover_cny / market[d_t].total_turnover_cny  # type: ignore[operator]
            delta_pct = (sh_t - sh_0) * _HUNDRED
            refs_6 = (
                {
                    "kind": "sector_turnover",
                    "sector_code": sector_code,
                    "trade_date": d_0,
                    "batch_id": panels[d_0].batch_id,
                    "source_id": panels[d_0].source_id,
                    "source_license": panels[d_0].source_license,
                },
                {
                    "kind": "sector_turnover",
                    "sector_code": sector_code,
                    "trade_date": d_t,
                    "batch_id": panels[d_t].batch_id,
                    "source_id": panels[d_t].source_id,
                    "source_license": panels[d_t].source_license,
                },
            )
            out["turnover_share_delta_5d_pct"] = _ok_decimal_component(
                component_id=f"{sector_code}:f7_turnover_share_delta_5d_pct",
                formula_id=7,
                code="sector_turnover_share",
                val_dec=delta_pct,
                unit="pct_points",
                sample_count=6,
                required_samples=6,
                window_start=d_0,
                window_end=d_t,
                intermediates={
                    "share_start": _fmt_dec(sh_0),
                    "share_end": _fmt_dec(sh_t),
                    "market_scope": next(iter(scopes)),
                },
                input_refs=refs_6,
            )
    return out


def _compute_f9_price_volume_matrix(
    *,
    sector_code: str,
    sector_r1: Decimal | None,
    r1_reason: str | None,
    f8_res: ComponentResult,
    r1_refs: tuple[dict[str, Any], ...],
    contract: V2Contract,
) -> ComponentResult:
    comp_id = f"{sector_code}:f9_price_volume_state"
    if sector_r1 is None or f8_res.status != "ok" or f8_res.value_decimal is None:
        return _missing_component(
            component_id=comp_id,
            formula_id=9,
            code="sector_price_volume_matrix",
            unit="enum",
            reason_code="unknown_price_volume_state",
            value="unknown",
            sample_count=min(f8_res.sample_count, 2 if sector_r1 is not None else 0),
            required_samples=6,
            intermediates={
                "ret_1d_reason": r1_reason,
                "volume_ratio_reason": f8_res.reason_code,
            },
            input_refs=r1_refs + f8_res.input_refs,
        )

    th = contract.thresholds
    band = Decimal(str(th["flat_return_band_pct"])) / _HUNDRED
    surge = Decimal(str(th["volume_surge_ratio"]))
    shrink = Decimal(str(th["volume_shrink_ratio"]))
    stag_vr = Decimal(str(th["stagnation_volume_ratio_min"]))
    stag_ret = Decimal(str(th["stagnation_max_return"]))
    heavy_vr = Decimal(str(th["heavy_drop_volume_ratio_min"]))
    heavy_ret = Decimal(str(th["heavy_drop_max_return"]))

    vr = f8_res.value_decimal
    is_stagnation = vr >= stag_vr and -band <= sector_r1 <= stag_ret
    is_heavy_drop = vr >= heavy_vr and sector_r1 <= heavy_ret

    if vr >= surge and sector_r1 < -band:
        state = "volume_surge_drop"
    elif is_stagnation:
        state = "volume_surge_stagnation"
    elif vr >= surge and sector_r1 > band:
        state = "volume_surge_rise"
    elif vr <= shrink and sector_r1 > band:
        state = "volume_shrink_rise"
    elif vr <= shrink and sector_r1 < -band:
        state = "volume_shrink_pullback"
    elif sector_r1 > band:
        state = "normal_volume_rise"
    elif sector_r1 < -band:
        state = "normal_volume_drop"
    elif vr >= surge:
        state = "volume_surge_flat"
    elif vr <= shrink:
        state = "volume_shrink_flat"
    else:
        state = "normal_volume_flat"

    return ComponentResult(
        component_id=comp_id,
        formula_id=9,
        code="sector_price_volume_matrix",
        status="ok",
        value=state,
        value_decimal=None,
        unit="enum",
        reason_code=None,
        sample_count=f8_res.sample_count,
        required_samples=6,
        window_start=f8_res.window_start,
        window_end=f8_res.window_end,
        intermediates={
            "sector_ret_1d": _fmt_dec(sector_r1),
            "sector_turnover_ratio_5d": _fmt_dec(vr),
            "is_stagnation": is_stagnation,
            "is_heavy_drop": is_heavy_drop,
        },
        input_refs=r1_refs + f8_res.input_refs,
    )


def _compute_f10_cross_section_and_streak(
    snapshot: Stage3InputSnapshot,
    taxonomy: V2Taxonomy,
    contract: V2Contract,
) -> tuple[dict[str, dict[str, ComponentResult]], dict[str, Any]]:
    floor = Decimal(str(contract.formulas_meta["min_cross_section_coverage"]))
    expected_count = len(taxonomy.sectors)
    dates = snapshot.aligned_trading_dates
    cal_err = _calendar_gate_reason(snapshot)

    out: dict[str, dict[str, ComponentResult]] = {s.sector_code: {} for s in taxonomy.sectors}
    if cal_err is not None or len(dates) < 2:
        reason = cal_err or "insufficient_history"
        for s in taxonomy.sectors:
            out[s.sector_code]["return_percentile"] = _missing_component(
                component_id=f"{s.sector_code}:f10_return_percentile",
                formula_id=10,
                code="sector_cross_section_rank_streak",
                unit="percentile",
                reason_code=reason,
                sample_count=len(dates),
                required_samples=2,
            )
            out[s.sector_code]["return_streak"] = _missing_component(
                component_id=f"{s.sector_code}:f10_return_streak",
                formula_id=10,
                code="sector_cross_section_rank_streak",
                unit="days",
                reason_code=reason,
                sample_count=len(dates),
                required_samples=2,
            )
        return out, {
            "expected_sector_count": expected_count,
            "valid_return_count": 0,
            "coverage_ratio": "0",
            "meets_coverage_floor": False,
        }

    today_idx = len(dates) - 1
    d_t = dates[today_idx]
    d_prev = dates[today_idx - 1]
    p_t = snapshot.sector_panels_by_date.get(d_t)
    p_prev = snapshot.sector_panels_by_date.get(d_prev)

    today_returns: dict[str, Decimal] = {}
    today_reasons: dict[str, str] = {}
    today_refs: dict[str, tuple[dict[str, Any], ...]] = {}
    for s in taxonomy.sectors:
        ret, err, refs, _ = _sector_daily_return_at(snapshot, s.sector_code, today_idx)
        today_refs[s.sector_code] = refs
        row_t = p_t.sectors.get(s.sector_code) if p_t is not None else None
        if ret is not None and row_t is not None and row_t.is_valid_for_coverage:
            today_returns[s.sector_code] = ret
        else:
            today_reasons[s.sector_code] = err or "missing_sector_return"

    valid_count = len(today_returns)
    cov_ratio = Decimal(valid_count) / Decimal(expected_count)
    meets_cov = p_t is not None and p_prev is not None and cov_ratio >= floor

    percentiles: dict[str, tuple[Decimal, Decimal]] = {}
    if meets_cov:
        ordered = sorted(today_returns.items(), key=lambda kv: (kv[1], kv[0]))
        idx_cursor = 0
        while idx_cursor < len(ordered):
            val = ordered[idx_cursor][1]
            end_cursor = idx_cursor + 1
            while end_cursor < len(ordered) and ordered[end_cursor][1] == val:
                end_cursor += 1
            rank_start = Decimal(idx_cursor + 1)
            rank_end = Decimal(end_cursor)
            avg_rank = (rank_start + rank_end) / Decimal("2")
            pct = (
                Decimal("50")
                if len(ordered) == 1
                else ((avg_rank - _ONE) / Decimal(len(ordered) - 1)) * _HUNDRED
            )
            for j in range(idx_cursor, end_cursor):
                percentiles[ordered[j][0]] = (pct, avg_rank)
            idx_cursor = end_cursor

    panel_dates = set(snapshot.sector_panels_by_date.keys())
    earliest_panel_date = min(panel_dates) if panel_dates else None

    for s in taxonomy.sectors:
        code = s.sector_code
        if not meets_cov:
            if p_t is None or p_prev is None:
                miss_list = [d for d in (d_prev, d_t) if d not in panel_dates]
                reason_pct = _classify_missing_window_reason(
                    (d_prev, d_t), miss_list, panel_dates, shortage_reason="insufficient_coverage"
                )
            else:
                reason_pct = "insufficient_coverage"
            out[code]["return_percentile"] = _missing_component(
                component_id=f"{code}:f10_return_percentile",
                formula_id=10,
                code="sector_cross_section_rank_streak",
                unit="percentile",
                reason_code=reason_pct,
                sample_count=valid_count,
                required_samples=expected_count,
                window_start=d_prev,
                window_end=d_t,
                intermediates={"coverage_ratio": _fmt_dec(cov_ratio)},
            )
        elif code not in percentiles:
            out[code]["return_percentile"] = _missing_component(
                component_id=f"{code}:f10_return_percentile",
                formula_id=10,
                code="sector_cross_section_rank_streak",
                unit="percentile",
                reason_code=today_reasons.get(code, "missing_sector_return"),
                sample_count=valid_count,
                required_samples=expected_count,
                window_start=d_prev,
                window_end=d_t,
                intermediates={"coverage_ratio": _fmt_dec(cov_ratio)},
            )
        else:
            pct_val, avg_rk = percentiles[code]
            out[code]["return_percentile"] = _ok_decimal_component(
                component_id=f"{code}:f10_return_percentile",
                formula_id=10,
                code="sector_cross_section_rank_streak",
                val_dec=pct_val,
                unit="percentile",
                sample_count=valid_count,
                required_samples=expected_count,
                window_start=d_prev,
                window_end=d_t,
                intermediates={
                    "avg_rank": _fmt_dec(avg_rk),
                    "valid_sector_count": valid_count,
                    "coverage_ratio": _fmt_dec(cov_ratio),
                },
                input_refs=today_refs.get(code, ()),
            )

        r_today, r_err, r_refs, _ = _sector_daily_return_at(snapshot, code, today_idx)
        if r_today is None:
            out[code]["return_streak"] = _missing_component(
                component_id=f"{code}:f10_return_streak",
                formula_id=10,
                code="sector_cross_section_rank_streak",
                unit="days",
                reason_code=r_err or "insufficient_sector_history",
                sample_count=0,
                required_samples=2,
            )
            continue

        if r_today == _ZERO:
            out[code]["return_streak"] = _ok_decimal_component(
                component_id=f"{code}:f10_return_streak",
                formula_id=10,
                code="sector_cross_section_rank_streak",
                val_dec=_ZERO,
                unit="days",
                sample_count=1,
                required_samples=2,
                window_start=d_prev,
                window_end=d_t,
                intermediates={"flat_reset": True},
                input_refs=r_refs,
            )
            continue

        sign = 1 if r_today > _ZERO else -1
        streak = sign
        w_start = d_prev
        gap_reason: str | None = None
        all_refs = list(r_refs)

        k = today_idx - 1
        while k >= 1:
            d_k_prev = dates[k - 1]
            d_k_curr = dates[k]
            if earliest_panel_date is not None and d_k_prev < earliest_panel_date:
                # Reached cold-start history start cleanly.
                break
            rk, rk_err, rk_refs, _ = _sector_daily_return_at(snapshot, code, k)
            if rk is None:
                gap_reason = "date_gap_in_window" if rk_err == "date_gap_in_window" else "unknown_streak_due_to_missing_day"
                break
            rk_sign = 1 if rk > _ZERO else (-1 if rk < _ZERO else 0)
            if rk_sign != sign:
                break
            streak += sign
            w_start = d_k_prev
            all_refs.extend(rk_refs)
            k -= 1

        if gap_reason is not None:
            out[code]["return_streak"] = _missing_component(
                component_id=f"{code}:f10_return_streak",
                formula_id=10,
                code="sector_cross_section_rank_streak",
                unit="days",
                reason_code=gap_reason,
                sample_count=abs(streak),
                required_samples=2,
                window_start=w_start,
                window_end=d_t,
            )
        else:
            out[code]["return_streak"] = _ok_decimal_component(
                component_id=f"{code}:f10_return_streak",
                formula_id=10,
                code="sector_cross_section_rank_streak",
                val_dec=Decimal(streak),
                unit="days",
                sample_count=abs(streak) + 1,
                required_samples=2,
                window_start=w_start,
                window_end=d_t,
                intermediates={"direction": "up" if sign > 0 else "down"},
                input_refs=tuple(all_refs[:12]),
            )

    meta = {
        "expected_sector_count": expected_count,
        "valid_return_count": valid_count,
        "coverage_ratio": _fmt_dec(cov_ratio),
        "meets_coverage_floor": meets_cov,
    }
    return out, meta


def _compute_f11_vol_adjusted_momentum(
    snapshot: Stage3InputSnapshot,
    sector_code: str,
    benchmark_symbol: str,
    f6_rs_5d: ComponentResult,
) -> ComponentResult:
    comp_id = f"{sector_code}:f11_vol_adjusted_momentum"
    w_s, c_s, refs_s, err_s, cnt_s = _sector_window_closes(
        snapshot, sector_code, 21, shortage_reason="insufficient_long_history"
    )
    w_b, c_b, refs_b, err_b, cnt_b = _benchmark_window_closes(
        snapshot, benchmark_symbol, 21, shortage_reason="insufficient_long_history"
    )
    if err_s is not None or c_s is None or err_b is not None or c_b is None or w_s is None:
        reason = "date_gap_in_window" if ("date_gap_in_window" in (err_s, err_b)) else "insufficient_long_history"
        return _missing_component(
            component_id=comp_id,
            formula_id=11,
            code="sector_vol_adjusted_momentum",
            unit="z_score",
            reason_code=reason,
            sample_count=min(cnt_s, cnt_b),
            required_samples=21,
        )
    if f6_rs_5d.status != "ok" or f6_rs_5d.value_decimal is None:
        return _missing_component(
            component_id=comp_id,
            formula_id=11,
            code="sector_vol_adjusted_momentum",
            unit="z_score",
            reason_code=f6_rs_5d.reason_code or "insufficient_long_history",
            sample_count=21,
            required_samples=21,
        )

    rel_daily: list[float] = []
    for i in range(1, 21):
        sec_r = (c_s[i] / c_s[i - 1]) - _ONE
        bench_r = (c_b[i] / c_b[i - 1]) - _ONE
        rel_daily.append(float(sec_r - bench_r))

    std20 = Decimal(str(statistics.stdev(rel_daily)))
    if std20 <= _EPSILON_STD:
        return _missing_component(
            component_id=comp_id,
            formula_id=11,
            code="sector_vol_adjusted_momentum",
            unit="z_score",
            reason_code="zero_volatility",
            sample_count=21,
            required_samples=21,
            window_start=w_s[0],
            window_end=w_s[-1],
            intermediates={"std20": _fmt_dec(std20)},
            input_refs=refs_s + refs_b,
        )

    denom = std20 * _SQRT_5
    z_score = f6_rs_5d.value_decimal / denom
    return _ok_decimal_component(
        component_id=comp_id,
        formula_id=11,
        code="sector_vol_adjusted_momentum",
        val_dec=z_score,
        unit="z_score",
        sample_count=21,
        required_samples=21,
        window_start=w_s[0],
        window_end=w_s[-1],
        intermediates={
            "rs_5d": _fmt_dec(f6_rs_5d.value_decimal),
            "std20": _fmt_dec(std20),
            "scaled_vol_5d": _fmt_dec(denom),
        },
        input_refs=refs_s + refs_b,
    )


def _compute_f12_event_heat_proximity(
    snapshot: Stage3InputSnapshot, event: PointInTimeEvent
) -> ComponentResult:
    comp_id = f"event:{event.event_id}:f12"
    cutoff_dt = instant(snapshot.as_of_utc)
    trade_d = date.fromisoformat(snapshot.trade_date)
    refs = tuple(event.evidence_refs)

    if event.effective_conflict:
        return _missing_component(
            component_id=comp_id,
            formula_id=12,
            code="event_heat_decay_proximity",
            unit="score",
            reason_code="event_conflict",
            sample_count=len(refs),
            required_samples=1,
            input_refs=refs,
        )

    if event.effective_status == "confirmed":
        if event.historical_state_unverifiable:
            return _missing_component(
                component_id=comp_id,
                formula_id=12,
                code="event_heat_decay_proximity",
                unit="score",
                reason_code=event.unverifiable_reason or "historical_state_unverifiable",
                sample_count=len(refs),
                required_samples=1,
                input_refs=refs,
            )
        anchor_ts = event.resonance_anchor_utc or event.confirmed_at_utc
        if anchor_ts is None:
            return _missing_component(
                component_id=comp_id,
                formula_id=12,
                code="event_heat_decay_proximity",
                unit="score",
                reason_code="missing_confirmation_timestamp",
                sample_count=len(refs),
                required_samples=1,
                input_refs=refs,
            )
        age_sec = max(0.0, (cutoff_dt - instant(anchor_ts)).total_seconds())
        age_days = age_sec / 86400.0
        base_w = _IMPACT_BASE_WEIGHTS.get(event.impact_level, Decimal("0.1"))
        heat = base_w * Decimal(str(math.pow(0.5, age_days / 3.0)))
        return _ok_decimal_component(
            component_id=comp_id,
            formula_id=12,
            code="event_heat_decay_proximity",
            val_dec=heat,
            unit="score",
            sample_count=len(refs),
            required_samples=1,
            window_start=anchor_ts,
            window_end=snapshot.as_of_utc,
            intermediates={
                "kind": "confirmed_heat",
                "base_weight": _fmt_dec(base_w),
                "age_days": round(age_days, 6),
                "half_life_days": 3,
                "reminder_acks_ignored": event.reminder_ack_count_as_of,
            },
            input_refs=refs,
        )

    if event.effective_status in ("upcoming", "rescheduled"):
        if event.effective_date_precision != "exact_day" or event.effective_event_date is None:
            return _missing_component(
                component_id=comp_id,
                formula_id=12,
                code="event_heat_decay_proximity",
                unit="score",
                reason_code="missing_event_timing",
                sample_count=len(refs),
                required_samples=1,
                intermediates={"date_precision": event.effective_date_precision},
                input_refs=refs,
            )
        ev_d = date.fromisoformat(event.effective_event_date)
        days_until = (ev_d - trade_d).days
        if days_until < 0:
            return _missing_component(
                component_id=comp_id,
                formula_id=12,
                code="event_heat_decay_proximity",
                unit="score",
                reason_code="event_overdue_unconfirmed",
                sample_count=len(refs),
                required_samples=1,
                input_refs=refs,
            )
        prox = _ONE / (_ONE + Decimal(days_until) / Decimal("7"))
        return _ok_decimal_component(
            component_id=comp_id,
            formula_id=12,
            code="event_heat_decay_proximity",
            val_dec=prox,
            unit="score",
            sample_count=len(refs),
            required_samples=1,
            window_start=snapshot.trade_date,
            window_end=event.effective_event_date,
            intermediates={
                "kind": "future_proximity",
                "days_until": days_until,
                "reminder_acks_ignored": event.reminder_ack_count_as_of,
            },
            input_refs=refs,
        )

    return _missing_component(
        component_id=comp_id,
        formula_id=12,
        code="event_heat_decay_proximity",
        unit="score",
        reason_code=f"event_status_{event.effective_status}",
        sample_count=len(refs),
        required_samples=1,
        input_refs=refs,
    )


def _compute_f13_event_sector_resonance(
    snapshot: Stage3InputSnapshot,
    event: PointInTimeEvent,
    sector_code: str,
    benchmark_symbol: str,
    contract: V2Contract,
) -> ComponentResult:
    comp_id = f"event:{event.event_id}:{sector_code}:f13"
    refs = tuple(event.evidence_refs)

    if event.effective_conflict:
        return _missing_component(
            component_id=comp_id,
            formula_id=13,
            code="event_sector_resonance",
            unit="ratio",
            reason_code="event_conflict",
            sample_count=0,
            required_samples=1,
            input_refs=refs,
        )
    if event.historical_state_unverifiable:
        return _missing_component(
            component_id=comp_id,
            formula_id=13,
            code="event_sector_resonance",
            unit="ratio",
            reason_code=event.unverifiable_reason or "historical_state_unverifiable",
            sample_count=0,
            required_samples=1,
            input_refs=refs,
        )
    if event.effective_status in ("upcoming", "rescheduled"):
        return _missing_component(
            component_id=comp_id,
            formula_id=13,
            code="event_sector_resonance",
            unit="ratio",
            reason_code="future_event_not_realized_evidence",
            sample_count=0,
            required_samples=1,
            input_refs=refs,
        )
    if event.effective_status == "awaiting_verification":
        return _missing_component(
            component_id=comp_id,
            formula_id=13,
            code="event_sector_resonance",
            unit="ratio",
            reason_code="awaiting_verification_not_confirmed",
            sample_count=0,
            required_samples=1,
            input_refs=refs,
        )
    if event.effective_status != "confirmed":
        return _missing_component(
            component_id=comp_id,
            formula_id=13,
            code="event_sector_resonance",
            unit="ratio",
            reason_code=f"event_status_{event.effective_status}",
            sample_count=0,
            required_samples=1,
            input_refs=refs,
        )
    if event.resonance_anchor_utc is None:
        return _missing_component(
            component_id=comp_id,
            formula_id=13,
            code="event_sector_resonance",
            unit="ratio",
            reason_code="missing_confirmation_timestamp",
            sample_count=0,
            required_samples=1,
            input_refs=refs,
        )
    if event.effective_direction not in ("bullish", "bearish"):
        return _missing_component(
            component_id=comp_id,
            formula_id=13,
            code="event_sector_resonance",
            unit="ratio",
            reason_code="unknown_or_neutral_event_direction",
            sample_count=0,
            required_samples=1,
            input_refs=refs,
        )

    cal_err = _calendar_gate_reason(snapshot)
    if cal_err is not None:
        return _missing_component(
            component_id=comp_id,
            formula_id=13,
            code="event_sector_resonance",
            unit="ratio",
            reason_code=cal_err,
            sample_count=0,
            required_samples=1,
            input_refs=refs,
        )

    anchor_dt = instant(event.resonance_anchor_utc)
    cutoff_dt = instant(snapshot.as_of_utc)
    anchor_sh_date = anchor_dt.astimezone(SHANGHAI_TZ).date().isoformat()
    if anchor_sh_date > snapshot.trade_date:
        return _missing_component(
            component_id=comp_id,
            formula_id=13,
            code="event_sector_resonance",
            unit="ratio",
            reason_code="pending_window",
            status="pending_window",
            sample_count=0,
            required_samples=1,
            input_refs=refs,
        )
    if not snapshot.calendar.covers_range(anchor_sh_date, snapshot.trade_date):
        return _missing_component(
            component_id=comp_id,
            formula_id=13,
            code="event_sector_resonance",
            unit="ratio",
            reason_code="calendar_gap",
            sample_count=0,
            required_samples=1,
            input_refs=refs,
        )

    # Dual time gate: full session open strictly after anchor_utc AND close <= as_of_utc.
    eligible_days: list[str] = []
    for d in sorted(snapshot.calendar.trading_days):
        if d > snapshot.trade_date:
            continue
        open_utc = instant(f"{d}T09:30:00+08:00")
        close_utc = instant(f"{d}T15:00:00+08:00")
        if open_utc > anchor_dt and close_utc <= cutoff_dt:
            eligible_days.append(d)

    if not eligible_days:
        return _missing_component(
            component_id=comp_id,
            formula_id=13,
            code="event_sector_resonance",
            unit="ratio",
            reason_code="pending_window",
            status="pending_window",
            sample_count=0,
            required_samples=1,
            intermediates={
                "resonance_anchor_utc": event.resonance_anchor_utc,
                "as_of_utc": snapshot.as_of_utc,
                "open_after_anchor_gate": True,
                "close_before_cutoff_gate": True,
            },
            input_refs=refs,
        )

    max_td = int(contract.events_and_archive["awaiting_verification_max_trading_days"])
    stale_window = len(eligible_days) > max_td
    obs_days = eligible_days[: min(len(eligible_days), 3)]

    dates = snapshot.aligned_trading_dates
    bench_bars = snapshot.benchmarks_by_symbol.get(benchmark_symbol, {})
    sec_cum = _ONE
    bench_cum = _ONE
    vol_ratios: list[Decimal] = []
    obs_refs = list(refs)

    for d in obs_days:
        try:
            d_idx = dates.index(d)
        except ValueError:
            return _missing_component(
                component_id=comp_id,
                formula_id=13,
                code="event_sector_resonance",
                unit="ratio",
                reason_code="calendar_gap",
                sample_count=0,
                required_samples=len(obs_days),
                input_refs=tuple(obs_refs),
            )
        if d_idx < 1:
            return _missing_component(
                component_id=comp_id,
                formula_id=13,
                code="event_sector_resonance",
                unit="ratio",
                reason_code="insufficient_sector_history",
                sample_count=0,
                required_samples=len(obs_days),
                input_refs=tuple(obs_refs),
            )
        r_sec, r_err, r_refs, _ = _sector_daily_return_at(snapshot, sector_code, d_idx)
        if r_sec is None:
            return _missing_component(
                component_id=comp_id,
                formula_id=13,
                code="event_sector_resonance",
                unit="ratio",
                reason_code=r_err or "insufficient_sector_history",
                sample_count=0,
                required_samples=len(obs_days),
                input_refs=tuple(obs_refs),
            )
        d_prev = dates[d_idx - 1]
        b_prev = bench_bars.get(d_prev)
        b_curr = bench_bars.get(d)
        if b_prev is None or b_curr is None or b_prev.close <= _ZERO:
            return _missing_component(
                component_id=comp_id,
                formula_id=13,
                code="event_sector_resonance",
                unit="ratio",
                reason_code="insufficient_history",
                sample_count=0,
                required_samples=len(obs_days),
                input_refs=tuple(obs_refs),
            )
        r_bench = (b_curr.close / b_prev.close) - _ONE

        f8_day = _compute_sector_turnover_ratio_on_date(snapshot, sector_code, d)
        if f8_day.status != "ok" or f8_day.value_decimal is None:
            return _missing_component(
                component_id=comp_id,
                formula_id=13,
                code="event_sector_resonance",
                unit="ratio",
                reason_code=f8_day.reason_code or "insufficient_sector_turnover",
                sample_count=0,
                required_samples=len(obs_days),
                input_refs=tuple(obs_refs),
            )

        sec_cum *= _ONE + r_sec
        bench_cum *= _ONE + r_bench
        vol_ratios.append(f8_day.value_decimal)
        obs_refs.extend(r_refs)
        obs_refs.extend(f8_day.input_refs)

    ar = (sec_cum - _ONE) - (bench_cum - _ONE)
    mean_vr = sum(vol_ratios, _ZERO) / Decimal(len(vol_ratios))

    th = contract.thresholds
    min_ar = Decimal(str(th["min_resonance_abn_return"]))
    min_vr = Decimal(str(th["min_resonance_abn_volume_ratio"]))
    dir_ok = ar >= min_ar if event.effective_direction == "bullish" else ar <= -min_ar
    passed = (not stale_window) and dir_ok and (mean_vr >= min_vr)

    return _ok_decimal_component(
        component_id=comp_id,
        formula_id=13,
        code="event_sector_resonance",
        val_dec=ar,
        unit="ratio",
        sample_count=len(obs_days),
        required_samples=len(obs_days),
        window_start=obs_days[0],
        window_end=obs_days[-1],
        intermediates={
            "abnormal_return": _fmt_dec(ar),
            "abnormal_volume_ratio": _fmt_dec(mean_vr),
            "event_direction": event.effective_direction,
            "resonance_passed": passed,
            "direction_matched": dir_ok,
            "volume_confirmed": mean_vr >= min_vr,
            "stale_window": stale_window,
            "eligible_trading_days_after_anchor": len(eligible_days),
            "window_days": obs_days,
            "association_only_disclaimer": "contemporaneous_association_not_causality",
        },
        input_refs=tuple(obs_refs),
    )


def _compute_f14_macro(snapshot: Stage3InputSnapshot) -> dict[str, ComponentResult]:
    if not snapshot.macro_series:
        return {
            "__default__": _missing_component(
                component_id="macro:f14_default",
                formula_id=14,
                code="macro_series_period_delta",
                unit="series_unit",
                reason_code="not_applicable",
                status="not_applicable",
                sample_count=0,
                required_samples=2,
            )
        }

    cutoff_dt = instant(snapshot.as_of_utc)
    out: dict[str, ComponentResult] = {}
    for series in snapshot.macro_series:
        comp_id = f"macro:{series.series_id}:f14"
        visible: list[MacroObservation] = [
            obs for obs in series.observations if instant(obs.released_at_utc) <= cutoff_dt
        ]
        if len(visible) < 2:
            out[series.series_id] = _missing_component(
                component_id=comp_id,
                formula_id=14,
                code="macro_series_period_delta",
                unit=series.unit,
                reason_code="not_applicable" if not visible else "insufficient_history",
                status="not_applicable" if not visible else "missing",
                sample_count=len(visible),
                required_samples=2,
                intermediates={"source_id": series.source_id, "source_license": series.source_license},
            )
            continue

        prev_obs, curr_obs = visible[-2], visible[-1]
        delta = curr_obs.value - prev_obs.value
        pct_change = (delta / prev_obs.value) if prev_obs.value > _ZERO else None
        out[series.series_id] = _ok_decimal_component(
            component_id=comp_id,
            formula_id=14,
            code="macro_series_period_delta",
            val_dec=delta,
            unit=series.unit,
            sample_count=len(visible),
            required_samples=2,
            window_start=prev_obs.period,
            window_end=curr_obs.period,
            intermediates={
                "series_id": series.series_id,
                "prev_period": prev_obs.period,
                "curr_period": curr_obs.period,
                "prev_value": _fmt_dec(prev_obs.value),
                "curr_value": _fmt_dec(curr_obs.value),
                "pct_change": _fmt_dec(pct_change),
                "pct_change_skipped_reason": None if pct_change is not None else "nonpositive_prior_value",
                "source_id": series.source_id,
                "source_license": series.source_license,
            },
            input_refs=(
                {
                    "kind": "macro_observation",
                    "series_id": series.series_id,
                    "period": prev_obs.period,
                    "source_id": series.source_id,
                    "source_license": series.source_license,
                    "released_at_utc": prev_obs.released_at_utc,
                },
                {
                    "kind": "macro_observation",
                    "series_id": series.series_id,
                    "period": curr_obs.period,
                    "source_id": series.source_id,
                    "source_license": series.source_license,
                    "released_at_utc": curr_obs.released_at_utc,
                },
            ),
        )
    return out


def evaluate_all_formulas(
    snapshot: Stage3InputSnapshot,
    *,
    contract: V2Contract | None = None,
    taxonomy: V2Taxonomy | None = None,
) -> Stage3FormulaBundle:
    """Evaluate all 14 frozen V2 deterministic formulas cleanly on a read-only snapshot."""
    con = contract if contract is not None else load_v2_contract()
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    default_bench = tax.default_market_code

    bench_summaries = {
        sym: _compute_f1_multi_horizon(snapshot, sym) for sym in tax.required_benchmarks
    }
    f1_default = bench_summaries[default_bench]
    f2_map = _compute_f2_market_turnover_ratio(snapshot)
    f3_comp = _compute_f3_style_spread(snapshot, tax)
    f4_map = _compute_f4_ma_bias(snapshot, default_bench)
    f5_map = _compute_f5_vol_drawdown(snapshot, default_bench)

    market_components: dict[str, ComponentResult] = {
        "f1_ret_1d": f1_default["ret_1d"],
        "f1_ret_5d": f1_default["ret_5d"],
        "f1_ret_20d": f1_default["ret_20d"],
        "f2_ratio_5d": f2_map["ratio_5d"],
        "f2_ratio_20d": f2_map["ratio_20d"],
        "f3_style_spread_1d_pct": f3_comp,
        "f4_bias_20d": f4_map["bias_20d"],
        "f4_bias_60d": f4_map["bias_60d"],
        "f4_ma_bullish_alignment": f4_map["ma_bullish_alignment"],
        "f5_log_vol_20d": f5_map["log_vol_20d"],
        "f5_max_drawdown_20d": f5_map["max_drawdown_20d"],
    }

    f10_all, cs_meta = _compute_f10_cross_section_and_streak(snapshot, tax, con)
    today_idx = len(snapshot.aligned_trading_dates) - 1
    sector_components: dict[str, dict[str, ComponentResult]] = {}

    for entry in tax.sectors:
        sec_code = entry.sector_code
        f6_map = _compute_f6_sector_rs(snapshot, sec_code, default_bench)
        f7_map = _compute_f7_turnover_share(snapshot, sec_code)
        f8_comp = _compute_sector_turnover_ratio_on_date(snapshot, sec_code, snapshot.trade_date)

        if _calendar_gate_reason(snapshot) is None and today_idx >= 1:
            sec_r1, sec_r1_err, sec_r1_refs, _ = _sector_daily_return_at(snapshot, sec_code, today_idx)
        else:
            sec_r1 = None
            sec_r1_err = _calendar_gate_reason(snapshot) or "insufficient_sector_history"
            sec_r1_refs = ()

        f9_comp = _compute_f9_price_volume_matrix(
            sector_code=sec_code,
            sector_r1=sec_r1,
            r1_reason=sec_r1_err,
            f8_res=f8_comp,
            r1_refs=sec_r1_refs,
            contract=con,
        )
        f11_comp = _compute_f11_vol_adjusted_momentum(
            snapshot, sec_code, default_bench, f6_map["rs_5d"]
        )
        sector_components[sec_code] = {
            "f6_rs_1d": f6_map["rs_1d"],
            "f6_rs_5d": f6_map["rs_5d"],
            "f7_turnover_share": f7_map["turnover_share"],
            "f7_turnover_share_delta_5d_pct": f7_map["turnover_share_delta_5d_pct"],
            "f8_sector_turnover_ratio_5d": f8_comp,
            "f9_price_volume_state": f9_comp,
            "f10_return_percentile": f10_all[sec_code]["return_percentile"],
            "f10_return_streak": f10_all[sec_code]["return_streak"],
            "f11_vol_adjusted_momentum": f11_comp,
        }

    event_components: dict[str, ComponentResult] = {}
    resonance_components: dict[tuple[str, str], ComponentResult] = {}
    for ev in snapshot.events_as_of:
        event_components[ev.event_id] = _compute_f12_event_heat_proximity(snapshot, ev)
        for sec_code in ev.impact_sectors:
            resonance_components[(ev.event_id, sec_code)] = _compute_f13_event_sector_resonance(
                snapshot, ev, sec_code, default_bench, con
            )

    macro_components = _compute_f14_macro(snapshot)
    return Stage3FormulaBundle(
        trade_date=snapshot.trade_date,
        as_of_utc=snapshot.as_of_utc,
        taxonomy_version=snapshot.taxonomy_version,
        contract_version=snapshot.contract_version,
        market_components=market_components,
        benchmark_summaries=bench_summaries,
        sector_components=sector_components,
        event_components=event_components,
        resonance_components=resonance_components,
        macro_components=macro_components,
        cross_section_meta=cs_meta,
    )
