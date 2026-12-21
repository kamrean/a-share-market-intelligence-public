"""V3 Stage 4 extended research formula engine (F14 macro activation + F15..F23 & S3 shadow ablation)."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from fractions import Fraction
import json
from pathlib import Path
from typing import Any, Callable, Iterator, Mapping, Sequence

from .models import Invalid, instant
from .v2_contracts import V2Contract, V2Taxonomy, load_v2_contract, load_v2_taxonomy
from .v2_formulas import ComponentResult, Stage3FormulaBundle, _fmt_dec, evaluate_all_formulas
from .v2_market_ingest import VALID_MARKET_SCOPES, decimal_to_str
from .v2_stage3_snapshot import DEFAULT_LOOKBACK_DAYS, Stage3InputSnapshot
from .v3_calendar import (
    TradingCalendar,
    load_v3_calendar,
    prev_trading_day,
    session_close_utc,
    session_open_utc,
    trading_days_window_ending,
)
from .v3_contracts import V3ExtensionContract, V3FormulaSpec, load_v3_extension_contract
from .v2_daily import current_thresholds_sha256
from .v3_evaluation import FrozenV3EvalInputs, freeze_inputs
from .v3_event_store import V3EventStore
from .v3_market_store import ALLOWED_DISCLOSURE_TAGS, ALLOWED_RECORD_KINDS, V3MarketStore
from .v3_transport import normalize_utc_key

_ZERO = Decimal("0")
_ONE = Decimal("1")
_HUNDRED = Decimal("100")
_QUANT_10 = Decimal("0.0000000001")

_BENCHMARK_SYMBOL = "000001.SH"
_VALUATION_EXTREME_HIGH = Fraction(9, 10)
_VALUATION_EXTREME_LOW = Fraction(1, 10)
_UPPER_SHADOW_RATIO_MIN = Fraction(1, 2)
_UPPER_SHADOW_AMPLITUDE_MIN = Fraction(3, 100)
_F19_DEFAULT_VOL_EXPANSION = Decimal("1.5")

# Mapped F16 macro series rules: polarity (+1 higher = easing, -1 higher = tightening) & comparable kind
_CN_RATE_SERIES = frozenset(
    {"CN_LPR_1Y", "CN_LPR_5Y", "CN_SHIBOR_ON", "CN_SHIBOR_1W", "CN_SHIBOR_3M", "CN_DR007", "CN_MLF_1Y"}
)
_CN_CREDIT_SERIES = frozenset({"CN_TSF_YOY", "CN_M2_YOY", "CN_SOC_FIN_YOY"})
_CN_DIRECT_TERM_SPREAD_SERIES = frozenset({"CN_TERM_SPREAD_10Y_2Y", "CN_TERM_SPREAD_10Y_1Y"})
_CN_LONG_YIELD_SERIES = ("CN_CGB_10Y", "CN_BOND_10Y")
_CN_SHORT_YIELD_SERIES = ("CN_CGB_2Y", "CN_CGB_1Y", "CN_BOND_2Y", "CN_BOND_1Y")
_OVERSEAS_TIGHTENING_HIGH_SERIES = frozenset({"CUUR0000SA0", "US_CPI_YOY", "US_UST_10Y"})
_OVERSEAS_TRACKED_ONLY_SERIES = frozenset({"CES0000000001"})
_SUPPORTED_F16_MODES = frozenset({"v3-identity", "v3-f19-vol-guard"})


@dataclass(frozen=True)
class V3FormulaComponent:
    """Deterministic calculation output for one V3 extension formula component."""

    component_id: str
    formula_id: int
    code: str
    tier: str
    status: str
    value: str | bool | None
    value_decimal: Decimal | None
    unit: str
    reason_code: str | None
    sample_count: int
    required_samples: int
    window_start: str | None
    window_end: str | None
    shadow_only_until_validated: bool
    cannot_double_count_with_f13: bool
    details: dict[str, Any]
    input_refs: tuple[dict[str, Any], ...]

    def to_dict(self) -> dict[str, Any]:
        """Serialize component deterministically for V3-S5 & shadow evaluation diagnostics."""
        return {
            "component_id": self.component_id,
            "formula_id": self.formula_id,
            "code": self.code,
            "tier": self.tier,
            "status": self.status,
            "value": self.value,
            "unit": self.unit,
            "reason_code": self.reason_code,
            "sample_count": self.sample_count,
            "required_samples": self.required_samples,
            "window_start": self.window_start,
            "window_end": self.window_end,
            "shadow_only_until_validated": self.shadow_only_until_validated,
            "cannot_double_count_with_f13": self.cannot_double_count_with_f13,
            "details": self.details,
            "input_refs": list(self.input_refs),
        }


@dataclass(frozen=True)
class V3FormulaBundle:
    """Complete bundle pairing frozen V2 F1..F14 results with V3 F15..F23 point-in-time results."""

    trade_date: str
    as_of_utc: str
    record_kind: str
    input_record_kind: str
    replay_tag: str
    taxonomy_version: str
    contract_version: str
    v3_contract_version: str
    v2_bundle: Stage3FormulaBundle
    f14_macro: dict[str, ComponentResult]
    f15_valuation: dict[str, V3FormulaComponent]
    f16_macro_regime: V3FormulaComponent
    f17_event_ar: dict[str, V3FormulaComponent]
    f18_event_car: dict[str, V3FormulaComponent]
    f19_tr_atr14: dict[str, V3FormulaComponent]
    f20_intraday_shadow: dict[str, V3FormulaComponent]
    f21_market_breadth: V3FormulaComponent
    f22_constituent_dispersion: dict[str, V3FormulaComponent]
    f23_flow_proxy: dict[str, V3FormulaComponent]
    provenance: dict[str, Any]


def _opt_dec(value: Any) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        dec = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    return dec if dec.is_finite() else None


def _pos_dec(value: Any) -> Decimal | None:
    dec = _opt_dec(value)
    return dec if dec is not None and dec > _ZERO else None


def _frac_to_dec(frac: Fraction) -> Decimal:
    return (Decimal(frac.numerator) / Decimal(frac.denominator)).quantize(_QUANT_10, rounding=ROUND_HALF_UP)


def _fmt_frac(frac: Fraction) -> str:
    txt = decimal_to_str(_frac_to_dec(frac).normalize())
    assert txt is not None
    return txt


def _make_v3_component(
    *,
    spec: V3FormulaSpec,
    component_id: str,
    status: str,
    unit: str,
    sample_count: int,
    value: str | bool | None = None,
    value_decimal: Decimal | None = None,
    reason_code: str | None = None,
    window_start: str | None = None,
    window_end: str | None = None,
    details: dict[str, Any] | None = None,
    input_refs: Sequence[dict[str, Any]] = (),
) -> V3FormulaComponent:
    return V3FormulaComponent(
        component_id=component_id,
        formula_id=spec.id,
        code=spec.code,
        tier=spec.tier,
        status=status,
        value=value,
        value_decimal=value_decimal,
        unit=unit,
        reason_code=reason_code,
        sample_count=sample_count,
        required_samples=spec.min_trading_days,
        window_start=window_start,
        window_end=window_end,
        shadow_only_until_validated=spec.shadow_only_until_validated,
        cannot_double_count_with_f13=spec.cannot_double_count_with_f13,
        details=dict(details or {}),
        input_refs=tuple(input_refs),
    )


def _missing_v3(
    *,
    spec: V3FormulaSpec,
    component_id: str,
    unit: str,
    sample_count: int,
    reason_code: str | None = None,
    window_start: str | None = None,
    window_end: str | None = None,
    details: dict[str, Any] | None = None,
    input_refs: Sequence[dict[str, Any]] = (),
) -> V3FormulaComponent:
    return _make_v3_component(
        spec=spec,
        component_id=component_id,
        status="missing",
        unit=unit,
        reason_code=reason_code or spec.missing_reason_code,
        sample_count=sample_count,
        window_start=window_start,
        window_end=window_end,
        details=details,
        input_refs=input_refs,
    )


def _snap_batch_ref(snap: Mapping[str, Any], domain: str = "core_daily") -> dict[str, Any]:
    dom_meta = (snap.get("domains") or {}).get(domain) or {}
    return {
        "trade_date": snap.get("trade_date"),
        "domain": domain,
        "batch_id": dom_meta.get("batch_id"),
        "origin_kind": dom_meta.get("origin_kind"),
        "source_id": dom_meta.get("source_id"),
        "received_at_utc": dom_meta.get("received_at_utc"),
    }


def _batch_row_ref(batch_row: Mapping[str, Any], domain: str) -> dict[str, Any]:
    return {
        "trade_date": batch_row["trade_date"],
        "domain": domain,
        "batch_id": batch_row["batch_id"],
        "origin_kind": batch_row["origin_kind"],
        "source_id": batch_row["source_id"],
        "received_at_utc": batch_row["received_at_utc"],
    }


def _dedup_refs(refs: Sequence[dict[str, Any]]) -> tuple[dict[str, Any], ...]:
    seen: set[str] = set()
    out: list[dict[str, Any]] = []
    for ref in refs:
        k = json.dumps(ref, sort_keys=True, ensure_ascii=False)
        if k not in seen:
            seen.add(k)
            out.append(ref)
    return tuple(out)


def _norm_macro_unit_value(value: Decimal, unit: str) -> tuple[Fraction, str] | None:
    """Normalize comparable rate/percentage units (pct/percent/% and bp/bps) into exact rationals."""
    cleaned = unit.strip()
    if not cleaned:
        return None
    low = cleaned.lower()
    if low in ("pct", "percent", "%"):
        return Fraction(value), "pct"
    if low in ("bp", "bps"):
        return Fraction(value) / 100, "pct"
    return Fraction(value), cleaned


@contextmanager
def _managed_market_ro(
    market_source: str | Path | V3MarketStore,
    *,
    taxonomy: V2Taxonomy,
    contract: V3ExtensionContract,
) -> Iterator[tuple[V3MarketStore, bool]]:
    """Open or reuse a read-only market store under a single DEFERRED transaction snapshot."""
    if isinstance(market_source, V3MarketStore):
        store = market_source
        own_tx = not store.db.in_transaction
        if own_tx:
            store.db.execute("BEGIN DEFERRED")
        try:
            yield store, False
        finally:
            if own_tx and store.db.in_transaction:
                store.db.execute("ROLLBACK")
        return

    with V3MarketStore.open_readonly(market_source, taxonomy=taxonomy, contract=contract) as store:
        own_tx = not store.db.in_transaction
        if own_tx:
            store.db.execute("BEGIN DEFERRED")
        try:
            yield store, True
        finally:
            if own_tx and store.db.in_transaction:
                store.db.execute("ROLLBACK")


class _SnapshotWindowReader:
    """Memoizing point-in-time snapshot reader within a single read transaction."""

    def __init__(
        self,
        *,
        m_store: V3MarketStore,
        cutoff_utc: str,
        record_kind: str,
        allow_backfill_replay: bool,
        frozen_lineage: Mapping[str, Any] | None = None,
    ) -> None:
        self.m_store = m_store
        self.cutoff_utc = cutoff_utc
        self.record_kind = record_kind
        self.allow_backfill_replay = allow_backfill_replay
        self._frozen_lineage = frozen_lineage
        self._cache: dict[str, dict[str, Any] | None] = {}
        self._batch_cache: dict[str, dict[str, Any]] = {}
        self._sector_rows_cache: dict[tuple[str, str], dict[str, Any]] = {}
        self._bench_rows_cache: dict[tuple[str, str], dict[str, Any]] = {}
        self.any_backfill_replay: bool = False

    def get(self, trade_date: str) -> dict[str, Any] | None:
        if trade_date not in self._cache:
            snap = self.m_store.load_market_snapshot_as_of(
                trade_date,
                self.cutoff_utc,
                record_kind=self.record_kind,
                allow_backfill_replay=self.allow_backfill_replay,
            )
            if snap is not None and snap.get("replay_tag") == "backfill_assisted_replay":
                self.any_backfill_replay = True
            if self._frozen_lineage is not None and trade_date in self._frozen_lineage:
                if snap is None:
                    raise Invalid(f"frozen_market_batch_lineage_mismatch:{trade_date}:missing_snapshot")
                expected_doms = {
                    str(dk): str((dv or {}).get("batch_id"))
                    for dk, dv in (self._frozen_lineage[trade_date] or {}).items()
                }
                actual_doms = {
                    str(dk): str((dv or {}).get("batch_id"))
                    for dk, dv in (snap.get("domains") or {}).items()
                }
                if actual_doms != expected_doms:
                    raise Invalid(f"frozen_market_batch_lineage_mismatch:{trade_date}")
            self._cache[trade_date] = snap
        return self._cache[trade_date]

    def get_batches(self, trade_date: str) -> dict[str, Any]:
        if trade_date not in self._batch_cache:
            by_domain, used_replay = self.m_store._select_visible_batch_per_domain(
                trade_date=trade_date,
                cutoff_utc=self.cutoff_utc,
                record_kind=self.record_kind,
                allow_backfill_replay=self.allow_backfill_replay,
            )
            if used_replay:
                self.any_backfill_replay = True
            self._batch_cache[trade_date] = by_domain
        return self._batch_cache[trade_date]

    def is_domain_globally_skipped(self, trade_date: str, dom: str) -> bool:
        by_domain = self.get_batches(trade_date)
        b = by_domain.get(dom)
        if b is None:
            return True
        core_b = by_domain.get("core_daily")
        if (
            dom in ("ohlc_extended", "valuation")
            and core_b is not None
            and core_b["origin_kind"] == "revision"
            and (b["received_at_utc"], b["created_at_utc"]) < (core_b["received_at_utc"], core_b["created_at_utc"])
        ):
            return True
        return False

    def sector_rows_for_batch(self, trade_date: str, dom: str) -> dict[str, Any]:
        if self.is_domain_globally_skipped(trade_date, dom):
            return {}
        b = self.get_batches(trade_date)[dom]
        bid = str(b["batch_id"])
        key = (bid, "sector")
        if key not in self._sector_rows_cache:
            rows = self.m_store.db.execute(
                "SELECT * FROM v3_sector_daily WHERE batch_id = ?",
                (bid,),
            ).fetchall()
            self._sector_rows_cache[key] = {str(r["sector_code"]): dict(r) for r in rows}
        return self._sector_rows_cache[key]

    def bench_rows_for_batch(self, trade_date: str, dom: str) -> dict[str, Any]:
        if self.is_domain_globally_skipped(trade_date, dom):
            return {}
        b = self.get_batches(trade_date)[dom]
        bid = str(b["batch_id"])
        key = (bid, "bench")
        if key not in self._bench_rows_cache:
            rows = self.m_store.db.execute(
                "SELECT * FROM v3_benchmark_daily WHERE batch_id = ?",
                (bid,),
            ).fetchall()
            self._bench_rows_cache[key] = {str(r["symbol"]): dict(r) for r in rows}
        return self._bench_rows_cache[key]

    def contributing_close_refs(
        self,
        trade_date: str,
        *,
        sector_code: str | None = None,
        bench_symbol: str | None = None,
    ) -> list[dict[str, Any]]:
        refs: list[dict[str, Any]] = []
        by_domain = self.get_batches(trade_date)
        core_b = by_domain.get("core_daily")
        ohlc_b = by_domain.get("ohlc_extended")
        val_b = by_domain.get("valuation")
        if sector_code is not None:
            core_s = self.sector_rows_for_batch(trade_date, "core_daily").get(sector_code)
            ohlc_s = self.sector_rows_for_batch(trade_date, "ohlc_extended").get(sector_code)
            val_s = self.sector_rows_for_batch(trade_date, "valuation").get(sector_code)
            if core_s is not None and _pos_dec(core_s.get("close")) is not None and core_b is not None:
                refs.append(_batch_row_ref(core_b, "core_daily"))
            elif ohlc_s is not None and _pos_dec(ohlc_s.get("close")) is not None and ohlc_b is not None:
                refs.append(_batch_row_ref(ohlc_b, "ohlc_extended"))
            elif val_s is not None and _pos_dec(val_s.get("close")) is not None and val_b is not None:
                refs.append(_batch_row_ref(val_b, "valuation"))
        if bench_symbol is not None:
            core_br = self.bench_rows_for_batch(trade_date, "core_daily").get(bench_symbol)
            ohlc_br = self.bench_rows_for_batch(trade_date, "ohlc_extended").get(bench_symbol)
            if core_br is not None and _pos_dec(core_br.get("close")) is not None and core_b is not None:
                refs.append(_batch_row_ref(core_b, "core_daily"))
            elif ohlc_br is not None and _pos_dec(ohlc_br.get("close")) is not None and ohlc_b is not None:
                refs.append(_batch_row_ref(ohlc_b, "ohlc_extended"))
        return refs

    def contributing_ohlc_refs(
        self,
        trade_date: str,
        *,
        entity_key: str,
        is_benchmark: bool,
    ) -> list[dict[str, Any]]:
        refs: list[dict[str, Any]] = []
        by_domain = self.get_batches(trade_date)
        core_b = by_domain.get("core_daily")
        ohlc_b = by_domain.get("ohlc_extended")
        if is_benchmark:
            core_r = self.bench_rows_for_batch(trade_date, "core_daily").get(entity_key)
            ohlc_r = self.bench_rows_for_batch(trade_date, "ohlc_extended").get(entity_key)
        else:
            core_r = self.sector_rows_for_batch(trade_date, "core_daily").get(entity_key)
            ohlc_r = self.sector_rows_for_batch(trade_date, "ohlc_extended").get(entity_key)
        used_core = False
        if core_r is not None and core_b is not None:
            refs.append(_batch_row_ref(core_b, "core_daily"))
            used_core = True
        if ohlc_r is not None and ohlc_b is not None:
            core_ohlc_valid = _consistent_ohlc(core_r) is not None if core_r is not None else False
            core_older_skip = (
                core_b is not None
                and (ohlc_b["received_at_utc"], ohlc_b["created_at_utc"]) < (core_b["received_at_utc"], core_b["created_at_utc"])
                and core_ohlc_valid
            )
            if not core_older_skip:
                refs.append(_batch_row_ref(ohlc_b, "ohlc_extended"))
        if (
            not is_benchmark
            and (core_r is None or _pos_dec(core_r.get("close")) is None)
            and (ohlc_r is None or _pos_dec(ohlc_r.get("close")) is None)
        ):
            val_r = self.sector_rows_for_batch(trade_date, "valuation").get(entity_key)
            val_b = by_domain.get("valuation")
            if val_r is not None and val_b is not None and not self.is_domain_globally_skipped(trade_date, "valuation"):
                refs.append(_batch_row_ref(val_b, "valuation"))
        return refs

    def loaded_domains_lineage(self) -> dict[str, Any]:
        return {
            d: snap.get("domains", {})
            for d, snap in sorted(self._cache.items())
            if snap is not None
        }


def _consistent_ohlc(row: Mapping[str, Any]) -> tuple[Decimal, Decimal, Decimal, Decimal] | None:
    if str(row.get("ohlc_status")) != "obtained":
        return None
    o = _pos_dec(row.get("open"))
    h = _pos_dec(row.get("high"))
    l = _pos_dec(row.get("low"))
    c = _pos_dec(row.get("close"))
    if o is None or h is None or l is None or c is None:
        return None
    if l > min(o, c) or h < max(o, c) or h < l:
        return None
    return o, h, l, c


def _sector_row_from_snap(snap: Mapping[str, Any] | None, sector_code: str) -> Mapping[str, Any] | None:
    if snap is None:
        return None
    for row in snap.get("sectors", ()):
        if str(row.get("sector_code")) == sector_code:
            return row
    return None


def _bench_row_from_snap(snap: Mapping[str, Any] | None, symbol: str = _BENCHMARK_SYMBOL) -> Mapping[str, Any] | None:
    if snap is None:
        return None
    for row in snap.get("benchmarks", ()):
        if str(row.get("symbol")) == symbol:
            return row
    return None


def _tie_avg_percentile(values: Sequence[Decimal], current: Decimal) -> Fraction:
    n = len(values)
    less = sum(1 for v in values if v < current)
    equal = sum(1 for v in values if v == current)
    return Fraction(2 * less + equal, 2 * n)


def _compute_f15_valuation(
    *,
    spec: V3FormulaSpec,
    trade_date: str,
    cutoff_utc: str,
    calendar: TradingCalendar,
    taxonomy: V2Taxonomy,
    v3_contract: V3ExtensionContract,
    reader: _SnapshotWindowReader,
) -> dict[str, V3FormulaComponent]:
    min_days = spec.min_trading_days
    floor_date = str(v3_contract.data_sources["taxonomy_history_effective_from"])
    eligible_days = [d for d in sorted(calendar.trading_days) if floor_date <= d <= trade_date]
    out: dict[str, V3FormulaComponent] = {}

    if len(eligible_days) < min_days:
        for sec in taxonomy.sectors:
            out[sec.sector_code] = _missing_v3(
                spec=spec,
                component_id=f"sector:{sec.sector_code}:f15",
                unit="percentile",
                sample_count=len(eligible_days),
                details={"reason_detail": "calendar_below_min_trading_days"},
            )
        return out

    candidate_cnt_row = reader.m_store.db.execute(
        """
        SELECT COUNT(DISTINCT trade_date) AS cnt
        FROM v3_market_batches
        WHERE record_kind = ?
          AND domain IN ('core_daily', 'valuation')
          AND status = 'ACCEPTED'
          AND trade_date >= ?
          AND trade_date <= ?
          AND (received_at_utc <= ? OR (? = 1 AND origin_kind = 'historical_backfill'))
        """,
        (
            reader.record_kind,
            eligible_days[0],
            trade_date,
            cutoff_utc,
            1 if reader.allow_backfill_replay else 0,
        ),
    ).fetchone()
    db_days = int(candidate_cnt_row["cnt"]) if candidate_cnt_row is not None else 0
    if db_days < min_days:
        for sec in taxonomy.sectors:
            out[sec.sector_code] = _missing_v3(
                spec=spec,
                component_id=f"sector:{sec.sector_code}:f15",
                unit="percentile",
                sample_count=db_days,
                details={"reason_detail": "db_valuation_days_below_720"},
            )
        return out

    def _coherent_pe_pb(row: Mapping[str, Any] | None) -> tuple[Decimal, Decimal] | None:
        if row is None or str(row.get("valuation_status")) != "obtained":
            return None
        pe = _pos_dec(row.get("pe_ttm"))
        pb = _pos_dec(row.get("pb"))
        if pe is None or pb is None:
            return None
        return pe, pb

    snap_td = reader.get(trade_date)
    paired_pe: dict[str, list[Decimal]] = {s.sector_code: [] for s in taxonomy.sectors}
    paired_pb: dict[str, list[Decimal]] = {s.sector_code: [] for s in taxonomy.sectors}
    day_refs: dict[str, list[dict[str, Any]]] = {s.sector_code: [] for s in taxonomy.sectors}
    valid_dates: dict[str, list[str]] = {s.sector_code: [] for s in taxonomy.sectors}
    cur_pe: dict[str, Decimal | None] = {s.sector_code: None for s in taxonomy.sectors}
    cur_pb: dict[str, Decimal | None] = {s.sector_code: None for s in taxonomy.sectors}

    for d in eligible_days:
        snap = snap_td if d == trade_date else reader.get(d)
        if snap is None:
            continue
        by_domain = reader.get_batches(d)
        core_b = by_domain.get("core_daily")
        val_b = by_domain.get("valuation")
        core_tax_ok = core_b is not None and str(core_b["taxonomy_version"]) == taxonomy.taxonomy_version
        val_tax_ok = (
            val_b is not None
            and not reader.is_domain_globally_skipped(d, "valuation")
            and str(val_b["taxonomy_version"]) == taxonomy.taxonomy_version
        )
        core_rows = reader.sector_rows_for_batch(d, "core_daily") if core_tax_ok else {}
        val_rows = reader.sector_rows_for_batch(d, "valuation") if val_tax_ok else {}

        for sec in taxonomy.sectors:
            sc = sec.sector_code
            c_row = core_rows.get(sc)
            v_row = val_rows.get(sc)
            core_has_any = c_row is not None and (_opt_dec(c_row.get("pe_ttm")) is not None or _opt_dec(c_row.get("pb")) is not None)
            val_older_than_core = (
                core_b is not None
                and val_b is not None
                and (val_b["received_at_utc"], val_b["created_at_utc"]) < (core_b["received_at_utc"], core_b["created_at_utc"])
                and core_has_any
            )

            chosen_pair: tuple[Decimal, Decimal] | None = None
            chosen_ref: dict[str, Any] | None = None
            if v_row is not None and not val_older_than_core:
                v_has_any = _opt_dec(v_row.get("pe_ttm")) is not None or _opt_dec(v_row.get("pb")) is not None
                v_pair = _coherent_pe_pb(v_row)
                if v_pair is not None:
                    chosen_pair = v_pair
                    assert val_b is not None
                    chosen_ref = _batch_row_ref(val_b, "valuation")
                elif not v_has_any:
                    c_pair = _coherent_pe_pb(c_row)
                    if c_pair is not None:
                        chosen_pair = c_pair
                        assert core_b is not None
                        chosen_ref = _batch_row_ref(core_b, "core_daily")
            else:
                c_pair = _coherent_pe_pb(c_row)
                if c_pair is not None:
                    chosen_pair = c_pair
                    assert core_b is not None
                    chosen_ref = _batch_row_ref(core_b, "core_daily")

            if chosen_pair is None or chosen_ref is None:
                continue
            pe, pb = chosen_pair
            paired_pe[sc].append(pe)
            paired_pb[sc].append(pb)
            valid_dates[sc].append(d)
            day_refs[sc].append(chosen_ref)
            if d == trade_date:
                cur_pe[sc] = pe
                cur_pb[sc] = pb

    for sec in taxonomy.sectors:
        sc = sec.sector_code
        n = len(paired_pe[sc])
        c_pe = cur_pe[sc]
        c_pb = cur_pb[sc]
        if c_pe is None or c_pb is None or n < min_days:
            out[sc] = _missing_v3(
                spec=spec,
                component_id=f"sector:{sc}:f15",
                unit="percentile",
                sample_count=n,
                window_start=valid_dates[sc][0] if valid_dates[sc] else None,
                window_end=valid_dates[sc][-1] if valid_dates[sc] else None,
                details={
                    "has_current_valuation": (c_pe is not None and c_pb is not None),
                    "taxonomy_version": taxonomy.taxonomy_version,
                },
                input_refs=_dedup_refs(day_refs[sc]),
            )
            continue

        pe_pct = _tie_avg_percentile(paired_pe[sc], c_pe)
        pb_pct = _tie_avg_percentile(paired_pb[sc], c_pb)
        risk_flag: str | None = None
        if pe_pct >= _VALUATION_EXTREME_HIGH or pb_pct >= _VALUATION_EXTREME_HIGH:
            risk_flag = "valuation_extreme_high"
        elif pe_pct <= _VALUATION_EXTREME_LOW and pb_pct <= _VALUATION_EXTREME_LOW:
            risk_flag = "valuation_extreme_low"

        out[sc] = _make_v3_component(
            spec=spec,
            component_id=f"sector:{sc}:f15",
            status="ok",
            value=_fmt_frac(pe_pct),
            value_decimal=_frac_to_dec(pe_pct),
            unit="percentile",
            sample_count=n,
            window_start=valid_dates[sc][0],
            window_end=valid_dates[sc][-1],
            details={
                "pe_ttm": decimal_to_str(c_pe),
                "pb": decimal_to_str(c_pb),
                "pe_percentile": _fmt_frac(pe_pct),
                "pb_percentile": _fmt_frac(pb_pct),
                "risk_flag": risk_flag,
                "cannot_change_signal_tier": True,
                "taxonomy_version": taxonomy.taxonomy_version,
            },
            input_refs=_dedup_refs(day_refs[sc]),
        )
    return out


def _compute_f16_macro_regime(
    *,
    spec: V3FormulaSpec,
    snapshot: Stage3InputSnapshot,
    f14_macro: Mapping[str, ComponentResult],
) -> V3FormulaComponent:
    cutoff_dt = instant(snapshot.as_of_utc)
    sub_signals: dict[str, dict[str, Any]] = {}
    refs: list[dict[str, Any]] = []
    net_score = 0

    series_by_id = {m.series_id: m for m in snapshot.macro_series}

    for sid, comp in sorted(f14_macro.items()):
        if sid == "__default__" or comp.status != "ok" or comp.value_decimal is None:
            continue
        series_obj = series_by_id.get(sid)
        if series_obj is None:
            continue
        visible = [obs for obs in series_obj.observations if instant(obs.released_at_utc) <= cutoff_dt]
        by_period: dict[str, tuple[Fraction, str, str, str]] = {}
        conflicted_periods: set[str] = set()
        for obs in visible:
            norm = _norm_macro_unit_value(obs.value, obs.unit)
            if norm is None:
                continue
            n_val, u_grp = norm
            rel_u = normalize_utc_key(obs.released_at_utc)
            prev_p = by_period.get(obs.period)
            if prev_p is None:
                by_period[obs.period] = (n_val, u_grp, rel_u, obs.unit)
            else:
                if rel_u > prev_p[2]:
                    by_period[obs.period] = (n_val, u_grp, rel_u, obs.unit)
                elif rel_u == prev_p[2] and (u_grp != prev_p[1] or n_val != prev_p[0]):
                    conflicted_periods.add(obs.period)

        ordered_p = [
            (p, *by_period[p])
            for p in sorted(by_period)
            if p not in conflicted_periods
        ]
        if len(ordered_p) < 2:
            continue
        p0, v0, g0, _, u0 = ordered_p[-2]
        p1, v1, g1, _, u1 = ordered_p[-1]
        if p0 >= p1 or g0 != g1:
            continue

        delta = v1 - v0
        score = 0
        group = ""
        if sid in _CN_RATE_SERIES:
            group = "cn_liquidity_rate"
            score = 1 if delta < 0 else (-1 if delta > 0 else 0)
        elif sid in _CN_CREDIT_SERIES:
            group = "cn_credit_growth"
            score = 1 if delta > 0 else (-1 if delta < 0 else 0)
        elif sid in _CN_DIRECT_TERM_SPREAD_SERIES:
            group = "cn_term_spread"
            score = 1 if delta > 0 else (-1 if delta < 0 else 0)
        elif sid in _OVERSEAS_TIGHTENING_HIGH_SERIES:
            group = "overseas_inflation_yield"
            score = -1 if delta > 0 else (1 if delta < 0 else 0)
        elif sid in _OVERSEAS_TRACKED_ONLY_SERIES:
            group = "overseas_labor_context"
            score = 0
        else:
            continue

        net_score += score
        sub_signals[sid] = {
            "group": group,
            "unit": g1,
            "prev_unit_raw": u0,
            "curr_unit_raw": u1,
            "prev_period": p0,
            "curr_period": p1,
            "delta": _fmt_frac(delta),
            "regime_vote": score,
        }
        refs.extend(comp.input_refs)

    # Derived CN term spread when both long and short yield curves exist on >=2 distinct comparable periods
    if not any(v["group"] == "cn_term_spread" for v in sub_signals.values()):
        long_m = next((series_by_id[s] for s in _CN_LONG_YIELD_SERIES if s in series_by_id), None)
        short_m = next((series_by_id[s] for s in _CN_SHORT_YIELD_SERIES if s in series_by_id), None)
        if long_m is not None and short_m is not None:
            def _by_period_norm(m_obj: Any) -> dict[str, tuple[Fraction, str]]:
                p_map: dict[str, tuple[Fraction, str, str]] = {}
                bad_p: set[str] = set()
                for o in m_obj.observations:
                    if instant(o.released_at_utc) > cutoff_dt:
                        continue
                    nv = _norm_macro_unit_value(o.value, o.unit)
                    if nv is None:
                        continue
                    ru = normalize_utc_key(o.released_at_utc)
                    prev_e = p_map.get(o.period)
                    if prev_e is None or ru > prev_e[2]:
                        p_map[o.period] = (nv[0], nv[1], ru)
                    elif ru == prev_e[2] and (nv[1] != prev_e[1] or nv[0] != prev_e[0]):
                        bad_p.add(o.period)
                return {p: (v[0], v[1]) for p, v in p_map.items() if p not in bad_p}

            l_vis = _by_period_norm(long_m)
            s_vis = _by_period_norm(short_m)
            spread_pts: list[tuple[str, Fraction, str]] = []
            for p in sorted(set(l_vis) & set(s_vis)):
                lv, lg = l_vis[p]
                sv, sg = s_vis[p]
                if lg == sg:
                    spread_pts.append((p, lv - sv, lg))
            if len(spread_pts) >= 2:
                p0, sp0, ug0 = spread_pts[-2]
                p1, sp1, ug1 = spread_pts[-1]
                if p0 < p1 and ug0 == ug1:
                    sp_delta = sp1 - sp0
                    sp_vote = 1 if sp_delta > 0 else (-1 if sp_delta < 0 else 0)
                    net_score += sp_vote
                    sub_signals[f"{long_m.series_id}_MINUS_{short_m.series_id}"] = {
                        "group": "cn_term_spread",
                        "unit": ug1,
                        "prev_period": p0,
                        "curr_period": p1,
                        "prev_spread": _fmt_frac(sp0),
                        "curr_spread": _fmt_frac(sp1),
                        "delta": _fmt_frac(sp_delta),
                        "regime_vote": sp_vote,
                    }
                    refs.append({"kind": "macro_series", "series_id": long_m.series_id, "period": p1})
                    refs.append({"kind": "macro_series", "series_id": short_m.series_id, "period": p1})

    if not sub_signals:
        return _missing_v3(
            spec=spec,
            component_id="macro:f16_regime",
            unit="regime",
            sample_count=0,
            details={"cannot_trigger_trade_signal": True},
        )

    regime = "easing" if net_score > 0 else ("tightening" if net_score < 0 else "neutral")
    return _make_v3_component(
        spec=spec,
        component_id="macro:f16_regime",
        status="ok",
        value=regime,
        value_decimal=Decimal(net_score),
        unit="regime",
        sample_count=len(sub_signals),
        window_start=min(v["prev_period"] for v in sub_signals.values()),
        window_end=max(v["curr_period"] for v in sub_signals.values()),
        details={
            "regime": regime,
            "net_score": net_score,
            "sub_signals": sub_signals,
            "cannot_trigger_trade_signal": True,
        },
        input_refs=_dedup_refs(refs),
    )


def _compute_f17_f18_event_study(
    *,
    spec17: V3FormulaSpec,
    spec18: V3FormulaSpec,
    trade_date: str,
    cutoff_utc: str,
    snapshot: Stage3InputSnapshot,
    calendar: TradingCalendar,
    reader: _SnapshotWindowReader,
) -> tuple[dict[str, V3FormulaComponent], dict[str, V3FormulaComponent]]:
    ar_out: dict[str, V3FormulaComponent] = {}
    car_out: dict[str, V3FormulaComponent] = {}
    cal_days = sorted(d for d in calendar.trading_days if d <= trade_date)

    for ev in snapshot.events_as_of:
        if (
            ev.effective_status != "confirmed"
            or ev.historical_state_unverifiable
            or ev.effective_conflict
            or not ev.confirmed_at_utc
        ):
            continue
        anchor_utc = normalize_utc_key(ev.confirmed_at_utc)
        post_days = [
            d
            for d in cal_days
            if session_open_utc(d) > anchor_utc and session_close_utc(d) <= cutoff_utc
        ]
        for sc in sorted(set(ev.impact_sectors)):
            cid_17 = f"event_study:{ev.event_id}:{sc}:f17"
            cid_18 = f"event_study:{ev.event_id}:{sc}:f18"
            common_meta = {
                "event_id": ev.event_id,
                "sector_code": sc,
                "confirmed_anchor_utc": anchor_utc,
                "attribution_only": True,
                "cannot_upgrade_tier": True,
                "separated_from_f13": True,
            }
            if not post_days:
                ar_out[f"{ev.event_id}:{sc}"] = _missing_v3(
                    spec=spec17,
                    component_id=cid_17,
                    unit="ratio",
                    sample_count=0,
                    details={**common_meta, "ar_by_day": {}},
                )
                car_out[f"{ev.event_id}:{sc}"] = _missing_v3(
                    spec=spec18,
                    component_id=cid_18,
                    unit="ratio",
                    sample_count=0,
                    details={**common_meta, "car_3": None, "car_5": None, "car_5_status": "pending"},
                )
                continue

            d1 = post_days[0]
            try:
                d0 = prev_trading_day(calendar, d1)
            except Invalid:
                d0 = ""

            if not d0:
                ar_out[f"{ev.event_id}:{sc}"] = _missing_v3(
                    spec=spec17,
                    component_id=cid_17,
                    unit="ratio",
                    sample_count=0,
                    details={**common_meta, "reason_detail": "missing_pre_anchor_calendar_day"},
                )
                car_out[f"{ev.event_id}:{sc}"] = _missing_v3(
                    spec=spec18,
                    component_id=cid_18,
                    unit="ratio",
                    sample_count=0,
                    details={**common_meta, "car_3": None, "car_5": None, "car_5_status": "pending"},
                )
                continue

            # Collect consecutive valid closes starting strictly at [d0, d1, ...] up to max 6 points (5 post days)
            window_days = [d0, *post_days[:5]]
            valid_closes: list[tuple[str, Decimal, Decimal, list[dict[str, Any]]]] = []
            for d in window_days:
                snap = reader.get(d)
                srow = _sector_row_from_snap(snap, sc)
                brow = _bench_row_from_snap(snap, _BENCHMARK_SYMBOL)
                if srow is None or brow is None or not srow.get("is_valid_for_coverage"):
                    break
                s_c = _pos_dec(srow.get("close"))
                b_c = _pos_dec(brow.get("close"))
                if s_c is None or b_c is None:
                    break
                day_c_refs = reader.contributing_close_refs(
                    d,
                    sector_code=sc,
                    bench_symbol=_BENCHMARK_SYMBOL,
                )
                valid_closes.append((d, s_c, b_c, day_c_refs))

            # Must retain d0 baseline and at least d1 consecutive close
            if len(valid_closes) < 2:
                flat_refs = _dedup_refs([r for item in valid_closes for r in item[3]])
                ar_out[f"{ev.event_id}:{sc}"] = _missing_v3(
                    spec=spec17,
                    component_id=cid_17,
                    unit="ratio",
                    sample_count=len(valid_closes),
                    details={**common_meta, "ar_by_day": {}},
                    input_refs=flat_refs,
                )
                car_out[f"{ev.event_id}:{sc}"] = _missing_v3(
                    spec=spec18,
                    component_id=cid_18,
                    unit="ratio",
                    sample_count=len(valid_closes),
                    details={**common_meta, "car_3": None, "car_5": None, "car_5_status": "pending"},
                    input_refs=flat_refs,
                )
                continue

            ar_list: list[tuple[str, Fraction]] = []
            for idx in range(1, len(valid_closes)):
                d_cur, s_cur, b_cur, _ = valid_closes[idx]
                _, s_pre, b_pre, _ = valid_closes[idx - 1]
                sec_r = Fraction(s_cur) / Fraction(s_pre) - 1
                bench_r = Fraction(b_cur) / Fraction(b_pre) - 1
                ar_list.append((d_cur, sec_r - bench_r))

            ar_1 = ar_list[0][1]
            refs = _dedup_refs([r for item in valid_closes for r in item[3]])
            ar_out[f"{ev.event_id}:{sc}"] = _make_v3_component(
                spec=spec17,
                component_id=cid_17,
                status="ok",
                value=_fmt_frac(ar_1),
                value_decimal=_frac_to_dec(ar_1),
                unit="ratio",
                sample_count=len(valid_closes),
                window_start=valid_closes[0][0],
                window_end=valid_closes[-1][0],
                details={
                    **common_meta,
                    "ar_1": _fmt_frac(ar_1),
                    "ar_by_day": {d_k: _fmt_frac(v) for d_k, v in ar_list},
                },
                input_refs=refs,
            )

            if len(ar_list) < 3:
                car_out[f"{ev.event_id}:{sc}"] = _missing_v3(
                    spec=spec18,
                    component_id=cid_18,
                    unit="ratio",
                    sample_count=len(valid_closes),
                    window_start=valid_closes[0][0],
                    window_end=valid_closes[-1][0],
                    details={**common_meta, "car_3": None, "car_5": None, "car_5_status": "pending"},
                    input_refs=refs,
                )
            else:
                car_3 = ar_list[0][1] + ar_list[1][1] + ar_list[2][1]
                has_5 = len(ar_list) >= 5
                car_5 = sum((x[1] for x in ar_list[:5]), Fraction(0)) if has_5 else None
                car_out[f"{ev.event_id}:{sc}"] = _make_v3_component(
                    spec=spec18,
                    component_id=cid_18,
                    status="ok",
                    value=_fmt_frac(car_3),
                    value_decimal=_frac_to_dec(car_3),
                    unit="ratio",
                    sample_count=len(valid_closes),
                    window_start=valid_closes[0][0],
                    window_end=valid_closes[-1][0],
                    details={
                        **common_meta,
                        "car_3": _fmt_frac(car_3),
                        "car_5": _fmt_frac(car_5) if car_5 is not None else None,
                        "car_5_status": "ok" if has_5 else "pending",
                    },
                    input_refs=refs,
                )
    return ar_out, car_out


def _compute_single_tr_atr14(
    *,
    spec: V3FormulaSpec,
    entity_key: str,
    is_benchmark: bool,
    component_id: str,
    window_15: tuple[str, ...] | None,
    row_getter: Callable[[Mapping[str, Any] | None], Mapping[str, Any] | None],
    reader: _SnapshotWindowReader,
    v2_f5_ref: dict[str, Any],
) -> V3FormulaComponent:
    if window_15 is None:
        return _missing_v3(
            spec=spec,
            component_id=component_id,
            unit="ratio",
            sample_count=0,
            details={"entity": entity_key, "fallback_formula": "F5", "v2_f5_reference": v2_f5_ref},
        )

    tr_vals: list[Fraction] = []
    refs: list[dict[str, Any]] = []
    for d in window_15:
        snap = reader.get(d)
        row = row_getter(snap)
        if row is None:
            break
        ohlc = _consistent_ohlc(row)
        prev_c = _pos_dec(row.get("prev_close"))
        if ohlc is None or prev_c is None:
            break
        _, h, l, _ = ohlc
        tr_f = max(Fraction(h - l), abs(Fraction(h - prev_c)), abs(Fraction(l - prev_c)))
        tr_vals.append(tr_f)
        refs.extend(reader.contributing_ohlc_refs(d, entity_key=entity_key, is_benchmark=is_benchmark))

    if len(tr_vals) < spec.min_trading_days:
        return _missing_v3(
            spec=spec,
            component_id=component_id,
            unit="ratio",
            sample_count=len(tr_vals),
            window_start=window_15[0],
            window_end=window_15[-1],
            details={"entity": entity_key, "fallback_formula": "F5", "v2_f5_reference": v2_f5_ref},
            input_refs=_dedup_refs(refs),
        )

    atr14 = sum(tr_vals[:14], Fraction(0)) / 14
    cur_tr = tr_vals[14]
    if atr14 <= 0:
        return _missing_v3(
            spec=spec,
            component_id=component_id,
            unit="ratio",
            sample_count=len(tr_vals),
            window_start=window_15[0],
            window_end=window_15[-1],
            details={"entity": entity_key, "fallback_formula": "F5", "v2_f5_reference": v2_f5_ref, "reason_detail": "zero_atr14"},
            input_refs=_dedup_refs(refs),
        )

    ratio = cur_tr / atr14
    return _make_v3_component(
        spec=spec,
        component_id=component_id,
        status="ok",
        value=_fmt_frac(ratio),
        value_decimal=_frac_to_dec(ratio),
        unit="ratio",
        sample_count=len(tr_vals),
        window_start=window_15[0],
        window_end=window_15[-1],
        details={
            "entity": entity_key,
            "current_tr": _fmt_frac(cur_tr),
            "atr14": _fmt_frac(atr14),
            "tr_to_atr14": _fmt_frac(ratio),
            "fallback_formula": "F5",
            "v2_f5_reference": v2_f5_ref,
        },
        input_refs=_dedup_refs(refs),
    )


def _compute_f19_all(
    *,
    spec: V3FormulaSpec,
    trade_date: str,
    calendar: TradingCalendar,
    taxonomy: V2Taxonomy,
    v2_bundle: Stage3FormulaBundle,
    reader: _SnapshotWindowReader,
) -> dict[str, V3FormulaComponent]:
    try:
        window_15 = trading_days_window_ending(calendar, trade_date, spec.min_trading_days)
    except Invalid:
        window_15 = None

    f5_dict = {k: v.to_dict() for k, v in v2_bundle.market_components.items() if v.formula_id == 5}
    out: dict[str, V3FormulaComponent] = {}
    out[_BENCHMARK_SYMBOL] = _compute_single_tr_atr14(
        spec=spec,
        entity_key=_BENCHMARK_SYMBOL,
        is_benchmark=True,
        component_id=f"bench:{_BENCHMARK_SYMBOL}:f19",
        window_15=window_15,
        row_getter=lambda s: _bench_row_from_snap(s, _BENCHMARK_SYMBOL),
        reader=reader,
        v2_f5_ref=f5_dict,
    )
    for sec in taxonomy.sectors:
        sc = sec.sector_code
        out[sc] = _compute_single_tr_atr14(
            spec=spec,
            entity_key=sc,
            is_benchmark=False,
            component_id=f"sector:{sc}:f19",
            window_15=window_15,
            row_getter=lambda s, code=sc: _sector_row_from_snap(s, code),
            reader=reader,
            v2_f5_ref=f5_dict,
        )
    return out


def _compute_f20_single(
    *,
    spec: V3FormulaSpec,
    entity_key: str,
    is_benchmark: bool,
    component_id: str,
    trade_date: str,
    snap_td: Mapping[str, Any] | None,
    row: Mapping[str, Any] | None,
    is_volume_surge: bool,
    reader: _SnapshotWindowReader,
    extra_refs: Sequence[dict[str, Any]] = (),
) -> V3FormulaComponent:
    if snap_td is None or row is None:
        return _missing_v3(spec=spec, component_id=component_id, unit="ratio", sample_count=0, input_refs=_dedup_refs(extra_refs))
    ohlc = _consistent_ohlc(row)
    td_refs = _dedup_refs(reader.contributing_ohlc_refs(trade_date, entity_key=entity_key, is_benchmark=is_benchmark) + list(extra_refs))
    if ohlc is None:
        return _missing_v3(
            spec=spec,
            component_id=component_id,
            unit="ratio",
            sample_count=0,
            window_start=trade_date,
            window_end=trade_date,
            input_refs=td_refs,
        )
    o, h, l, c = ohlc
    amplitude = Fraction(h - l) / Fraction(o)
    upper_shadow = Fraction(0) if h == l else Fraction(h - max(o, c)) / Fraction(h - l)
    trap_flag = (
        is_volume_surge
        and upper_shadow >= _UPPER_SHADOW_RATIO_MIN
        and amplitude >= _UPPER_SHADOW_AMPLITUDE_MIN
    )
    return _make_v3_component(
        spec=spec,
        component_id=component_id,
        status="ok",
        value=_fmt_frac(upper_shadow),
        value_decimal=_frac_to_dec(upper_shadow),
        unit="ratio",
        sample_count=1,
        window_start=trade_date,
        window_end=trade_date,
        details={
            "entity": entity_key,
            "intraday_amplitude": _fmt_frac(amplitude),
            "upper_shadow_ratio": _fmt_frac(upper_shadow),
            "is_volume_surge": is_volume_surge,
            "distribution_trap_warning": trap_flag,
        },
        input_refs=td_refs,
    )


def _compute_f20_all(
    *,
    spec: V3FormulaSpec,
    trade_date: str,
    taxonomy: V2Taxonomy,
    v2_bundle: Stage3FormulaBundle,
    v2_contract: V2Contract,
    reader: _SnapshotWindowReader,
) -> dict[str, V3FormulaComponent]:
    snap_td = reader.get(trade_date)
    surge_ratio = Decimal(str(v2_contract.thresholds["volume_surge_ratio"]))
    out: dict[str, V3FormulaComponent] = {}
    out[_BENCHMARK_SYMBOL] = _compute_f20_single(
        spec=spec,
        entity_key=_BENCHMARK_SYMBOL,
        is_benchmark=True,
        component_id=f"bench:{_BENCHMARK_SYMBOL}:f20",
        trade_date=trade_date,
        snap_td=snap_td,
        row=_bench_row_from_snap(snap_td, _BENCHMARK_SYMBOL),
        is_volume_surge=False,
        reader=reader,
    )
    for sec in taxonomy.sectors:
        sc = sec.sector_code
        f8 = (v2_bundle.sector_components.get(sc) or {}).get("f8_sector_turnover_ratio_5d")
        is_surge = bool(f8 is not None and f8.value_decimal is not None and f8.value_decimal >= surge_ratio)
        f8_refs = tuple(f8.input_refs) if f8 is not None else ()
        out[sc] = _compute_f20_single(
            spec=spec,
            entity_key=sc,
            is_benchmark=False,
            component_id=f"sector:{sc}:f20",
            trade_date=trade_date,
            snap_td=snap_td,
            row=_sector_row_from_snap(snap_td, sc),
            is_volume_surge=is_surge,
            reader=reader,
            extra_refs=f8_refs,
        )
    return out


def _compute_f21_breadth(
    *,
    spec: V3FormulaSpec,
    trade_date: str,
    taxonomy: V2Taxonomy,
    reader: _SnapshotWindowReader,
) -> V3FormulaComponent:
    snap_td = reader.get(trade_date)
    expected = len(taxonomy.sectors)
    if snap_td is None:
        return _missing_v3(spec=spec, component_id="market:f21_breadth", unit="ratio", sample_count=0)

    ref = _snap_batch_ref(snap_td, "core_daily")
    msum = snap_td.get("market_summary") or {}
    mscope = str(msum.get("market_scope") or "").strip()
    total_turnover = (
        _pos_dec(msum.get("total_turnover_cny"))
        if (str(msum.get("turnover_status")) == "obtained" and mscope in VALID_MARKET_SCOPES)
        else None
    )
    sec_rows = {str(r.get("sector_code")): r for r in snap_td.get("sectors", ())}

    up_cnt = 0
    down_cnt = 0
    flat_cnt = 0
    valid_cnt = 0
    turnovers: list[Decimal] = []

    for sec in taxonomy.sectors:
        r = sec_rows.get(sec.sector_code)
        if r is None or not r.get("is_valid_for_coverage"):
            continue
        pct = _opt_dec(r.get("pct_change"))
        if pct is None:
            close_d = _pos_dec(r.get("close"))
            prev_d = _pos_dec(r.get("prev_close"))
            if close_d is not None and prev_d is not None:
                pct = ((close_d / prev_d) - _ONE) * _HUNDRED
        turn = _opt_dec(r.get("turnover_cny"))
        if pct is None or turn is None or turn < _ZERO:
            continue
        valid_cnt += 1
        turnovers.append(turn)
        if pct > _ZERO:
            up_cnt += 1
        elif pct < _ZERO:
            down_cnt += 1
        else:
            flat_cnt += 1

    if valid_cnt < expected or total_turnover is None:
        return _missing_v3(
            spec=spec,
            component_id="market:f21_breadth",
            unit="ratio",
            sample_count=valid_cnt,
            window_start=trade_date,
            window_end=trade_date,
            details={"expected_sector_count": expected, "valid_sector_count": valid_cnt, "has_total_turnover": total_turnover is not None},
            input_refs=(ref,),
        )

    up_ratio = Fraction(up_cnt, expected)
    top5_sum = sum(sorted(turnovers, reverse=True)[:5], _ZERO)
    top5_conc = Fraction(top5_sum) / Fraction(total_turnover)
    return _make_v3_component(
        spec=spec,
        component_id="market:f21_breadth",
        status="ok",
        value=_fmt_frac(up_ratio),
        value_decimal=_frac_to_dec(up_ratio),
        unit="ratio",
        sample_count=expected,
        window_start=trade_date,
        window_end=trade_date,
        details={
            "up_count": up_cnt,
            "down_count": down_cnt,
            "flat_count": flat_cnt,
            "advancing_ratio": _fmt_frac(up_ratio),
            "top5_turnover_concentration": _fmt_frac(top5_conc),
            "total_turnover_cny": decimal_to_str(total_turnover),
        },
        input_refs=(ref,),
    )


def _linear_percentile_fraction(sorted_vals: Sequence[Fraction], q_num: int, q_den: int) -> Fraction:
    n = len(sorted_vals)
    pos = Fraction(q_num * (n - 1), q_den)
    lo = int(pos)
    hi = min(n - 1, lo + 1)
    frac_part = pos - lo
    return sorted_vals[lo] + frac_part * (sorted_vals[hi] - sorted_vals[lo])


def _constituent_daily_return_ratio(
    row: Mapping[str, Any],
    *,
    prev_row: Mapping[str, Any] | None = None,
) -> Fraction | None:
    close_d = _pos_dec(row.get("close"))
    prev_d = _pos_dec(row.get("prev_close"))
    if prev_d is None and prev_row is not None:
        prev_d = _pos_dec(prev_row.get("close"))
    if close_d is not None and prev_d is not None:
        return Fraction(close_d) / Fraction(prev_d) - 1
    pct = _opt_dec(row.get("pct_change"))
    if pct is not None:
        return Fraction(pct) / 100
    return None


def _compute_f22_constituent_dispersion(
    *,
    spec: V3FormulaSpec,
    trade_date: str,
    taxonomy: V2Taxonomy,
    reader: _SnapshotWindowReader,
) -> dict[str, V3FormulaComponent]:
    snap_td = reader.get(trade_date)
    out: dict[str, V3FormulaComponent] = {}
    by_sector: dict[str, list[Mapping[str, Any]]] = {s.sector_code: [] for s in taxonomy.sectors}
    ref_list: tuple[dict[str, Any], ...] = ()
    if snap_td is not None and "constituents" in (snap_td.get("domains") or {}):
        ref_list = (_snap_batch_ref(snap_td, "constituents"),)
        for c in snap_td.get("constituents", ()):
            sc = str(c.get("sector_code"))
            if sc in by_sector:
                eff_from = str(c.get("effective_from") or "")
                eff_to = c.get("effective_to")
                if eff_from <= trade_date and (eff_to is None or str(eff_to) >= trade_date):
                    by_sector[sc].append(c)

    for sec in taxonomy.sectors:
        sc = sec.sector_code
        rets: list[Fraction] = []
        for row in by_sector[sc]:
            # Explicitly exclude suspended AND unknown suspension state (-1/None/bool)
            raw_susp = row.get("is_suspended", -1)
            if type(raw_susp) is not int or raw_susp != 0:
                continue
            r_ratio = _constituent_daily_return_ratio(row)
            if r_ratio is not None:
                rets.append(r_ratio)

        if len(rets) < 2:
            out[sc] = _missing_v3(
                spec=spec,
                component_id=f"sector:{sc}:f22",
                unit="ratio",
                sample_count=len(rets),
                window_start=trade_date,
                window_end=trade_date,
                details={"valid_constituents": len(rets)},
                input_refs=ref_list,
            )
            continue

        rets_sorted = sorted(rets)
        p90 = _linear_percentile_fraction(rets_sorted, 9, 10)
        p10 = _linear_percentile_fraction(rets_sorted, 1, 10)
        dispersion = p90 - p10
        adv_ratio = Fraction(sum(1 for r in rets if r > 0), len(rets))
        out[sc] = _make_v3_component(
            spec=spec,
            component_id=f"sector:{sc}:f22",
            status="ok",
            value=_fmt_frac(dispersion),
            value_decimal=_frac_to_dec(dispersion),
            unit="ratio",
            sample_count=len(rets),
            window_start=trade_date,
            window_end=trade_date,
            details={
                "constituent_up_ratio": _fmt_frac(adv_ratio),
                "dispersion_p90_p10": _fmt_frac(dispersion),
                "p90": _fmt_frac(p90),
                "p10": _fmt_frac(p10),
                "valid_constituents": len(rets),
            },
            input_refs=ref_list,
        )
    return out


def _compute_f23_flow_proxy(
    *,
    spec: V3FormulaSpec,
    trade_date: str,
    calendar: TradingCalendar,
    reader: _SnapshotWindowReader,
) -> dict[str, V3FormulaComponent]:
    try:
        prev_td = prev_trading_day(calendar, trade_date)
    except Invalid:
        prev_td = ""

    snap_td = reader.get(trade_date)
    snap_prev = reader.get(prev_td) if prev_td else None
    cur_map = {str(r.get("flow_kind")): r for r in (snap_td.get("flows", ()) if snap_td else ())}
    prev_map = {str(r.get("flow_kind")): r for r in (snap_prev.get("flows", ()) if snap_prev else ())}
    all_kinds = sorted(set(cur_map) | set(prev_map))
    if not all_kinds:
        return {
            "__default__": _missing_v3(
                spec=spec,
                component_id="flow:f23_default",
                unit="cny",
                sample_count=0,
                details={"disclosure_tag": "missing"},
            )
        }

    out: dict[str, V3FormulaComponent] = {}
    for fk in all_kinds:
        c_row = cur_map.get(fk)
        p_row = prev_map.get(fk)
        cid = f"flow:{fk}:f23"
        refs = tuple(
            r
            for r in (
                _snap_batch_ref(snap_prev, "flow") if snap_prev and "flow" in (snap_prev.get("domains") or {}) else None,
                _snap_batch_ref(snap_td, "flow") if snap_td and "flow" in (snap_td.get("domains") or {}) else None,
            )
            if r is not None
        )
        if c_row is None or p_row is None:
            out[fk] = _missing_v3(
                spec=spec,
                component_id=cid,
                unit="cny",
                sample_count=1 if (c_row is not None or p_row is not None) else 0,
                window_start=prev_td or None,
                window_end=trade_date,
                details={"flow_kind": fk, "disclosure_tag": str((c_row or p_row or {}).get("disclosure_tag", "missing"))},
                input_refs=refs,
            )
            continue

        c_tag = str(c_row.get("disclosure_tag", "missing"))
        p_tag = str(p_row.get("disclosure_tag", "missing"))
        c_val = _opt_dec(c_row.get("value_cny"))
        p_val = _opt_dec(p_row.get("value_cny"))
        if (
            str(c_row.get("status")) != "obtained"
            or str(p_row.get("status")) != "obtained"
            or c_tag not in ALLOWED_DISCLOSURE_TAGS
            or c_tag == "missing"
            or c_tag != p_tag
            or c_val is None
            or p_val is None
        ):
            out[fk] = _missing_v3(
                spec=spec,
                component_id=cid,
                unit="cny",
                sample_count=0,
                window_start=prev_td,
                window_end=trade_date,
                details={
                    "flow_kind": fk,
                    "disclosure_tag": c_tag if c_tag == p_tag else "disclosure_tag_mismatch",
                },
                input_refs=refs,
            )
            continue

        delta = c_val - p_val
        out[fk] = _make_v3_component(
            spec=spec,
            component_id=cid,
            status="ok",
            value=_fmt_dec(delta),
            value_decimal=delta,
            unit="cny",
            sample_count=2,
            window_start=prev_td,
            window_end=trade_date,
            details={
                "flow_kind": fk,
                "disclosure_tag": c_tag,
                "prev_value_cny": decimal_to_str(p_val),
                "curr_value_cny": decimal_to_str(c_val),
                "delta_cny": _fmt_dec(delta),
            },
            input_refs=refs,
        )
    return out


def evaluate_v3_formulas(
    *,
    frozen: FrozenV3EvalInputs | None = None,
    trade_date: str | None = None,
    as_of_utc: str | None = None,
    market_store: str | Path | V3MarketStore | None = None,
    event_store: str | Path | V3EventStore | None = None,
    record_kind: str = "shadow",
    input_record_kind: str | None = None,
    allow_backfill_replay: bool = False,
    lookback_days: int = DEFAULT_LOOKBACK_DAYS,
    calendar: TradingCalendar | None = None,
    v2_bundle: Stage3FormulaBundle | None = None,
    v2_contract: V2Contract | None = None,
    v2_taxonomy: V2Taxonomy | None = None,
    v3_contract: V3ExtensionContract | None = None,
) -> V3FormulaBundle:
    """Evaluate V2 F1..F14 and V3 F15..F23 point-in-time formulas under a fixed read transaction."""
    if type(allow_backfill_replay) is not bool:
        raise Invalid("allow_backfill_replay_must_be_bool")
    if record_kind not in ALLOWED_RECORD_KINDS:
        raise Invalid("invalid_record_kind")
    if input_record_kind is not None and input_record_kind not in ALLOWED_RECORD_KINDS:
        raise Invalid("invalid_record_kind")
    if market_store is None:
        raise Invalid("missing_market_store")

    tax = v2_taxonomy if v2_taxonomy is not None else load_v2_taxonomy()
    v2_con = v2_contract if v2_contract is not None else load_v2_contract()
    v3_con = v3_contract if v3_contract is not None else load_v3_extension_contract(
        v2_contract=v2_con,
        v2_taxonomy=tax,
    )
    cal = calendar if calendar is not None else (frozen.snapshot.calendar if frozen is not None else load_v3_calendar())
    specs = {f.id: f for f in v3_con.formula_definitions}

    with _managed_market_ro(market_store, taxonomy=tax, contract=v3_con) as (m_store, _):
        if frozen is None:
            if trade_date is None or as_of_utc is None or event_store is None:
                raise Invalid("evaluate_v3_formulas_requires_frozen_or_stores")
            eff_in_rk = input_record_kind if input_record_kind is not None else "formal"
            frozen = freeze_inputs(
                run_id=f"v3f-{trade_date}",
                trade_date=trade_date,
                as_of_utc=as_of_utc,
                market_store=m_store,
                event_store=event_store,
                record_kind=record_kind,
                input_record_kind=eff_in_rk,
                allow_backfill_replay=allow_backfill_replay,
                lookback_days=lookback_days,
                calendar=cal,
                v2_contract=v2_con,
                v2_taxonomy=tax,
                v3_contract=v3_con,
            )
            eff_rk = record_kind
        else:
            eff_rk = record_kind
            if input_record_kind is not None and input_record_kind != frozen.input_record_kind:
                raise Invalid(f"frozen_input_record_kind_mismatch:{input_record_kind}!={frozen.input_record_kind}")
            if input_record_kind == "replay" and eff_rk == "formal":
                raise Invalid("backfill_replay_cannot_enter_formal_formulas")

        in_rk = frozen.input_record_kind
        cutoff_utc = frozen.as_of_utc
        td = frozen.trade_date
        if not cal.covers_date(td) or not cal.is_trading_day(td):
            raise Invalid(f"frozen_trade_date_invalid_for_calendar:{td}")
        if frozen.taxonomy_version != tax.taxonomy_version or frozen.thresholds_sha256 != current_thresholds_sha256(v2_con):
            raise Invalid("frozen_contract_mismatch")
        replay_flag = (
            allow_backfill_replay
            or frozen.allow_backfill_replay
            or (frozen.replay_tag == "backfill_assisted_replay")
            or (in_rk == "replay")
        )
        if replay_flag and eff_rk == "formal":
            raise Invalid("backfill_replay_cannot_enter_formal_formulas")
        if v2_bundle is not None:
            if (
                v2_bundle.trade_date != td
                or normalize_utc_key(v2_bundle.as_of_utc) != cutoff_utc
                or v2_bundle.taxonomy_version != frozen.taxonomy_version
                or v2_bundle.contract_version != v2_con.contract_version
            ):
                raise Invalid("v2_bundle_frozen_snapshot_mismatch")
            base_bundle = v2_bundle
            # Bind macro & F8 inputs against frozen snapshot so stale/future cached bundles cannot leak
            expected_base = evaluate_all_formulas(frozen.snapshot, contract=v2_con, taxonomy=tax)
            for m_key, m_val in base_bundle.macro_components.items():
                exp_m = expected_base.macro_components.get(m_key)
                if (
                    exp_m is None
                    or m_val.status != exp_m.status
                    or m_val.value != exp_m.value
                    or m_val.value_decimal != exp_m.value_decimal
                    or tuple(m_val.input_refs) != tuple(exp_m.input_refs)
                ):
                    raise Invalid(f"v2_bundle_macro_mismatch:{m_key}")
            for sc_key, sc_map in base_bundle.sector_components.items():
                exp_sc_map = expected_base.sector_components.get(sc_key) or {}
                f8_got = sc_map.get("f8_sector_turnover_ratio_5d")
                f8_exp = exp_sc_map.get("f8_sector_turnover_ratio_5d")
                if (f8_got is None) != (f8_exp is None) or (
                    f8_got is not None
                    and f8_exp is not None
                    and (
                        f8_got.status != f8_exp.status
                        or f8_got.value != f8_exp.value
                        or f8_got.value_decimal != f8_exp.value_decimal
                        or tuple(f8_got.input_refs) != tuple(f8_exp.input_refs)
                    )
                ):
                    raise Invalid(f"v2_bundle_f8_mismatch:{sc_key}")
        else:
            base_bundle = evaluate_all_formulas(frozen.snapshot, contract=v2_con, taxonomy=tax)
        reader = _SnapshotWindowReader(
            m_store=m_store,
            cutoff_utc=cutoff_utc,
            record_kind=in_rk,
            allow_backfill_replay=replay_flag,
            frozen_lineage=frozen.market_batch_lineage,
        )
        # Verify frozen snapshot dates (plus any absent gap inside aligned_trading_dates) match the live store
        for d_lin in sorted(frozen.market_batch_lineage):
            reader.get(d_lin)
        if frozen.snapshot.aligned_trading_dates:
            cal_span = [
                d
                for d in sorted(cal.trading_days)
                if frozen.snapshot.aligned_trading_dates[0] <= d <= td
            ]
            if cal_span != list(frozen.snapshot.aligned_trading_dates):
                raise Invalid("frozen_calendar_window_mismatch")
        for d_win in frozen.snapshot.aligned_trading_dates:
            if not cal.covers_date(d_win) or not cal.is_trading_day(d_win):
                raise Invalid(f"frozen_aligned_date_invalid_for_calendar:{d_win}")
            if d_win not in frozen.market_batch_lineage and reader.get(d_win) is not None:
                raise Invalid(f"frozen_market_batch_lineage_mismatch:{d_win}:unexpected_snapshot")
        if frozen.anchor_bench_close is not None:
            td_brow = _bench_row_from_snap(reader.get(td), _BENCHMARK_SYMBOL)
            td_bc = _pos_dec(td_brow.get("close")) if td_brow is not None else None
            if td_bc != frozen.anchor_bench_close:
                raise Invalid("frozen_anchor_benchmark_close_mismatch")

        f14 = dict(base_bundle.macro_components)
        f15 = _compute_f15_valuation(
            spec=specs[15],
            trade_date=td,
            cutoff_utc=cutoff_utc,
            calendar=cal,
            taxonomy=tax,
            v3_contract=v3_con,
            reader=reader,
        )
        f16 = _compute_f16_macro_regime(spec=specs[16], snapshot=frozen.snapshot, f14_macro=f14)
        f17, f18 = _compute_f17_f18_event_study(
            spec17=specs[17],
            spec18=specs[18],
            trade_date=td,
            cutoff_utc=cutoff_utc,
            snapshot=frozen.snapshot,
            calendar=cal,
            reader=reader,
        )
        f19 = _compute_f19_all(
            spec=specs[19],
            trade_date=td,
            calendar=cal,
            taxonomy=tax,
            v2_bundle=base_bundle,
            reader=reader,
        )
        f20 = _compute_f20_all(
            spec=specs[20],
            trade_date=td,
            taxonomy=tax,
            v2_bundle=base_bundle,
            v2_contract=v2_con,
            reader=reader,
        )
        f21 = _compute_f21_breadth(spec=specs[21], trade_date=td, taxonomy=tax, reader=reader)
        f22 = _compute_f22_constituent_dispersion(spec=specs[22], trade_date=td, taxonomy=tax, reader=reader)
        f23 = _compute_f23_flow_proxy(spec=specs[23], trade_date=td, calendar=cal, reader=reader)
        lineage = reader.loaded_domains_lineage()
        effective_replay = replay_flag or reader.any_backfill_replay
        if effective_replay and eff_rk == "formal":
            raise Invalid("backfill_replay_cannot_enter_formal_formulas")
        final_replay_tag = "backfill_assisted_replay" if effective_replay else "point_in_time"

    return V3FormulaBundle(
        trade_date=td,
        as_of_utc=cutoff_utc,
        record_kind=eff_rk,
        input_record_kind=in_rk,
        replay_tag=final_replay_tag,
        taxonomy_version=tax.taxonomy_version,
        contract_version=v2_con.contract_version,
        v3_contract_version=v3_con.contract_version,
        v2_bundle=base_bundle,
        f14_macro=f14,
        f15_valuation=f15,
        f16_macro_regime=f16,
        f17_event_ar=f17,
        f18_event_car=f18,
        f19_tr_atr14=f19,
        f20_intraday_shadow=f20,
        f21_market_breadth=f21,
        f22_constituent_dispersion=f22,
        f23_flow_proxy=f23,
        provenance={
            "loaded_dates_count": len(lineage),
            "domains_by_date": lineage,
            "market_batch_lineage": dict(frozen.market_batch_lineage),
        },
    )


def build_v3_shadow_candidate_fn(
    *,
    market_store: str | Path | V3MarketStore,
    mode: str = "v3-f19-vol-guard",
    vol_expansion_threshold: Decimal | str = _F19_DEFAULT_VOL_EXPANSION,
    calendar: TradingCalendar | None = None,
    record_kind: str = "shadow",
    result_sink: dict[str, Any] | None = None,
) -> Callable[[FrozenV3EvalInputs, Stage3FormulaBundle, dict[str, Any]], dict[str, Any]]:
    """Build a deterministic 0-LLM candidate_fn adapter compatible with v3_evaluation.run_shadow_evaluation."""
    if mode not in _SUPPORTED_F16_MODES:
        raise Invalid(f"unsupported_v3_shadow_mode:{mode}")
    thr_dec = _pos_dec(vol_expansion_threshold)
    if thr_dec is None:
        raise Invalid(f"invalid_vol_expansion_threshold:{vol_expansion_threshold!r}")
    v3_con = load_v3_extension_contract()

    def _candidate(
        frozen: FrozenV3EvalInputs,
        bundle: Stage3FormulaBundle,
        baseline_adj: dict[str, Any],
    ) -> dict[str, Any]:
        # Evaluate supplemental F14..F23 windows under the same read-only market store & cutoff
        v3_bundle = evaluate_v3_formulas(
            frozen=frozen,
            market_store=market_store,
            record_kind=record_kind,
            input_record_kind=frozen.input_record_kind,
            allow_backfill_replay=frozen.allow_backfill_replay,
            calendar=calendar,
            v2_bundle=bundle,
            v3_contract=v3_con,
        )
        copied = json.loads(json.dumps(dict(baseline_adj), ensure_ascii=False))
        downgraded_sectors: list[str] = []
        if mode == "v3-f19-vol-guard":
            for adj in copied.get("sector_adjudications", ()):
                sc = str(adj.get("sector_code"))
                comp = v3_bundle.f19_tr_atr14.get(sc)
                if (
                    comp is not None
                    and comp.status == "ok"
                    and comp.value_decimal is not None
                    and comp.value_decimal > thr_dec
                    and str(adj.get("max_allowed_level")) in ("L1", "L2", "L4", "L5")
                ):
                    # Pin max_allowed_level to L3 so S3 ranking & 4-bucket FN attribution stay synchronized
                    adj["max_allowed_level"] = "L3"
                    adj["directional_side"] = "observe"
                    adj["tier_downgrade_reasons"] = list(adj.get("tier_downgrade_reasons") or ()) + [
                        f"v3_f19_vol_guard:{comp.value}>{decimal_to_str(thr_dec)}"
                    ]
                    adj["lock_reasons"] = list(adj.get("lock_reasons") or ()) + ["v3_f19_vol_guard"]
                    downgraded_sectors.append(sc)

        if result_sink is not None:
            result_sink.clear()
            result_sink.update(
                {
                    "mode": mode,
                    "vol_expansion_threshold": decimal_to_str(thr_dec),
                    "downgraded_sectors": sorted(downgraded_sectors),
                    "v3_formula_bundle": v3_bundle,
                }
            )
        return copied

    return _candidate
