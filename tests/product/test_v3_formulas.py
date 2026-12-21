"""Offline hand-calculated, PIT, degradation, and S3 0-LLM shadow integration tests for V3-S4 formulas."""

from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from market_intelligence import research
from market_intelligence.models import Invalid, instant
from market_intelligence.v2_adjudicator import adjudicate_stage3
from market_intelligence.v2_contracts import load_v2_contract, load_v2_taxonomy, validate_v2_contracts
from market_intelligence.v2_formulas import evaluate_all_formulas
from market_intelligence.v3_calendar import TradingCalendar, build_builtin_v3_calendar, session_open_utc
from market_intelligence.v3_contracts import validate_v3_contracts
from market_intelligence.v3_evaluation import freeze_inputs, run_shadow_evaluation, settle_outcomes
from market_intelligence.v3_event_resolution import apply_human_event_decision
from market_intelligence.v3_event_store import V3EventStore
from market_intelligence.v3_formulas import build_v3_shadow_candidate_fn, evaluate_v3_formulas
from market_intelligence.v3_market_store import V3MarketStore
from market_intelligence.v3_sources import normalize_to_v3_event


def _all_sector_codes() -> tuple[str, ...]:
    return tuple(s.sector_code for s in load_v2_taxonomy().sectors)


def _ingest_market_day(
    mstore: V3MarketStore,
    *,
    trade_date: str,
    received_at: str,
    bench_close: str = "3400",
    bench_ohlc: tuple[str, str, str, str, str] | None = None,
    bench_ohlc_status: str = "obtained",
    total_turnover: str | None = "900000000000",
    turnover_status: str = "obtained",
    sector_overrides: dict[str, dict[str, object]] | None = None,
    constituents: list[dict[str, object]] | None = None,
    flows: list[dict[str, object]] | None = None,
    macro_obs: list[dict[str, object]] | None = None,
    origin_kind: str = "live_capture",
    record_kind: str = "formal",
    run_suffix: str = "d",
) -> None:
    codes = _all_sector_codes()
    ov = sector_overrides or {}
    bo, bh, bl, bc, bp = bench_ohlc or (bench_close, bench_close, bench_close, bench_close, bench_close)
    bench_pct = "0.00"
    if Decimal(bp) > 0:
        bench_pct = str(((Decimal(bc) / Decimal(bp)) - Decimal("1")) * Decimal("100"))

    benchmarks = []
    for sym in ("000001.SH", "399001.SZ", "399006.SZ"):
        benchmarks.append(
            {
                "symbol": sym,
                "open": bo if sym == "000001.SH" else bench_close,
                "high": bh if sym == "000001.SH" else bench_close,
                "low": bl if sym == "000001.SH" else bench_close,
                "close": bc if sym == "000001.SH" else bench_close,
                "prev_close": bp if sym == "000001.SH" else bench_close,
                "pct_change": bench_pct if sym == "000001.SH" else "0.00",
                "turnover_cny": "300000000000",
                "volume_shares": "10000000000",
                "ohlc_status": bench_ohlc_status if sym == "000001.SH" else "obtained",
            }
        )

    sectors = []
    for sc in codes:
        s_ov = ov.get(sc, {})
        raw_c = s_ov.get("close", "1000")
        raw_p = s_ov.get("prev_close", "1000")
        c_val = None if raw_c is None else str(raw_c)
        p_val = None if raw_p is None else str(raw_p)
        o_val = s_ov.get("open", c_val)
        h_val = s_ov.get("high", c_val)
        l_val = s_ov.get("low", c_val)
        pct_val = s_ov.get("pct_change")
        if pct_val is None:
            pct_val = (
                str(((Decimal(c_val) / Decimal(p_val)) - Decimal("1")) * Decimal("100"))
                if (c_val is not None and p_val is not None and Decimal(p_val) > 0)
                else "0.00"
            )
        sectors.append(
            {
                "sector_code": sc,
                "open": o_val,
                "high": h_val,
                "low": l_val,
                "close": c_val,
                "prev_close": p_val,
                "pct_change": pct_val,
                "turnover_cny": s_ov.get("turnover_cny", "10000000000"),
                "volume_shares": s_ov.get("volume_shares", "500000000"),
                "pe_ttm": s_ov.get("pe_ttm", "20.0"),
                "pb": s_ov.get("pb", "2.0"),
                "ohlc_status": s_ov.get("ohlc_status", "obtained"),
                "valuation_status": s_ov.get("valuation_status", "obtained"),
                "is_valid_for_coverage": s_ov.get("is_valid_for_coverage", True),
            }
        )

    batch_list: list[dict[str, object]] = [
        {
            "run_id": f"{record_kind}-{origin_kind}-{trade_date}-{run_suffix}",
            "record_kind": record_kind,
            "origin_kind": origin_kind,
            "domain": "core_daily",
            "provider_id": "test_provider",
            "source_id": "test_bundle",
            "source_license": "personal_local_table",
            "trade_date": trade_date,
            "received_at": received_at,
            "market_summary": {"total_turnover_cny": total_turnover, "turnover_status": turnover_status},
            "benchmarks": benchmarks,
            "sectors": sectors,
            "macro_observations": macro_obs or [],
        }
    ]
    if constituents:
        batch_list.append(
            {
                "run_id": f"{record_kind}-{origin_kind}-{trade_date}-{run_suffix}-const",
                "record_kind": record_kind,
                "origin_kind": origin_kind,
                "domain": "constituents",
                "provider_id": "test_provider",
                "source_id": "test_bundle",
                "source_license": "personal_local_table",
                "trade_date": trade_date,
                "received_at": received_at,
                "constituents": constituents,
            }
        )
    if flows:
        batch_list.append(
            {
                "run_id": f"{record_kind}-{origin_kind}-{trade_date}-{run_suffix}-flow",
                "record_kind": record_kind,
                "origin_kind": origin_kind,
                "domain": "flow",
                "provider_id": "test_provider",
                "source_id": "test_bundle",
                "source_license": "personal_local_table",
                "trade_date": trade_date,
                "received_at": received_at,
                "flows": flows,
            }
        )
    mstore.ingest_domain_batches_atomic(batch_list)


def _long_calendar(days_needed: int, end_date: str = "2026-12-18") -> TradingCalendar:
    d = date.fromisoformat(end_date)
    found: list[str] = []
    while len(found) < days_needed:
        if d.weekday() < 5:
            found.append(d.isoformat())
        d -= timedelta(days=1)
    found.sort()
    return TradingCalendar(start_date=found[0], end_date=found[-1], trading_days=frozenset(found))


class V3FormulasTests(unittest.TestCase):
    def test_f14_to_f23_hand_calculated_pit_boundaries_and_degradation(self):
        with tempfile.TemporaryDirectory() as tmp:
            v3_root = Path(tmp) / "v3"
            m_path = v3_root / "v3_market.sqlite3"
            e_path = v3_root / "v3_events.sqlite3"
            cal = build_builtin_v3_calendar()
            # 18 consecutive trading days ending 2026-12-23
            days = sorted(d for d in cal.trading_days if "2026-11-30" <= d <= "2026-12-23")[-18:]
            codes = list(_all_sector_codes())
            anchor_td = days[-6]  # T0 for event
            eval_td = days[-1]    # T+5 after anchor_td
            eval_ts = f"{eval_td}T08:00:00Z"

            with V3MarketStore(m_path, clock=lambda: instant("2026-12-24T10:00:00Z")) as mstore:
                for i, td in enumerate(days):
                    # 15-day ATR14 setup ending on eval_td (indices 3..17):
                    # First 14 days (indices 3..16): O=100,H=110,L=90,C=100,prev_close=100 -> TR = 20, ATR14 = 20
                    # Day 15 (eval_td, index 17): O=100,H=120,L=80,C=102,prev_close=100 -> TR = 40 => TR/ATR14 = 2.0!
                    # Plus SW_FOOD_BEV has O=100,H=110,L=99,C=101,prev_close=100 on eval_td -> amp=0.11, upper=9/11
                    sec_ov: dict[str, dict[str, object]] = {
                        codes[0]: {
                            "open": "100",
                            "high": "120" if i == len(days) - 1 else "110",
                            "low": "80" if i == len(days) - 1 else "90",
                            "close": "102" if i == len(days) - 1 else "100",
                            "prev_close": "100",
                            "turnover_cny": "32000000000" if i == len(days) - 1 else "10000000000",
                        },
                        codes[1]: {
                            "open": "100",
                            "high": "110",
                            "low": "99",
                            "close": "101",
                            "prev_close": "100",
                            "turnover_cny": "32000000000" if i == len(days) - 1 else "10000000000",
                        },
                        # Sector with invalid/missing OHLC -> F19/F20 MUST return missing_ohlc & preserve F5 fallback
                        codes[2]: {
                            "ohlc_status": "missing_ohlc",
                            "open": None,
                            "high": None,
                            "low": None,
                            "close": "1000",
                            "prev_close": "1000",
                        },
                    }
                    # For F17/F18 event AR/CAR: make codes[3] jump +3% on d1, +2% on d2, +1% on d3, +0% on d4, -1% on d5
                    # While benchmark 000001.SH is flat 3400 (0%) across days[len-6:] -> AR = +0.03, +0.02, +0.01 => CAR3 = +0.06, CAR5 = +0.05!
                    # Put gap test on codes[4] on d2 (valid coverage False on days[-4])!
                    c3_closes = {
                        days[-6]: ("100", "100"),
                        days[-5]: ("103", "100"),
                        days[-4]: ("105.06", "103"),
                        days[-3]: ("106.1106", "105.06"),
                        days[-2]: ("106.1106", "106.1106"),
                        days[-1]: ("105.049494", "106.1106"),
                    }
                    if td in c3_closes:
                        c3_c, c3_p = c3_closes[td]
                        sec_ov[codes[3]] = {"close": c3_c, "prev_close": c3_p, "open": c3_c, "high": c3_c, "low": c3_c}
                    if td == days[-4]:
                        sec_ov[codes[4]] = {"close": None, "is_valid_for_coverage": False, "ohlc_status": "missing_ohlc"}
                    elif i >= len(days) - 6:
                        sec_ov[codes[4]] = {"close": "100", "prev_close": "100"}

                    # On eval_td: make 15 sectors positive, 16 flat/negative for F21 breadth, + exact top5 turnover!
                    if i == len(days) - 1:
                        for idx_s in range(5, 18):
                            sec_ov[codes[idx_s]] = {
                                "close": "1010",
                                "prev_close": "1000",
                                "pct_change": "1.0",
                                "open": "1000",
                                "high": "1010",
                                "low": "1000",
                                "turnover_cny": "20000000000",
                            }
                        # Also flat bar on codes[18] -> upper_shadow == 0!
                        sec_ov[codes[18]] = {"open": "100", "high": "100", "low": "100", "close": "100", "prev_close": "100"}

                    consts = []
                    flows = []
                    macros = []
                    if i == len(days) - 2:
                        flows = [
                            {"flow_kind": "market_margin_buy", "disclosure_tag": "exchange_official", "value_cny": "1000", "status": "obtained"},
                            {"flow_kind": "connect_proxy", "disclosure_tag": "exchange_official", "value_cny": "500", "status": "obtained"},
                            {"flow_kind": "szse_margin_buy", "disclosure_tag": "exchange_official", "value_cny": "200", "status": "obtained"},
                        ]
                        macros = [
                            {"series_id": "CN_SHIBOR_ON", "region": "CN", "period_key": "2026-12-01", "observation_date": "2026-12-01", "value": "1.80", "unit": "pct", "released_at": "2026-12-01T03:30:00Z"},
                            {"series_id": "CN_TSF_YOY", "region": "CN", "period_key": "2026-10", "observation_date": "2026-11-12", "value": "8.00", "unit": "pct", "released_at": "2026-11-12T08:00:00Z"},
                            {"series_id": "CN_CGB_10Y", "region": "CN", "period_key": "2026-12-01", "observation_date": "2026-12-01", "value": "2.10", "unit": "pct", "released_at": "2026-12-01T08:00:00Z"},
                            {"series_id": "CN_CGB_2Y", "region": "CN", "period_key": "2026-12-01", "observation_date": "2026-12-01", "value": "1.50", "unit": "pct", "released_at": "2026-12-01T08:00:00Z"},
                        ]
                    elif i == len(days) - 1:
                        # Constituents for F22 on codes[0]: pcts [-2.0, 1.0, 3.0, 5.0] + excluded suspended=1 & suspended=-1!
                        consts = [
                            {"sector_code": codes[0], "ts_code": "000001.SZ", "stock_name": "S1", "effective_from": "2021-01-01", "pct_change": "-2.0", "is_st": False, "is_suspended": False},
                            {"sector_code": codes[0], "ts_code": "000002.SZ", "stock_name": "S2", "effective_from": "2021-01-01", "pct_change": "1.0", "is_st": False, "is_suspended": False},
                            {"sector_code": codes[0], "ts_code": "600000.SH", "stock_name": "S3", "effective_from": "2021-01-01", "pct_change": "3.0", "is_st": False, "is_suspended": False},
                            {"sector_code": codes[0], "ts_code": "600036.SH", "stock_name": "S4", "effective_from": "2021-01-01", "pct_change": "5.0", "is_st": False, "is_suspended": False},
                            {"sector_code": codes[0], "ts_code": "601398.SH", "stock_name": "S5_SUSP", "effective_from": "2021-01-01", "pct_change": "10.0", "is_st": False, "is_suspended": True},
                            {"sector_code": codes[0], "ts_code": "601988.SH", "stock_name": "S6_UNK", "effective_from": "2021-01-01", "pct_change": "10.0"},  # is_suspended = -1
                        ]
                        # True zero delta (1000 -> 1000 => "0"), tag mismatch (exchange_official -> proxy_estimate), missing!
                        flows = [
                            {"flow_kind": "market_margin_buy", "disclosure_tag": "exchange_official", "value_cny": "1000", "status": "obtained"},
                            {"flow_kind": "connect_proxy", "disclosure_tag": "proxy_estimate", "value_cny": "700", "status": "obtained"},
                            {"flow_kind": "szse_margin_buy", "disclosure_tag": "missing", "value_cny": None, "status": "missing", "missing_reason_code": "missing_flow_data"},
                        ]
                        macros = [
                            {"series_id": "CN_SHIBOR_ON", "region": "CN", "period_key": "2026-12-18", "observation_date": "2026-12-18", "value": "1.60", "unit": "pct", "released_at": "2026-12-18T03:30:00Z"},
                            {"series_id": "CN_TSF_YOY", "region": "CN", "period_key": "2026-11", "observation_date": "2026-12-10", "value": "8.50", "unit": "pct", "released_at": "2026-12-10T08:00:00Z"},
                            {"series_id": "CN_CGB_10Y", "region": "CN", "period_key": "2026-12-18", "observation_date": "2026-12-18", "value": "2.20", "unit": "pct", "released_at": "2026-12-18T08:00:00Z"},
                            {"series_id": "CN_CGB_2Y", "region": "CN", "period_key": "2026-12-18", "observation_date": "2026-12-18", "value": "1.40", "unit": "pct", "released_at": "2026-12-18T08:00:00Z"},
                            # Future released_at after eval_ts MUST NOT leak into F14/F16!
                            {"series_id": "CUUR0000SA0", "region": "US", "period_key": "2026-12", "observation_date": eval_td, "value": "320.0", "unit": "index", "released_at": f"{eval_td}T12:00:00Z"},
                        ]

                    _ingest_market_day(
                        mstore,
                        trade_date=td,
                        received_at=f"{td}T08:00:00Z",
                        bench_ohlc=("100", "120" if i == len(days) - 1 else "110", "80" if i == len(days) - 1 else "90", "100", "100"),
                        sector_overrides=sec_ov,
                        constituents=consts,
                        flows=flows,
                        macro_obs=macros,
                    )

            # Seed confirmed event at EXACT open of anchor_td -> anchor_td itself MUST be excluded from post_days!
            exact_open_anchor = session_open_utc(anchor_td)
            with V3EventStore(e_path, clock=lambda: instant(exact_open_anchor)) as estore:
                ev_conf = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/s4_study.htm",
                    title="Confirmed catalyst",
                    summary="Confirmed exactly at anchor open.",
                    published_at=exact_open_anchor,
                    received_at=exact_open_anchor,
                    run_id="ev-s4-1",
                    subject="PBOC",
                    action="cut_reserve_ratio",
                    object_name="RRR",
                    report_period="2026-12",
                    raw_time_span=anchor_td,
                    event_date=anchor_td,
                    date_precision="exact_day",
                    impact_sectors=(codes[3], codes[4]),
                    impact_level="high",
                    direction="positive",
                )
                estore.ingest_normalized_events([ev_conf], record_kind="formal")
                ev_rows = estore.load_events_as_of(exact_open_anchor, record_kind="formal")
                eid_conf = str(ev_rows[0]["event_id"])
                apply_human_event_decision(
                    estore,
                    event_id=eid_conf,
                    action="confirm",
                    trade_date=anchor_td,
                    as_of_utc=exact_open_anchor,
                    impact_level="high",
                    direction="positive",
                    actual_event_date=anchor_td,
                )

            bundle = evaluate_v3_formulas(
                trade_date=eval_td,
                as_of_utc=eval_ts,
                market_store=m_path,
                event_store=e_path,
                record_kind="shadow",
                input_record_kind="formal",
                calendar=cal,
            )

            # F14 activated on macro series + post-cutoff BLS hidden
            self.assertEqual(bundle.f14_macro["CN_SHIBOR_ON"].status, "ok")
            self.assertEqual(bundle.f14_macro["CN_SHIBOR_ON"].value, "-0.2")
            self.assertNotIn("CUUR0000SA0", bundle.f16_macro_regime.details.get("sub_signals", {}))

            # F15 calendar (<720 days in 2026-2027) cleanly returns insufficient_valuation_history
            self.assertEqual(bundle.f15_valuation[codes[0]].status, "missing")
            self.assertEqual(bundle.f15_valuation[codes[0]].reason_code, "insufficient_valuation_history")

            # F16 macro regime -> easing (lower SHIBOR + higher TSF + steepening 10Y-2Y spread)
            self.assertEqual(bundle.f16_macro_regime.status, "ok")
            self.assertEqual(bundle.f16_macro_regime.value, "easing")
            self.assertTrue(bundle.f16_macro_regime.details["cannot_trigger_trade_signal"])

            # F17 & F18: anchor_td excluded by strict >, so d1=days[-5], CAR3=+0.06, CAR5=+0.05!
            ar_c3 = bundle.f17_event_ar[f"{eid_conf}:{codes[3]}"]
            car_c3 = bundle.f18_event_car[f"{eid_conf}:{codes[3]}"]
            self.assertEqual(ar_c3.status, "ok")
            self.assertEqual(ar_c3.window_start, anchor_td)
            self.assertEqual(ar_c3.value, "0.03")
            self.assertTrue(ar_c3.cannot_double_count_with_f13)
            self.assertTrue(ar_c3.details["separated_from_f13"])
            self.assertEqual(car_c3.status, "ok")
            self.assertEqual(car_c3.details["car_3"], "0.06")
            self.assertEqual(car_c3.details["car_5"], "0.05")
            # Gap day on codes[4] d2 truncates window -> F17 AR1 ok (from d0->d1), F18 CAR3 missing!
            car_c4 = bundle.f18_event_car[f"{eid_conf}:{codes[4]}"]
            self.assertEqual(car_c4.status, "missing")
            self.assertEqual(car_c4.reason_code, "pending_event_car_window")

            # F19 TR/ATR14: 000001.SH & codes[0] == "2", codes[2] missing_ohlc + F5 fallback
            self.assertEqual(bundle.f19_tr_atr14["000001.SH"].status, "ok")
            self.assertEqual(bundle.f19_tr_atr14["000001.SH"].value, "2")
            self.assertEqual(bundle.f19_tr_atr14[codes[0]].value, "2")
            self.assertEqual(bundle.f19_tr_atr14[codes[2]].status, "missing")
            self.assertEqual(bundle.f19_tr_atr14[codes[2]].reason_code, "missing_ohlc")
            self.assertEqual(bundle.f19_tr_atr14[codes[2]].details["fallback_formula"], "F5")
            self.assertIn("f5_log_vol_20d", bundle.f19_tr_atr14[codes[2]].details["v2_f5_reference"])

            # F20 amplitude & upper shadow + flat bar ("0") + distribution trap on surge + long upper shadow
            f20_c1 = bundle.f20_intraday_shadow[codes[1]]
            self.assertEqual(f20_c1.status, "ok")
            self.assertEqual(f20_c1.details["intraday_amplitude"], "0.11")
            self.assertTrue(f20_c1.details["distribution_trap_warning"])
            self.assertTrue(any(r.get("trade_date") != eval_td for r in f20_c1.input_refs))
            self.assertEqual(bundle.f20_intraday_shadow[codes[18]].value, "0")
            self.assertEqual(bundle.f20_intraday_shadow[codes[2]].reason_code, "missing_ohlc")

            # F21 breadth (31/31): codes[0], codes[1], codes[5..17] = 15 advancing sectors + exact Top 5 concentration
            self.assertEqual(bundle.f21_market_breadth.status, "ok")
            self.assertEqual(bundle.f21_market_breadth.details["up_count"], 15)
            self.assertEqual(bundle.f21_market_breadth.details["top5_turnover_concentration"], "0.1377777778")

            # F22 on codes[0]: rets sorted = [-0.02, 0.01, 0.03, 0.05] (4 valid stocks); P90 = 0.044, P10 = -0.011 => diff = 0.055
            f22_c0 = bundle.f22_constituent_dispersion[codes[0]]
            self.assertEqual(f22_c0.status, "ok")
            self.assertEqual(f22_c0.details["valid_constituents"], 4)
            self.assertEqual(f22_c0.value, "0.055")
            self.assertEqual(bundle.f22_constituent_dispersion[codes[1]].reason_code, "missing_constituent_data")

            # F23: true zero preserved ("0"), disclosure mismatch & missing return missing_flow_data + None (never zero-filled!)
            self.assertEqual(bundle.f23_flow_proxy["market_margin_buy"].status, "ok")
            self.assertEqual(bundle.f23_flow_proxy["market_margin_buy"].value, "0")
            self.assertEqual(bundle.f23_flow_proxy["connect_proxy"].status, "missing")
            self.assertIsNone(bundle.f23_flow_proxy["connect_proxy"].value)
            self.assertEqual(bundle.f23_flow_proxy["connect_proxy"].reason_code, "missing_flow_data")
            self.assertEqual(bundle.f23_flow_proxy["szse_margin_buy"].reason_code, "missing_flow_data")
            self.assertIsNone(bundle.f23_flow_proxy["szse_margin_buy"].value)

    def test_f15_719_vs_720_valuation_tie_and_shadow_ablation_s3_end_to_end(self):
        with tempfile.TemporaryDirectory() as tmp:
            v3_root = Path(tmp) / "v3"
            m_path = v3_root / "v3_market.sqlite3"
            e_path = v3_root / "v3_events.sqlite3"
            # Inject 721-day calendar ending 2026-12-18 (fast batched ingest)
            cal = _long_calendar(722, end_date="2026-12-18")
            days = sorted(cal.trading_days)
            codes = list(_all_sector_codes())
            eval_td = days[-2]   # day 721 -> use days[:-2] check 719 vs 720 + settle on days[-1]!
            d719_td = days[718]  # 719th day
            d720_td = days[719]  # 720th day
            t1_td = days[720]    # T+1 after d720_td

            with V3MarketStore(m_path, clock=lambda: instant("2026-12-22T10:00:00Z")) as mstore:
                tax = load_v2_taxonomy()
                base_secs_template = [
                    {
                        "sector_code": s.sector_code,
                        "open": "100",
                        "high": "110",
                        "low": "90",
                        "close": "100",
                        "prev_close": "100",
                        "pct_change": "0",
                        "turnover_cny": "10000000000",
                        "volume_shares": "500000000",
                        "pe_ttm": "20",
                        "pb": "2",
                        "ohlc_status": "obtained",
                        "valuation_status": "obtained",
                        "is_valid_for_coverage": True,
                    }
                    for s in tax.sectors
                ]
                base_bench = [
                    {
                        "symbol": sym,
                        "open": "100",
                        "high": "110",
                        "low": "90",
                        "close": "100",
                        "prev_close": "100",
                        "pct_change": "0",
                        "turnover_cny": "300000000000",
                        "volume_shares": "10000000000",
                        "ohlc_status": "obtained",
                    }
                    for sym in ("000001.SH", "399001.SZ", "399006.SZ")
                ]

                batches = []
                for idx, td in enumerate(days[:-1]):
                    secs = [dict(r) for r in base_secs_template]
                    # On d720_td: tie half PE=20 with 718 days PE=20 and 1 day (idx==0) PE=10 ->
                    # On d720_td (N=720, PE=20): less=1 (idx=0 has PE=10), equal=719 (idx=1..719) ->
                    # tie-avg percentile = (2*1 + 719) / (2*720) = 721 / 1440 = 0.5006944444!
                    # Plus trigger strong_bull volume surge & TR/ATR14=2.0 on codes[0], strong_bull TR/ATR14=1.0 on codes[1..3]
                    if idx == 0:
                        secs[0]["pe_ttm"] = "10"
                        secs[0]["pb"] = "1"
                    if td == d720_td:
                        # codes[0]: L2 candidate with TR=40 (ratio 2.0 > 1.5), gain +12% -> downgraded to L3 by F19 guard!
                        # codes[1..3]: L2 candidates with TR=20 (ratio 1.0 <= 1.5), gains +11%, +10%, +9%
                        gains = {0: ("112", "130", "90", "12", "32000000000"), 1: ("111", "115", "95", "11", "32000000000"), 2: ("110", "115", "95", "10", "32000000000"), 3: ("109", "115", "95", "9", "32000000000")}
                        for s_idx, (c, h, l, p, trn) in gains.items():
                            secs[s_idx]["close"] = c
                            secs[s_idx]["open"] = "100"
                            secs[s_idx]["high"] = h
                            secs[s_idx]["low"] = l
                            secs[s_idx]["pct_change"] = p
                            secs[s_idx]["turnover_cny"] = trn
                        # Split PE in core_daily + PB in separate valuation batch on codes[5] -> MUST NOT form 720th pair!
                        secs[5]["pe_ttm"] = "20"
                        secs[5]["pb"] = None
                    batches.append(
                        {
                            "run_id": f"val-b-{idx}",
                            "record_kind": "formal",
                            "origin_kind": "live_capture" if idx >= len(days) - 25 else "historical_backfill",
                            "domain": "core_daily",
                            "provider_id": "test",
                            "source_id": "test_src",
                            "source_license": "personal_local_table",
                            "trade_date": td,
                            "received_at": f"{td}T08:00:00Z",
                            "market_summary": {"total_turnover_cny": "900000000000", "turnover_status": "obtained"},
                            "benchmarks": base_bench,
                            "sectors": secs,
                        }
                    )
                    if td == d720_td:
                        val_secs = [
                            {
                                "sector_code": s.sector_code,
                                "close": "100",
                                "prev_close": "100",
                                "pct_change": "0",
                                "turnover_cny": "10000000000",
                                "pe_ttm": None,
                                "pb": "2" if s.sector_code == codes[5] else None,
                                "valuation_status": "obtained" if s.sector_code == codes[5] else "insufficient_valuation_history",
                                "is_valid_for_coverage": False,
                            }
                            for s in tax.sectors
                        ]
                        batches.append(
                            {
                                "run_id": f"val-b-{idx}-split-pb",
                                "record_kind": "formal",
                                "origin_kind": "live_capture",
                                "domain": "valuation",
                                "provider_id": "test",
                                "source_id": "test_src",
                                "source_license": "personal_local_table",
                                "trade_date": td,
                                "received_at": f"{td}T07:55:00Z",
                                "benchmarks": [],
                                "sectors": val_secs,
                            }
                        )
                # Chunked atomic commits within single test
                for start in range(0, len(batches), 200):
                    mstore.ingest_domain_batches_atomic(batches[start : start + 200])

            ev_td = days[718]
            ev_ts = f"{ev_td}T08:00:00Z"
            with V3EventStore(e_path, clock=lambda: instant(ev_ts)) as estore:
                evs_to_ingest = [
                    normalize_to_v3_event(
                        source_id="fed_press",
                        source_tier="tier_a_official",
                        source_license="fed_public_official",
                        locator=f"https://www.federalreserve.gov/newsevents/pressreleases/s4_vg_{idx_e}.htm",
                        title=f"Sector catalyst {idx_e}",
                        summary="Confirmed official catalyst.",
                        published_at=ev_ts,
                        received_at=ev_ts,
                        run_id=f"ev-vg-{idx_e}",
                        subject="PBOC",
                        action="cut_rate",
                        object_name="LPR",
                        report_period="2026-12",
                        raw_time_span=ev_td,
                        event_date=ev_td,
                        date_precision="exact_day",
                        impact_sectors=(codes[idx_e],),
                        impact_level="medium",
                        direction="positive",
                    )
                    for idx_e in range(4)
                ]
                estore.ingest_normalized_events(evs_to_ingest, record_kind="formal")
                for er in estore.load_events_as_of(ev_ts, record_kind="formal"):
                    apply_human_event_decision(
                        estore,
                        event_id=str(er["event_id"]),
                        action="confirm",
                        trade_date=ev_td,
                        as_of_utc=ev_ts,
                        impact_level="medium",
                        direction="positive",
                        actual_event_date=ev_td,
                    )

            # 1) 719 days -> MUST still return insufficient_valuation_history
            b719 = evaluate_v3_formulas(
                trade_date=d719_td,
                as_of_utc=f"{d719_td}T08:00:00Z",
                market_store=m_path,
                event_store=e_path,
                record_kind="shadow",
                input_record_kind="formal",
                calendar=cal,
            )
            self.assertEqual(b719.f15_valuation[codes[0]].status, "missing")
            self.assertEqual(b719.f15_valuation[codes[0]].reason_code, "insufficient_valuation_history")
            self.assertEqual(b719.f15_valuation[codes[0]].sample_count, 719)

            # 2) 720 days with ties -> exact tie-avg percentile 721/1440 = 0.5006944444!
            b720 = evaluate_v3_formulas(
                trade_date=d720_td,
                as_of_utc=f"{d720_td}T08:00:00Z",
                market_store=m_path,
                event_store=e_path,
                record_kind="shadow",
                input_record_kind="formal",
                calendar=cal,
            )
            self.assertEqual(b720.f15_valuation[codes[0]].status, "ok")
            self.assertEqual(b720.f15_valuation[codes[0]].sample_count, 720)
            self.assertEqual(b720.f15_valuation[codes[0]].value, "0.5006944444")
            self.assertEqual(len(b720.f15_valuation[codes[0]].input_refs), 720)
            # Split PE/PB across core_daily + valuation MUST stay missing/719!
            self.assertEqual(b720.f15_valuation[codes[5]].status, "missing")
            self.assertEqual(b720.f15_valuation[codes[5]].sample_count, 719)

            # 3) S3 0-LLM Shadow ablation integration (identity vs F19 vol guard) under zero network!
            with patch("socket.create_connection", side_effect=AssertionError("network_forbidden")):
                id_res = run_shadow_evaluation(
                    run_id="s4-id-shadow",
                    trade_date=d720_td,
                    as_of_utc=f"{d720_td}T08:00:00Z",
                    root=v3_root,
                    candidate="v3-identity",
                    candidate_fn=build_v3_shadow_candidate_fn(market_store=m_path, mode="v3-identity", calendar=cal),
                    calendar=cal,
                )
                self.assertEqual(id_res["llm_posts_used"], 0)
                self.assertEqual(len(id_res["summary"]["comparison"]["changed_sectors"]), 0)

                sink: dict[str, object] = {}
                vg_res = run_shadow_evaluation(
                    run_id="s4-vg-shadow",
                    trade_date=d720_td,
                    as_of_utc=f"{d720_td}T08:00:00Z",
                    root=v3_root,
                    candidate="v3-f19-vol-guard",
                    candidate_fn=build_v3_shadow_candidate_fn(
                        market_store=m_path,
                        mode="v3-f19-vol-guard",
                        vol_expansion_threshold="1.5",
                        calendar=cal,
                        result_sink=sink,
                    ),
                    calendar=cal,
                )

            self.assertEqual(vg_res["llm_posts_used"], 0)
            self.assertEqual(sink["downgraded_sectors"], [codes[0]])
            base_top3 = [x["sector_code"] for x in vg_res["summary"]["arms"]["v2_baseline"]["selected_top3"]]
            cand_top3 = [x["sector_code"] for x in vg_res["summary"]["arms"]["v3-f19-vol-guard"]["selected_top3"]]
            self.assertEqual(base_top3, [codes[0], codes[1], codes[2]])
            # Rank-4 sector codes[3] promotes cleanly into Top 3 after codes[0] downgraded to L3!
            self.assertEqual(cand_top3, [codes[1], codes[2], codes[3]])

            # Verify formal partition remained strictly untouched
            evc = sqlite3.connect(v3_root / "v3_evaluation.sqlite3")
            try:
                self.assertEqual(evc.execute("SELECT COUNT(*) FROM formal_eval_runs").fetchone()[0], 0)
            finally:
                evc.close()

            # Settle T+1 on t1_td (codes[0] falls -5% => FP eliminated in candidate, codes[3] rises +3% => TP gained!)
            with V3MarketStore(m_path, clock=lambda: instant("2026-12-22T10:00:00Z")) as m_w:
                _ingest_market_day(
                    m_w,
                    trade_date=t1_td,
                    received_at=f"{t1_td}T08:00:00Z",
                    bench_close="100",
                    bench_ohlc=("100", "100", "100", "100", "100"),
                    sector_overrides={
                        codes[0]: {"close": "106.4", "prev_close": "112"},  # -5%
                        codes[1]: {"close": "111", "prev_close": "111"},
                        codes[2]: {"close": "110", "prev_close": "110"},
                        codes[3]: {"close": "112.27", "prev_close": "109"},  # +3%
                    },
                )
            settled = settle_outcomes(
                run_id="s4-vg-shadow",
                as_of_utc=f"{t1_td}T08:00:00Z",
                record_kind="shadow",
                root=v3_root,
                calendar=cal,
            )
            delta_buy = settled["summary"]["comparison"]["horizons"]["T+1"]["buy"]["delta"]
            self.assertEqual(delta_buy["TP"], 1)   # gained codes[3] TP
            self.assertEqual(delta_buy["FP"], -1)  # eliminated codes[0] FP
            self.assertEqual(delta_buy["FN"], -1)  # eliminated codes[3] top3_truncated FN!

            # Frozen V1/V2 zero regression assertions
            validate_v2_contracts()
            validate_v3_contracts()
            with self.assertRaises(Invalid):
                research.safe_text("建议买入", "claim")

    def test_p1_shadow_pinning_unit_f16_replay_scope_and_provenance(self):
        with tempfile.TemporaryDirectory() as tmp:
            v3_root = Path(tmp) / "v3"
            m1_path = v3_root / "v3_m1.sqlite3"
            m2_path = v3_root / "v3_m2.sqlite3"
            e_path = v3_root / "v3_events.sqlite3"
            cal = build_builtin_v3_calendar()
            days = sorted(d for d in cal.trading_days if "2026-11-30" <= d <= "2026-12-23")[-18:]
            eval_td = days[-1]
            eval_ts = f"{eval_td}T08:00:00Z"
            anchor_td = days[-3]
            codes = list(_all_sector_codes())

            with V3MarketStore(m1_path, clock=lambda: instant("2026-12-24T10:00:00Z")) as ms1:
                for idx_d, td in enumerate(days):
                    is_last = idx_d == len(days) - 1
                    macros = []
                    if idx_d == len(days) - 3:
                        # Spread = 0.6 pct
                        macros = [
                            {"series_id": "CN_CGB_10Y", "region": "CN", "period_key": "2026-11", "observation_date": "2026-11-30", "value": "2.10", "unit": "pct", "released_at": "2026-12-01T08:00:00Z"},
                            {"series_id": "CN_CGB_2Y", "region": "CN", "period_key": "2026-11", "observation_date": "2026-11-30", "value": "1.50", "unit": "pct", "released_at": "2026-12-01T08:00:00Z"},
                        ]
                    elif idx_d == len(days) - 2:
                        # Next month represented in bp (received_at <= eval_ts): 210 - 150 = 60 bp == 0.6 pct -> unchanged (delta 0 => neutral!)
                        macros = [
                            {"series_id": "CN_CGB_10Y", "region": "CN", "period_key": "2026-12", "observation_date": td, "value": "210", "unit": "bp", "released_at": f"{td}T06:00:00Z"},
                            {"series_id": "CN_CGB_2Y", "region": "CN", "period_key": "2026-12", "observation_date": td, "value": "150", "unit": "bp", "released_at": f"{td}T06:00:00Z"},
                        ]
                    _ingest_market_day(
                        ms1,
                        trade_date=td,
                        received_at="2026-12-24T09:00:00Z" if is_last else f"{td}T08:00:00Z",
                        origin_kind="historical_backfill" if is_last else "live_capture",
                        bench_ohlc=("100", "110", "90", "100", "100"),
                        macro_obs=macros,
                        run_suffix="p1a",
                    )
                    if idx_d == len(days) - 2:
                        # Ingest stale older ohlc_extended supplement BEFORE live core_daily -> store skips it, so F19/F20 MUST NOT cite it!
                        ms1.ingest_domain_batch(
                            {
                                "run_id": "stale-ohlc-supp",
                                "record_kind": "formal",
                                "origin_kind": "live_capture",
                                "domain": "ohlc_extended",
                                "provider_id": "supp",
                                "source_id": "supp_src",
                                "source_license": "personal_local_table",
                                "trade_date": td,
                                "received_at": f"{td}T07:30:00Z",
                                "benchmarks": [
                                    {"symbol": sym, "open": "100", "high": "105", "low": "95", "close": "100", "ohlc_status": "obtained"}
                                    for sym in ("000001.SH", "399001.SZ", "399006.SZ")
                                ],
                                "sectors": [],
                            }
                        )

            with V3MarketStore(m2_path, clock=lambda: instant("2026-12-24T10:00:00Z")) as ms2:
                for td in days:
                    _ingest_market_day(
                        ms2,
                        trade_date=td,
                        received_at=f"{td}T08:00:00Z",
                        bench_ohlc=("100", "120" if td == eval_td else "110", "80" if td == eval_td else "90", "100", "100"),
                        run_suffix="p1b",
                    )

            with V3EventStore(e_path, clock=lambda: instant(session_open_utc(anchor_td))) as es:
                ev = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/s4_p1.htm",
                    title="Macro liquidity check",
                    summary="Confirmed event.",
                    published_at=session_open_utc(anchor_td),
                    received_at=session_open_utc(anchor_td),
                    run_id="ev-p1",
                    subject="PBOC",
                    action="open_market",
                    object_name="OMO",
                    report_period="2026-12",
                    raw_time_span=anchor_td,
                    event_date=anchor_td,
                    date_precision="exact_day",
                    impact_sectors=(codes[0],),
                    impact_level="medium",
                    direction="positive",
                )
                es.ingest_normalized_events([ev], record_kind="formal")
                eid = str(es.load_events_as_of(session_open_utc(anchor_td), record_kind="formal")[0]["event_id"])
                apply_human_event_decision(
                    es,
                    event_id=eid,
                    action="confirm",
                    trade_date=anchor_td,
                    as_of_utc=session_open_utc(anchor_td),
                    impact_level="medium",
                    direction="positive",
                    actual_event_date=anchor_td,
                )

            frozen_rep = freeze_inputs(
                run_id="p1-rep",
                trade_date=eval_td,
                as_of_utc=eval_ts,
                market_store=m1_path,
                event_store=e_path,
                record_kind="replay",
                input_record_kind="formal",
                allow_backfill_replay=True,
                calendar=cal,
            )
            # 1) Replay frozen MUST NEVER enter formal output or accept mismatched input_record_kind!
            with self.assertRaises(Invalid):
                evaluate_v3_formulas(
                    frozen=frozen_rep,
                    market_store=m1_path,
                    record_kind="formal",
                    calendar=cal,
                )
            with self.assertRaises(Invalid):
                evaluate_v3_formulas(
                    frozen=frozen_rep,
                    market_store=m1_path,
                    record_kind="replay",
                    input_record_kind="replay",
                    calendar=cal,
                )

            rep_bundle = evaluate_v3_formulas(
                frozen=frozen_rep,
                market_store=m1_path,
                record_kind="replay",
                calendar=cal,
            )
            self.assertEqual(rep_bundle.replay_tag, "backfill_assisted_replay")
            # 2) F16 0.6 pct vs 60 bp MUST evaluate delta 0 -> neutral!
            self.assertEqual(rep_bundle.f16_macro_regime.status, "ok")
            self.assertEqual(rep_bundle.f16_macro_regime.value, "neutral")
            # 3) Stale skipped ohlc_extended supplement MUST NOT be cited in F19 refs!
            self.assertFalse(
                any(r.get("source_id") == "supp_src" for r in rep_bundle.f19_tr_atr14["000001.SH"].input_refs)
            )
            # 4) Switching shadow market_store to m2_path MUST fail closed (lineage mismatch)!
            with self.assertRaises(Invalid):
                build_v3_shadow_candidate_fn(market_store=m2_path, calendar=cal)(
                    frozen_rep,
                    rep_bundle.v2_bundle,
                    {"sector_adjudications": []},
                )
            # 5) Wrong-cutoff cached v2_bundle MUST fail closed!
            mismatched_v2 = evaluate_v3_formulas(
                trade_date=days[-2],
                as_of_utc=f"{days[-2]}T08:00:00Z",
                market_store=m2_path,
                event_store=e_path,
                record_kind="shadow",
                calendar=cal,
            ).v2_bundle
            with self.assertRaises(Invalid):
                evaluate_v3_formulas(
                    frozen=frozen_rep,
                    market_store=m1_path,
                    record_kind="replay",
                    v2_bundle=mismatched_v2,
                    calendar=cal,
                )
            # 6) Mismatched injected calendar altering frozen window MUST fail closed;
            #    fresh replay call with >=720-day calendar returns DB <720 precheck missing/18,
            #    and F21 rejects non-A-share-total market scope ("SSE_ONLY")!
            long_cal = _long_calendar(722, end_date=eval_td)
            with self.assertRaises(Invalid):
                evaluate_v3_formulas(
                    frozen=frozen_rep,
                    market_store=m1_path,
                    record_kind="replay",
                    calendar=long_cal,
                )
            f15_short_db = evaluate_v3_formulas(
                trade_date=eval_td,
                as_of_utc=eval_ts,
                market_store=m1_path,
                event_store=e_path,
                record_kind="replay",
                input_record_kind="formal",
                allow_backfill_replay=True,
                calendar=long_cal,
            )
            self.assertEqual(f15_short_db.f15_valuation[codes[0]].status, "missing")
            self.assertEqual(f15_short_db.f15_valuation[codes[0]].reason_code, "insufficient_valuation_history")
            self.assertEqual(f15_short_db.f15_valuation[codes[0]].sample_count, 18)

            m_scope = v3_root / "v3_scope.sqlite3"
            with V3MarketStore(m_scope, clock=lambda: instant("2026-12-24T10:00:00Z")) as ms_sc:
                ms_sc.ingest_domain_batch(
                    {
                        "run_id": "sse-only-scope",
                        "record_kind": "formal",
                        "origin_kind": "live_capture",
                        "domain": "core_daily",
                        "provider_id": "test",
                        "source_id": "test_src",
                        "source_license": "personal_local_table",
                        "trade_date": days[-2],
                        "received_at": f"{days[-2]}T08:00:00Z",
                        "market_summary": {"market_scope": "SSE_ONLY", "total_turnover_cny": "900000000000", "turnover_status": "obtained"},
                        "benchmarks": [
                            {"symbol": sym, "open": "100", "high": "100", "low": "100", "close": "100", "prev_close": "100", "pct_change": "0", "ohlc_status": "obtained"}
                            for sym in ("000001.SH", "399001.SZ", "399006.SZ")
                        ],
                        "sectors": [
                            {"sector_code": sc, "close": "100", "prev_close": "100", "pct_change": "0", "turnover_cny": "10000000000", "ohlc_status": "obtained", "is_valid_for_coverage": True}
                            for sc in codes
                        ],
                    }
                )
            b_scope = evaluate_v3_formulas(
                trade_date=days[-2],
                as_of_utc=f"{days[-2]}T08:00:00Z",
                market_store=m_scope,
                event_store=e_path,
                record_kind="shadow",
                calendar=cal,
            )
            self.assertEqual(b_scope.f21_market_breadth.status, "missing")
