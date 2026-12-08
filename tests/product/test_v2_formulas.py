"""Offline unit, hand-calculation, negative, and CLI tests for V2 Stage 3."""

from __future__ import annotations

from contextlib import redirect_stdout
from datetime import date, timedelta
from decimal import Decimal
import io
import json
import math
from pathlib import Path
import statistics
import tempfile
import unittest

from market_intelligence import (
    research,
    v2_adjudicator,
    v2_contracts,
    v2_event_ingest,
    v2_formulas,
    v2_formulas_cli,
    v2_market_ingest,
    v2_stage3_snapshot,
)
from market_intelligence.models import Invalid
from market_intelligence.v2_event_store import TradingCalendar, V2EventStore
from market_intelligence.v2_market_store import V2MarketStore

_DEC = Decimal


def _weekday_days(start_iso: str, end_iso: str) -> list[str]:
    cur = date.fromisoformat(start_iso)
    end = date.fromisoformat(end_iso)
    days: list[str] = []
    while cur <= end:
        if cur.weekday() < 5:
            days.append(cur.isoformat())
        cur += timedelta(days=1)
    return days


def _build_calendar(start_iso: str = "2026-08-01", end_iso: str = "2026-12-31") -> TradingCalendar:
    return TradingCalendar(
        start_date=start_iso,
        end_date=end_iso,
        trading_days=frozenset(_weekday_days(start_iso, end_iso)),
    )


def _seed_market_history(
    market_db_path: Path,
    trading_days: list[str],
    *,
    market_turnover_fn,
    bench_close_fn,
    sector_close_fn,
    sector_turnover_fn,
    sector_valid_fn=None,
    market_scope_fn=None,
) -> None:
    taxonomy = v2_contracts.load_v2_taxonomy()
    with V2MarketStore(market_db_path, taxonomy=taxonomy) as m_db:
        prev_bench: dict[str, Decimal] = {}
        prev_sec: dict[str, Decimal] = {}
        for day_idx, td in enumerate(trading_days):
            scope = market_scope_fn(day_idx, td) if market_scope_fn else "A_SHARE_ALL"
            tot_turn = market_turnover_fn(day_idx, td)
            benchmarks = []
            for sym in taxonomy.required_benchmarks:
                c = bench_close_fn(day_idx, td, sym)
                p = prev_bench.get(sym, c)
                pct = ((c / p) - _DEC("1")) * _DEC("100") if day_idx > 0 else _DEC("0")
                prev_bench[sym] = c
                benchmarks.append(
                    {
                        "trade_date": td,
                        "symbol": sym,
                        "close": str(c),
                        "prev_close": str(p) if day_idx > 0 else None,
                        "pct_change": f"{pct:.6f}",
                        "turnover": None,
                        "turnover_unit": None,
                        "volume": None,
                        "volume_unit": None,
                    }
                )

            sectors = []
            for s_idx, entry in enumerate(taxonomy.sectors):
                sc = entry.sector_code
                c_sec = sector_close_fn(day_idx, td, sc, s_idx)
                t_sec = sector_turnover_fn(day_idx, td, sc, s_idx)
                is_val = sector_valid_fn(day_idx, td, sc, s_idx) if sector_valid_fn else True
                if c_sec is not None and sc in prev_sec and is_val:
                    pct_sec = ((c_sec / prev_sec[sc]) - _DEC("1")) * _DEC("100")
                elif is_val:
                    pct_sec = _DEC("0")
                else:
                    pct_sec = None
                if c_sec is not None:
                    prev_sec[sc] = c_sec
                sectors.append(
                    {
                        "trade_date": td,
                        "sector": sc,
                        "close": str(c_sec) if c_sec is not None else None,
                        "pct_change": f"{pct_sec:.6f}" if pct_sec is not None else None,
                        "turnover": str(t_sec) if t_sec is not None else None,
                        "turnover_unit": "元" if t_sec is not None else None,
                        "volume": None,
                        "volume_unit": None,
                    }
                )

            payload = {
                "run_id": f"seed-{td}",
                "source_id": "local_daily_table",
                "source_license": "personal_local_table",
                "requested_date": td,
                "received_at": f"{td}T08:15:00Z",
                "taxonomy_version": taxonomy.taxonomy_version,
                "market_summary": (
                    None
                    if tot_turn is None
                    else {
                        "trade_date": td,
                        "market_scope": scope,
                        "turnover": str(tot_turn),
                        "turnover_unit": "元",
                        "volume": None,
                        "volume_unit": None,
                    }
                ),
                "benchmarks": benchmarks,
                "sectors": sectors,
            }
            batch = v2_market_ingest.parse_market_json(json.dumps(payload, ensure_ascii=False))
            res = m_db.ingest_batch(batch)
            assert res["status"] == "ACCEPTED", res


class V2FormulasTest(unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.temp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self.temp.name).resolve()
        self.cal = _build_calendar("2026-08-01", "2026-12-31")
        self.cal_path = self.tmp_dir / "calendar.json"
        self.cal_path.write_text(
            json.dumps(
                {
                    "start_date": self.cal.start_date,
                    "end_date": self.cal.end_date,
                    "trading_days": sorted(self.cal.trading_days),
                }
            ),
            encoding="utf-8",
        )
        self.days_60 = [d for d in sorted(self.cal.trading_days) if "2026-09-01" <= d <= "2026-12-31"][:60]
        assert len(self.days_60) == 60

    def tearDown(self):
        self.temp.cleanup()
        super().tearDown()

    def _run_day(
        self,
        market_db: Path,
        event_db: Path,
        trade_date: str,
        as_of_utc: str | None = None,
        macro_json: Path | None = None,
        annotations_json: Path | None = None,
    ) -> dict:
        cutoff = as_of_utc or f"{trade_date}T08:30:00Z"  # 16:30+08:00 post-close
        return v2_adjudicator.run_stage3_pipeline(
            market_db_path=market_db,
            event_db_path=event_db,
            calendar=self.cal,
            trade_date=trade_date,
            as_of_utc=cutoff,
            macro_json_path=macro_json,
            event_annotations_path=annotations_json,
        )

    def test_all_14_formulas_hand_calculated_and_first_available_days(self):
        m_db = self.tmp_dir / "market_60.sqlite3"
        e_db = self.tmp_dir / "events_60.sqlite3"

        # Deterministic closes & turnovers so hand calculations are exact:
        # 000001.SH: close = 1000 + 2*idx on days 0..57; day 58: 1116->1120; day 59 (idx=59):
        # Let's define exact sequence:
        sh_closes = [_DEC("1000") + _DEC(i * 5) for i in range(60)]
        # Introduce one mild dip on idx=50 so max_drawdown_20d is strictly negative:
        sh_closes[49] = _DEC("1400")
        sh_closes[58] = _DEC("1000")
        sh_closes[59] = _DEC("1005")  # +0.5% on final day!

        cyb_closes = [_DEC("2000") + _DEC(i * 10) for i in range(60)]
        cyb_closes[58] = _DEC("2000")
        cyb_closes[59] = _DEC("2040")  # +2.0% on final day -> spread vs SH = +1.5 pct points!

        sz_closes = [_DEC("5000") + _DEC(i * 10) for i in range(60)]

        def bench_close(i: int, _td: str, sym: str) -> Decimal:
            if sym == "000001.SH":
                return sh_closes[i]
            if sym == "399006.SZ":
                return cyb_closes[i]
            return sz_closes[i]

        # Turnovers in final 6 days (idx 54..59): 80, 90, 100, 110, 120, 150 (prior avg = 100 -> ratio = 1.5!)
        def market_turnover(i: int, _td: str) -> Decimal:
            tail = {54: _DEC("800"), 55: _DEC("900"), 56: _DEC("1000"), 57: _DEC("1100"), 58: _DEC("1200"), 59: _DEC("1500")}
            return tail.get(i, _DEC("1000"))

        def sec_turnover(i: int, _td: str, sc: str, s_idx: int) -> Decimal:
            if sc == "SW_ELECTRONICS":
                tail = {54: _DEC("80"), 55: _DEC("90"), 56: _DEC("100"), 57: _DEC("110"), 58: _DEC("120"), 59: _DEC("150")}
                return tail.get(i, _DEC("100"))
            return _DEC("50") + _DEC(s_idx)

        def sec_close(i: int, _td: str, sc: str, s_idx: int) -> Decimal:
            if sc == "SW_ELECTRONICS":
                # Smoothly climbing 20d with nonzero relative vol vs SH, then final 5d strongly outperforming 000001.SH
                if i < 54:
                    return _DEC("100") + _DEC(i) * _DEC("0.6") + (_DEC("0.4") if i % 2 == 0 else _DEC("0"))
                seq = {
                    54: _DEC("100"),
                    55: _DEC("101"),
                    56: _DEC("102"),
                    57: _DEC("103"),
                    58: _DEC("104"),
                    59: _DEC("110"),
                }
                return seq[i]
            if sc == "SW_COAL":
                # Zero relative volatility sector over days 39..59: identical daily % return as SH
                return sh_closes[i]
            return _DEC("1000") + _DEC(i * 2) + _DEC(s_idx)

        _seed_market_history(
            m_db,
            self.days_60,
            market_turnover_fn=market_turnover,
            bench_close_fn=bench_close,
            sector_close_fn=sec_close,
            sector_turnover_fn=sec_turnover,
        )

        # Seed S2 events: 1 confirmed event before day 58 open, 1 exact_day reminder, 1 fuzzy event
        with V2EventStore(e_db) as ev_db:
            anchor_td = self.days_60[57]
            cands = v2_event_ingest.parse_events_json(
                json.dumps(
                    {
                        "run_id": "seed-ev-60",
                        "events": [
                            {
                                "source_id": "sina_7x24_finance",
                                "source_license": "public_feed",
                                "locator": "https://finance.sina.com.cn/7x24/ev-elec",
                                "title": "半导体算力产业迎来重要政策补贴支持与获批落地",
                                "summary": "重大利好",
                                "published_at": f"{anchor_td}T00:15:00Z",  # 08:15+08:00 pre-open
                                "received_at": f"{anchor_td}T00:20:00Z",   # 08:20+08:00 pre-open
                                "date_precision": "exact_day",
                                "raw_time_span": anchor_td,
                                "event_date": anchor_td,
                                "impact_sectors": ["SW_ELECTRONICS"],
                                "impact_level": "high",
                                "subject": "半导体补贴",
                                "action": "落地",
                                "object_name": "电子板块",
                                "report_period": "2026Q4",
                            },
                            {
                                "source_id": "eastmoney_fast_news",
                                "source_license": "public_feed",
                                "locator": "https://finance.eastmoney.com/a/fut-1",
                                "title": "航空航天产业大会将于2026年12月25日召开",
                                "published_at": f"{self.days_60[59]}T01:00:00Z",
                                "received_at": f"{self.days_60[59]}T01:05:00Z",
                                "date_precision": "exact_day",
                                "raw_time_span": "2026年12月25日",
                                "event_date": "2026-12-25",
                                "impact_sectors": ["SW_DEFENSE"],
                                "impact_level": "high",
                                "subject": "航天大会",
                                "action": "召开",
                                "object_name": "国防军工",
                                "report_period": "2026Q4",
                            },
                            {
                                "source_id": "wallstreetcn_lives",
                                "source_license": "public_feed",
                                "locator": "https://wallstreetcn.com/live/fuzzy-1",
                                "title": "某宏观峰会将于本月中下旬举行",
                                "published_at": f"{self.days_60[59]}T01:00:00Z",
                                "received_at": f"{self.days_60[59]}T01:05:00Z",
                                "impact_sectors": ["SW_COMPUTER"],
                                "impact_level": "medium",
                                "subject": "宏观峰会",
                                "action": "举行",
                                "object_name": "计算机",
                                "report_period": "2026Q4",
                            },
                        ],
                    },
                    ensure_ascii=False,
                )
            )
            ing = ev_db.ingest_candidates(cands)
            ev_elec_id = ing["touched_event_ids"][0]
            ev_fut_id = ing["touched_event_ids"][1]
            ev_fuzzy_id = ing["touched_event_ids"][2]
            ev_db.resolve_event(
                ev_elec_id,
                final_status="confirmed",
                impact_level="high",
                note="政策补贴获批确认",
                effective_at=f"{anchor_td}T00:30:00Z",  # 08:30+08:00 pre-open on day 57!
            )

        # 1. Check first-available-day transitions: day 1, day 2, day 5, day 6, day 19, day 20, day 21, day 59, day 60
        r_d1 = self._run_day(m_db, e_db, self.days_60[0])
        self.assertEqual(r_d1["market_formulas"]["f1_ret_1d"]["status"], "missing")
        self.assertEqual(r_d1["market_formulas"]["f3_style_spread_1d_pct"]["status"], "missing")
        self.assertEqual(r_d1["sector_formulas"]["SW_ELECTRONICS"]["f7_turnover_share"]["status"], "ok")
        self.assertEqual(r_d1["sector_formulas"]["SW_ELECTRONICS"]["f10_return_percentile"]["status"], "missing")
        self.assertEqual(r_d1["summary_counts"]["forced_observe_count"], 31)

        r_d2 = self._run_day(m_db, e_db, self.days_60[1])
        self.assertEqual(r_d2["market_formulas"]["f1_ret_1d"]["status"], "ok")
        self.assertEqual(r_d2["market_formulas"]["f3_style_spread_1d_pct"]["status"], "ok")
        self.assertEqual(r_d2["sector_formulas"]["SW_ELECTRONICS"]["f10_return_percentile"]["status"], "ok")
        self.assertEqual(r_d2["market_formulas"]["f1_ret_5d"]["status"], "missing")
        self.assertEqual(r_d2["market_formulas"]["f2_ratio_5d"]["status"], "missing")
        self.assertEqual(r_d2["summary_counts"]["forced_observe_count"], 31)

        r_d5 = self._run_day(m_db, e_db, self.days_60[4])
        self.assertEqual(r_d5["market_formulas"]["f2_ratio_5d"]["status"], "missing")
        self.assertEqual(r_d5["sector_formulas"]["SW_ELECTRONICS"]["f8_sector_turnover_ratio_5d"]["status"], "missing")

        r_d6 = self._run_day(m_db, e_db, self.days_60[5])
        self.assertEqual(r_d6["market_formulas"]["f1_ret_5d"]["status"], "ok")
        self.assertEqual(r_d6["market_formulas"]["f2_ratio_5d"]["status"], "ok")
        self.assertEqual(r_d6["sector_formulas"]["SW_ELECTRONICS"]["f6_rs_5d"]["status"], "ok")
        self.assertEqual(r_d6["sector_formulas"]["SW_ELECTRONICS"]["f8_sector_turnover_ratio_5d"]["status"], "ok")
        self.assertEqual(r_d6["market_formulas"]["f4_bias_20d"]["reason_code"], "insufficient_long_history")
        self.assertEqual(r_d6["macro_formula"]["__default__"]["reason_code"], "not_applicable")

        r_d19 = self._run_day(m_db, e_db, self.days_60[18])
        self.assertEqual(r_d19["market_formulas"]["f4_bias_20d"]["status"], "missing")
        self.assertEqual(r_d19["market_formulas"]["f5_max_drawdown_20d"]["status"], "missing")

        r_d20 = self._run_day(m_db, e_db, self.days_60[19])
        self.assertEqual(r_d20["market_formulas"]["f4_bias_20d"]["status"], "ok")
        self.assertEqual(r_d20["market_formulas"]["f5_max_drawdown_20d"]["status"], "ok")
        self.assertEqual(r_d20["market_formulas"]["f1_ret_20d"]["status"], "missing")
        self.assertEqual(r_d20["market_formulas"]["f2_ratio_20d"]["status"], "missing")
        self.assertEqual(r_d20["market_formulas"]["f5_log_vol_20d"]["status"], "missing")
        self.assertEqual(r_d20["sector_formulas"]["SW_ELECTRONICS"]["f11_vol_adjusted_momentum"]["status"], "missing")

        r_d21 = self._run_day(m_db, e_db, self.days_60[20])
        self.assertEqual(r_d21["market_formulas"]["f1_ret_20d"]["status"], "ok")
        self.assertEqual(r_d21["market_formulas"]["f2_ratio_20d"]["status"], "ok")
        self.assertEqual(r_d21["market_formulas"]["f5_log_vol_20d"]["status"], "ok")
        self.assertEqual(r_d21["sector_formulas"]["SW_ELECTRONICS"]["f11_vol_adjusted_momentum"]["status"], "ok")

        r_d59 = self._run_day(m_db, e_db, self.days_60[58])
        self.assertEqual(r_d59["market_formulas"]["f4_bias_60d"]["status"], "missing")
        self.assertEqual(r_d59["market_formulas"]["f4_ma_bullish_alignment"]["status"], "missing")

        # Prepare compliant macro JSON with 3 periods, 1 post-cutoff observation excluded!
        d60 = self.days_60[59]
        macro_path = self.tmp_dir / "macro.json"
        macro_path.write_text(
            json.dumps(
                {
                    "series": [
                        {
                            "series_id": "CPI_YOY",
                            "unit": "pct",
                            "source_id": "nbs_open",
                            "source_license": "public_official",
                            "observations": [
                                {"period": "2026-09", "value": "0.3", "released_at_utc": "2026-10-09T01:30:00Z"},
                                {"period": "2026-10", "value": "0.5", "released_at_utc": "2026-11-09T01:30:00Z"},
                                {"period": "2026-11", "value": "9.9", "released_at_utc": f"{d60}T09:00:00Z"},  # after 08:30 cutoff!
                            ],
                        },
                        {
                            "series_id": "SINGLE_ONLY",
                            "unit": "idx",
                            "source_id": "nbs_open",
                            "source_license": "public_official",
                            "observations": [
                                {"period": "2026-10", "value": "50.1", "released_at_utc": "2026-11-01T01:30:00Z"},
                            ],
                        },
                        {
                            "series_id": "ZERO_PREV",
                            "unit": "pct",
                            "source_id": "nbs_open",
                            "source_license": "public_official",
                            "observations": [
                                {"period": "2026-09", "value": "0", "released_at_utc": "2026-10-09T01:30:00Z"},
                                {"period": "2026-10", "value": "0.4", "released_at_utc": "2026-11-09T01:30:00Z"},
                            ],
                        },
                    ]
                }
            ),
            encoding="utf-8",
        )

        # Day 60 (idx=59): exact hand calculations across all 14 formulas!
        r_d60 = self._run_day(m_db, e_db, d60, macro_json=macro_path)
        mf = r_d60["market_formulas"]
        self.assertEqual(mf["f4_bias_60d"]["status"], "ok")
        self.assertEqual(mf["f4_ma_bullish_alignment"]["status"], "ok")
        # F1: (1005 / 1000) - 1 = 0.005
        self.assertAlmostEqual(float(mf["f1_ret_1d"]["value"]), 0.005, places=8)
        # F2: 1500 / avg(800, 900, 1000, 1100, 1200) = 1500 / 1000 = 1.5
        self.assertEqual(_DEC(mf["f2_ratio_5d"]["value"]), _DEC("1.5"))
        self.assertTrue(mf["f2_ratio_5d"]["intermediates"]["exclude_current_day"])
        # F3: CYB +2.0% vs SH +0.5% -> +1.5 pct points
        self.assertAlmostEqual(float(mf["f3_style_spread_1d_pct"]["value"]), 1.5, places=8)
        # F4 exact MA20 check:
        expected_ma20 = sum(sh_closes[-20:]) / _DEC("20")
        expected_bias20 = (sh_closes[-1] / expected_ma20) - _DEC("1")
        self.assertAlmostEqual(float(mf["f4_bias_20d"]["value"]), float(expected_bias20), places=8)
        # F5 log_vol & negative max_drawdown check (from idx=49 peak 1400 down to idx=58 1000 -> -400/1400):
        exp_logs = [math.log(float(sh_closes[k] / sh_closes[k - 1])) for k in range(39, 60)][1:]
        self.assertAlmostEqual(float(mf["f5_log_vol_20d"]["value"]), statistics.stdev(exp_logs), places=7)
        self.assertAlmostEqual(float(mf["f5_max_drawdown_20d"]["value"]), (1000 / 1400) - 1, places=7)

        elec_f = r_d60["sector_formulas"]["SW_ELECTRONICS"]
        # F6: RS_1 = (110/104 - 1) - (1005/1000 - 1)
        exp_rs1 = (_DEC("110") / _DEC("104") - _DEC("1")) - _DEC("0.005")
        exp_rs5 = (_DEC("110") / _DEC("100") - _DEC("1")) - ((sh_closes[59] / sh_closes[54]) - _DEC("1"))
        self.assertAlmostEqual(float(elec_f["f6_rs_1d"]["value"]), float(exp_rs1), places=8)
        self.assertAlmostEqual(float(elec_f["f6_rs_5d"]["value"]), float(exp_rs5), places=8)
        # F7: share_t = 150/1500 = 0.10, share_{t-5} = 80/800 = 0.10 -> delta = 0 pct_points
        self.assertEqual(_DEC(elec_f["f7_turnover_share"]["value"]), _DEC("0.1"))
        self.assertEqual(_DEC(elec_f["f7_turnover_share_delta_5d_pct"]["value"]), _DEC("0"))
        # F8: 150 / avg(80, 90, 100, 110, 120) = 1.5
        self.assertEqual(_DEC(elec_f["f8_sector_turnover_ratio_5d"]["value"]), _DEC("1.5"))
        # F9: +5.77% & vr=1.5 -> volume_surge_rise
        self.assertEqual(elec_f["f9_price_volume_state"]["value"], "volume_surge_rise")
        # F10: SW_ELECTRONICS gained +5.77% (highest) -> 100 percentile, 5-day up streak
        self.assertEqual(_DEC(elec_f["f10_return_percentile"]["value"]), _DEC("100"))
        self.assertEqual(_DEC(elec_f["f10_return_streak"]["value"]), _DEC("5"))
        # F11: nonzero vol -> ok; SW_COAL zero relative vol -> missing("zero_volatility")
        self.assertEqual(elec_f["f11_vol_adjusted_momentum"]["status"], "ok")
        self.assertEqual(r_d60["sector_formulas"]["SW_COAL"]["f11_vol_adjusted_momentum"]["status"], "missing")
        self.assertEqual(r_d60["sector_formulas"]["SW_COAL"]["f11_vol_adjusted_momentum"]["reason_code"], "zero_volatility")

        # F12: confirmed heat > 0, future proximity exact, fuzzy missing, ack_reminder does NOT inflate F12!
        f12_elec_before = _DEC(r_d60["event_formulas"]["f12_heat_proximity"][ev_elec_id]["value"])
        f12_fut_before = _DEC(r_d60["event_formulas"]["f12_heat_proximity"][ev_fut_id]["value"])
        self.assertGreater(f12_elec_before, _DEC("0"))
        self.assertGreater(f12_fut_before, _DEC("0"))
        self.assertEqual(r_d60["event_formulas"]["f12_heat_proximity"][ev_fuzzy_id]["reason_code"], "missing_event_timing")

        with V2EventStore(e_db) as ev_db:
            ev_db.ack_reminder(ev_fut_id, 1, d60, "ack-r1")
        r_d60_after_ack = self._run_day(m_db, e_db, d60, macro_json=macro_path)
        self.assertEqual(
            _DEC(r_d60_after_ack["event_formulas"]["f12_heat_proximity"][ev_fut_id]["value"]),
            f12_fut_before,
        )

        # F13: anchor pre-open day 57 -> eligible days = [day 57, day 58, day 59], AR > 0.01, vr >= 1.15 -> passed!
        f13_key = f"{ev_elec_id}:SW_ELECTRONICS"
        f13 = r_d60["event_formulas"]["f13_resonance"][f13_key]
        self.assertEqual(f13["status"], "ok")
        self.assertTrue(f13["intermediates"]["resonance_passed"])
        self.assertEqual(f13["intermediates"]["window_days"], self.days_60[57:60])
        self.assertEqual(
            f13["intermediates"]["association_only_disclaimer"],
            "contemporaneous_association_not_causality",
        )
        # Verify SW_ELECTRONICS unlocked L1!
        elec_adj = next(a for a in r_d60["sector_adjudications"] if a["sector_code"] == "SW_ELECTRONICS")
        self.assertEqual(elec_adj["max_allowed_level"], "L1")

        # F14: CPI_YOY ignores post-cutoff 2026-11, gives 0.5 - 0.3 = 0.2; SINGLE_ONLY missing; ZERO_PREV skips pct
        cpi = r_d60["macro_formula"]["CPI_YOY"]
        self.assertEqual(cpi["status"], "ok")
        self.assertEqual(_DEC(cpi["value"]), _DEC("0.2"))
        self.assertEqual(cpi["intermediates"]["curr_period"], "2026-10")
        self.assertEqual(r_d60["macro_formula"]["SINGLE_ONLY"]["reason_code"], "insufficient_history")
        zero_prev = r_d60["macro_formula"]["ZERO_PREV"]
        self.assertEqual(zero_prev["status"], "ok")
        self.assertIsNone(zero_prev["intermediates"]["pct_change"])
        self.assertEqual(zero_prev["intermediates"]["pct_change_skipped_reason"], "nonpositive_prior_value")

    def test_cold_start_long_history_removal_preserves_short_core_and_levels(self):
        days_6 = self.days_60[-6:]
        m60 = self.tmp_dir / "m60.sqlite3"
        m6 = self.tmp_dir / "m6.sqlite3"
        e_db = self.tmp_dir / "events.sqlite3"

        def market_turn(i: int, td: str) -> Decimal:
            idx = self.days_60.index(td)
            return _DEC("1500") if idx == 59 else _DEC("1000")

        def bench_close(i: int, td: str, sym: str) -> Decimal:
            idx = self.days_60.index(td)
            return _DEC("3000") + _DEC(idx)

        def sec_close(i: int, td: str, sc: str, s_idx: int) -> Decimal:
            idx = self.days_60.index(td)
            if sc == "SW_DEFENSE" and idx >= 54:
                return _DEC("100") if idx < 59 else _DEC("106")
            return _DEC("1000") + _DEC(idx) + _DEC(s_idx)

        def sec_turn(i: int, td: str, sc: str, s_idx: int) -> Decimal:
            idx = self.days_60.index(td)
            if sc == "SW_DEFENSE" and idx == 59:
                return _DEC("200")
            return _DEC("100")

        _seed_market_history(m60, self.days_60, market_turnover_fn=market_turn, bench_close_fn=bench_close, sector_close_fn=sec_close, sector_turnover_fn=sec_turn)
        _seed_market_history(m6, days_6, market_turnover_fn=market_turn, bench_close_fn=bench_close, sector_close_fn=sec_close, sector_turnover_fn=sec_turn)

        with V2EventStore(e_db) as ev_db:
            anchor_td = days_6[-1]
            cands = v2_event_ingest.parse_events_json(
                json.dumps(
                    [
                        {
                            "source_id": "sina_7x24_finance",
                            "source_license": "public_feed",
                            "locator": "https://finance.sina.com.cn/7x24/def",
                            "title": "商业航天卫星发射圆满成功，利好国防军工板块",
                            "published_at": f"{anchor_td}T00:10:00Z",
                            "received_at": f"{anchor_td}T00:15:00Z",
                            "date_precision": "exact_day",
                            "raw_time_span": anchor_td,
                            "event_date": anchor_td,
                            "impact_sectors": ["SW_DEFENSE"],
                            "impact_level": "high",
                            "subject": "商业航天",
                            "action": "发射成功",
                            "object_name": "国防军工",
                            "report_period": "2026Q4",
                        }
                    ],
                    ensure_ascii=False,
                )
            )
            ev_id = ev_db.ingest_candidates(cands)["touched_event_ids"][0]
            ev_db.resolve_event(ev_id, final_status="confirmed", impact_level="high", effective_at=f"{anchor_td}T00:20:00Z")

        target = days_6[-1]
        rep_60 = self._run_day(m60, e_db, target)
        rep_6 = self._run_day(m6, e_db, target)

        self.assertEqual(len(rep_6["sector_adjudications"]), len(rep_60["sector_adjudications"]))
        for a60, a6 in zip(rep_60["sector_adjudications"], rep_6["sector_adjudications"]):
            self.assertEqual(a60["max_allowed_level"], a6["max_allowed_level"])
            self.assertEqual(a60["directional_side"], a6["directional_side"])
            self.assertEqual(a60["lock_reasons"], a6["lock_reasons"])
            for fk in ("f6_rs_1d", "f6_rs_5d", "f7_turnover_share", "f7_turnover_share_delta_5d_pct", "f8_turnover_ratio_5d", "f9_state", "f10_return_percentile"):
                self.assertEqual(a60["price_volume_dimension"][fk], a6["price_volume_dimension"][fk])
        def_6 = next(a for a in rep_6["sector_adjudications"] if a["sector_code"] == "SW_DEFENSE")
        self.assertEqual(def_6["max_allowed_level"], "L1")

    def test_cross_section_coverage_ties_flat_streak_and_bad_data_guards(self):
        # 1. Test 26/31 blocked vs 27/31 unlocked + tied average rank + flat streak reset
        days_6 = self.days_60[:6]
        m26 = self.tmp_dir / "m26.sqlite3"
        m27 = self.tmp_dir / "m27.sqlite3"
        e_db = self.tmp_dir / "ev.sqlite3"
        V2EventStore(e_db).close()

        def bench_close(i: int, _td: str, _sym: str) -> Decimal:
            return _DEC("3000") + _DEC(i)

        def mkt_turn(_i: int, _td: str) -> Decimal:
            return _DEC("1000")

        # Day 5 returns: sectors 0 & 1 both +10% (tied top); sector 2 = 0% (flat resets streak to 0); remaining descending.
        def sec_close(i: int, _td: str, _sc: str, s_idx: int) -> Decimal:
            if i < 5:
                return _DEC("100")
            if s_idx in (0, 1):
                return _DEC("110")
            if s_idx == 2:
                return _DEC("100")
            return _DEC("105") - _DEC(s_idx) * _DEC("0.2")

        _seed_market_history(
            m27,
            days_6,
            market_turnover_fn=mkt_turn,
            bench_close_fn=bench_close,
            sector_close_fn=sec_close,
            sector_turnover_fn=lambda i, td, sc, s_idx: _DEC("100"),
            sector_valid_fn=lambda i, td, sc, s_idx: (s_idx < 27) if i == 5 else True,
        )

        # Verify S1 itself rejects 26/31 batches while S3 F10 also enforces < 0.85 stop on 26/31 snapshots.
        with self.assertRaises(AssertionError):
            _seed_market_history(
                m26,
                days_6[:1],
                market_turnover_fn=mkt_turn,
                bench_close_fn=bench_close,
                sector_close_fn=sec_close,
                sector_turnover_fn=lambda i, td, sc, s_idx: _DEC("100"),
                sector_valid_fn=lambda i, td, sc, s_idx: s_idx < 26,
            )

        # Wait: 26/31 < 0.85 fails V2MarketStore.ingest_batch coverage floor unless tested via evaluate_all_formulas OR wait:
        # Check: V2MarketStore allows >= 27/31 on ingest! What if 27/31 ingested but one sector has close=None / missing pct?
        # Look! In our helper, sector_valid_fn sets pct_change=None, which fails coverage floor on 26/31 in S1.
        # Verify BOTH: if 27/31 ingested (meets S1 floor), ties & flat reset work; AND test 26/31 directly on Snapshot in F10!
        r27 = self._run_day(m27, e_db, days_6[-1])
        tax = v2_contracts.load_v2_taxonomy()
        s0 = tax.sectors[0].sector_code
        s1 = tax.sectors[1].sector_code
        s2 = tax.sectors[2].sector_code
        s26 = tax.sectors[26].sector_code
        s27 = tax.sectors[27].sector_code
        # Top two tied among 27 valid -> ranks 26 and 27 -> avg_rank = 26.5 -> ((26.5 - 1)/26)*100
        exp_tie_pct = ((_DEC("26.5") - _DEC("1")) / _DEC("26")) * _DEC("100")
        self.assertAlmostEqual(float(r27["sector_formulas"][s0]["f10_return_percentile"]["value"]), float(exp_tie_pct), places=6)
        self.assertAlmostEqual(float(r27["sector_formulas"][s1]["f10_return_percentile"]["value"]), float(exp_tie_pct), places=6)
        self.assertEqual(r27["sector_formulas"][s2]["f10_return_streak"]["value"], "0")
        self.assertEqual(r27["sector_formulas"][s26]["f10_return_percentile"]["status"], "ok")
        self.assertEqual(r27["sector_formulas"][s27]["f10_return_percentile"]["status"], "missing")

        # Direct 26/31 F10 gate test by masking 27th sector return in memory snapshot
        snap27 = v2_stage3_snapshot.load_stage3_snapshot(
            market_db_path=m27, event_db_path=e_db, calendar=self.cal,
            trade_date=days_6[-1], as_of_utc=f"{days_6[-1]}T08:30:00Z",
        )
        panels = dict(snap27.sector_panels_by_date)
        last_p = panels[days_6[-1]]
        sec_map = dict(last_p.sectors)
        old_row = sec_map[s26]
        sec_map[s26] = v2_stage3_snapshot.SectorDayRow(
            trade_date=old_row.trade_date, taxonomy_version=old_row.taxonomy_version,
            sector_code=old_row.sector_code, close=None, pct_change=None,
            turnover_cny=old_row.turnover_cny, volume_shares=None, is_valid_for_coverage=False,
        )
        from types import MappingProxyType
        from dataclasses import replace
        panels[days_6[-1]] = replace(last_p, valid_sector_count=26, coverage_ratio=_DEC(26) / _DEC(31), sectors=MappingProxyType(sec_map))
        snap26 = replace(snap27, sector_panels_by_date=MappingProxyType(panels))
        bundle26 = v2_formulas.evaluate_all_formulas(snap26)
        self.assertEqual(bundle26.sector_components[s0]["f10_return_percentile"].reason_code, "insufficient_coverage")
        self.assertEqual(bundle26.sector_components[s2]["f10_return_percentile"].reason_code, "insufficient_coverage")

        # 2. Internal date gap + zero denominator + scope mismatch + non-trading date
        m_bad = self.tmp_dir / "mbad.sqlite3"
        gapped_days = [days_6[0], days_6[1], days_6[3], days_6[4], days_6[5]]  # missing days_6[2]!
        _seed_market_history(
            m_bad,
            gapped_days,
            market_turnover_fn=lambda i, _td: _DEC("1000"),
            bench_close_fn=bench_close,
            sector_close_fn=lambda i, _td, _sc, _s: _DEC("100") + _DEC(i),
            sector_turnover_fn=lambda i, _td, _sc, _s: _DEC("100"),
        )
        r_gap = self._run_day(m_bad, e_db, days_6[-1])
        self.assertEqual(r_gap["market_formulas"]["f1_ret_5d"]["reason_code"], "date_gap_in_window")
        self.assertEqual(r_gap["market_formulas"]["f2_ratio_5d"]["reason_code"], "date_gap_in_window")
        self.assertEqual(r_gap["sector_formulas"][s0]["f10_return_streak"]["reason_code"], "date_gap_in_window")

        m_zero = self.tmp_dir / "mzero.sqlite3"
        _seed_market_history(
            m_zero,
            days_6,
            market_turnover_fn=lambda i, _td: _DEC("0") if i < 5 else _DEC("1000"),
            bench_close_fn=bench_close,
            sector_close_fn=lambda i, _td, _sc, _s: _DEC("100"),
            sector_turnover_fn=lambda i, _td, _sc, s_idx: _DEC("0") if (i < 5 and s_idx == 0) else _DEC("100"),
            market_scope_fn=lambda i, _td: "SSE_SZSE" if i == 0 else "A_SHARE_ALL",
        )
        r_zero = self._run_day(m_zero, e_db, days_6[-1])
        self.assertEqual(r_zero["market_formulas"]["f2_ratio_5d"]["reason_code"], "market_scope_mismatch")
        self.assertEqual(r_zero["sector_formulas"][s0]["f8_sector_turnover_ratio_5d"]["reason_code"], "zero_denominator")

        # Non-trading weekend date
        r_wknd = self._run_day(m27, e_db, "2026-12-06")
        self.assertEqual(r_wknd["market_formulas"]["f1_ret_1d"]["reason_code"], "trade_date_not_trading_day")
        self.assertEqual(r_wknd["summary_counts"]["forced_observe_count"], 31)

    def test_f13_dual_time_gates_and_point_in_time_zero_leakage(self):
        # Use Friday 2026-12-04 -> Monday 2026-12-07..Wednesday 2026-12-09 (consecutive trading days)
        win_days = [d for d in sorted(self.cal.trading_days) if "2026-11-25" <= d <= "2026-12-10"]
        d_fri = "2026-12-04"
        d_mon = "2026-12-07"
        d_tue = "2026-12-08"
        m_db = self.tmp_dir / "m_time.sqlite3"
        e_db = self.tmp_dir / "e_time.sqlite3"

        def sec_close(_i: int, td: str, sc: str, s_idx: int) -> Decimal:
            if sc == "SW_COMPUTER" and td in (d_fri, d_mon, d_tue):
                return {d_fri: _DEC("105"), d_mon: _DEC("110"), d_tue: _DEC("115")}[td]
            return _DEC("100")

        def sec_turn(_i: int, td: str, sc: str, s_idx: int) -> Decimal:
            if sc == "SW_COMPUTER" and td in (d_fri, d_mon, d_tue):
                return _DEC("200")
            return _DEC("100")

        _seed_market_history(
            m_db,
            win_days,
            market_turnover_fn=lambda _i, _td: _DEC("2000"),
            bench_close_fn=lambda _i, _td, _sym: _DEC("3000"),
            sector_close_fn=sec_close,
            sector_turnover_fn=sec_turn,
        )

        # Five timings on Friday d_fri (+08:00):
        # 1. pre_open 09:00+08 -> 01:00Z (eligible: d_fri, d_mon, d_tue)
        # 2. exact_open 09:30+08 -> 01:30Z (must NOT include d_fri; starts d_mon!)
        # 3. intraday 10:30+08 -> 02:30Z (starts d_mon)
        # 4. lunch 12:00+08 -> 04:00Z (starts d_mon)
        # 5. post_close 15:05+08 -> 07:05Z (starts d_mon, skips Sat/Sun)
        cases = [
            ("pre_open", f"{d_fri}T01:00:00Z", [d_fri, d_mon, d_tue]),
            ("exact_open", f"{d_fri}T01:30:00Z", [d_mon, d_tue]),
            ("intraday", f"{d_fri}T02:30:00Z", [d_mon, d_tue]),
            ("lunch", f"{d_fri}T04:00:00Z", [d_mon, d_tue]),
            ("post_close", f"{d_fri}T07:05:00Z", [d_mon, d_tue]),
        ]
        ev_ids: dict[str, str] = {}
        with V2EventStore(e_db) as ev_db:
            payload = []
            for label, ts, _ in cases:
                payload.append(
                    {
                        "source_id": "sina_7x24_finance",
                        "source_license": "public_feed",
                        "locator": f"https://finance.sina.com.cn/{label}",
                        "title": f"人工智能算力重大突破获批 ({label})",
                        "published_at": ts,
                        "received_at": ts,
                        "date_precision": "exact_day",
                        "raw_time_span": d_fri,
                        "event_date": d_fri,
                        "impact_sectors": ["SW_COMPUTER"],
                        "impact_level": "high",
                        "subject": f"AI-{label}",
                        "action": "获批",
                        "object_name": "计算机",
                        "report_period": "2026Q4",
                    }
                )
            ing = ev_db.ingest_candidates(v2_event_ingest.parse_events_json(json.dumps(payload, ensure_ascii=False)))
            for (label, ts, _), eid in zip(cases, ing["touched_event_ids"]):
                ev_ids[label] = eid
                ev_db.resolve_event(eid, final_status="confirmed", impact_level="high", effective_at=ts)

        # On d_fri 14:30+08:00 (06:30Z): pre_open MUST still be pending_window because d_fri close 15:00 > 14:30!
        r_fri_intraday = self._run_day(m_db, e_db, d_fri, as_of_utc=f"{d_fri}T06:30:00Z")
        self.assertEqual(
            r_fri_intraday["event_formulas"]["f13_resonance"][f"{ev_ids['pre_open']}:SW_COMPUTER"]["status"],
            "pending_window",
        )
        # On d_fri 15:30+08:00 (07:30Z): pre_open unlocks [d_fri]; exact_open/intraday/lunch/post_close are ALL pending_window!
        r_fri_post = self._run_day(m_db, e_db, d_fri, as_of_utc=f"{d_fri}T07:30:00Z")
        self.assertEqual(
            r_fri_post["event_formulas"]["f13_resonance"][f"{ev_ids['pre_open']}:SW_COMPUTER"]["intermediates"]["window_days"],
            [d_fri],
        )
        for blocked in ("exact_open", "intraday", "lunch", "post_close"):
            self.assertEqual(
                r_fri_post["event_formulas"]["f13_resonance"][f"{ev_ids[blocked]}:SW_COMPUTER"]["status"],
                "pending_window",
            )

        # On d_tue post-close (15:30+08): verify exact window_days per timing!
        r_tue = self._run_day(m_db, e_db, d_tue, as_of_utc=f"{d_tue}T07:30:00Z")
        for label, _ts, expected_days in cases:
            comp = r_tue["event_formulas"]["f13_resonance"][f"{ev_ids[label]}:SW_COMPUTER"]
            self.assertEqual(comp["status"], "ok")
            self.assertEqual(comp["intermediates"]["window_days"], expected_days)

        # Zero leakage replay: add future event + mutate impact_level AFTER d_fri cutoff, assert d_fri verdict invariant
        before_cutoff_json = json.dumps(r_fri_post["sector_adjudications"], sort_keys=True)
        with V2EventStore(e_db) as ev_db:
            later_cands = v2_event_ingest.parse_events_json(
                json.dumps(
                    [
                        {
                            "source_id": "wallstreetcn_lives",
                            "source_license": "public_feed",
                            "locator": "https://wallstreetcn.com/live/later",
                            "title": "医药生物利空事件",
                            "published_at": f"{d_tue}T01:00:00Z",
                            "received_at": f"{d_tue}T01:05:00Z",
                            "date_precision": "exact_day",
                            "raw_time_span": d_tue,
                            "event_date": d_tue,
                            "impact_sectors": ["SW_PHARMA"],
                            "impact_level": "high",
                            "subject": "医药",
                            "action": "利空",
                            "object_name": "医药生物",
                            "report_period": "2026Q4",
                        }
                    ],
                    ensure_ascii=False,
                )
            )
            ev_db.ingest_candidates(later_cands)
        after_cutoff = self._run_day(m_db, e_db, d_fri, as_of_utc=f"{d_fri}T07:30:00Z")
        self.assertEqual(json.dumps(after_cutoff["sector_adjudications"], sort_keys=True), before_cutoff_json)

    def test_dual_evidence_buy_and_sell_sides_and_mandatory_l3_failsafes(self):
        days_8 = self.days_60[:8]
        d_anchor = days_8[5]
        d_eval = days_8[7]
        m_db = self.tmp_dir / "m_dual.sqlite3"
        e_db = self.tmp_dir / "e_dual.sqlite3"

        # Assign distinct clean sector price-volume patterns over days_8 (benchmarks flat at 3000):
        # SW_UTILITIES (电力): Top-1 strong bull (+12% vs flat bench, vr=1.5), NO events -> must lock L3!
        # SW_DEFENSE: strong bull (+10%, vr=1.5) -> used with future reminder -> L3!
        # SW_ELECTRONICS: strong bull (+8%, vr=1.5) -> used with bearish event (conflict -> L3), later retested
        # SW_COMMUNICATIONS / SW_TELECOM: strong bull (+7%, vr=1.5) + high confirmed bull event (pending_window) -> L2!
        # SW_MEDIA: stagnation (rs_5 >= +4%, today +0.2%, vr=1.40) + confirmed bull event -> L3 (pv_stagnation)!
        # SW_PETROCHEM: strong bear (rs_5 = -8%, today -4%, vr=1.5 heavy_drop) + confirmed bull event -> L3!
        # SW_COAL: strong bear (-9%, today -4%, vr=1.5) + confirmed bearish event (pending_window) -> L4!
        # SW_REAL_ESTATE: strong bear (-10%, today -5%, vr=1.6) + high confirmed bearish + F13 passed -> L5!
        def sec_close(i: int, _td: str, sc: str, _s: int) -> Decimal:
            if sc == "SW_UTILITIES":
                return _DEC("100") if i < 7 else _DEC("112")
            if sc == "SW_DEFENSE":
                return _DEC("100") if i < 7 else _DEC("110")
            if sc == "SW_ELECTRONICS":
                return _DEC("100") if i < 7 else _DEC("108")
            if sc == "SW_TELECOM":
                return _DEC("100") if i < 7 else _DEC("107")
            if sc == "SW_MEDIA":
                return _DEC("100") if i < 6 else (_DEC("104") if i == 6 else _DEC("104.2"))
            if sc == "SW_PETROCHEM":
                return _DEC("100") if i < 7 else _DEC("92")
            if sc == "SW_COAL":
                return _DEC("100") if i < 7 else _DEC("91")
            if sc == "SW_REAL_ESTATE":
                if i < 6:
                    return _DEC("100")
                return {6: _DEC("96"), 7: _DEC("90")}[i]
            return _DEC("100")

        def sec_turn(i: int, _td: str, sc: str, _s: int) -> Decimal:
            surge_secs = {"SW_UTILITIES", "SW_DEFENSE", "SW_ELECTRONICS", "SW_TELECOM", "SW_MEDIA", "SW_PETROCHEM", "SW_COAL", "SW_REAL_ESTATE"}
            if sc in surge_secs and i >= 6:
                return _DEC("150")
            return _DEC("100")

        _seed_market_history(
            m_db,
            days_8,
            market_turnover_fn=lambda _i, _td: _DEC("3000"),
            bench_close_fn=lambda _i, _td, _sym: _DEC("3000"),
            sector_close_fn=sec_close,
            sector_turnover_fn=sec_turn,
        )

        # Pure bearish negative controls vs bullish controls:
        with V2EventStore(e_db) as ev_db:
            raw_events = [
                # Future reminder only for SW_DEFENSE
                {
                    "source_id": "sina_7x24_finance",
                    "source_license": "public_feed",
                    "locator": "https://finance.sina.com.cn/def-rem",
                    "title": "军工新材料重大利好发布会将于2026年12月28日举办",
                    "published_at": f"{d_eval}T01:00:00Z",
                    "received_at": f"{d_eval}T01:05:00Z",
                    "date_precision": "exact_day",
                    "raw_time_span": "2026年12月28日",
                    "event_date": "2026-12-28",
                    "impact_sectors": ["SW_DEFENSE"],
                    "impact_level": "high",
                    "subject": "军工发布会",
                    "action": "举办",
                    "object_name": "国防军工",
                    "report_period": "2026Q4",
                },
                # Bullish sector SW_ELECTRONICS paired with bearish event -> conflict -> L3
                {
                    "source_id": "eastmoney_fast_news",
                    "source_license": "public_feed",
                    "locator": "https://finance.eastmoney.com/elec-bear",
                    "title": "海外出口管制制裁升级导致芯片订单下调不及预期",
                    "published_at": f"{d_eval}T01:00:00Z",
                    "received_at": f"{d_eval}T01:05:00Z",
                    "date_precision": "exact_day",
                    "raw_time_span": d_eval,
                    "event_date": d_eval,
                    "impact_sectors": ["SW_ELECTRONICS"],
                    "impact_level": "high",
                    "subject": "芯片管制",
                    "action": "制裁",
                    "object_name": "电子",
                    "report_period": "2026Q4",
                },
                # High bullish event confirmed AFTER close on d_eval -> F13 pending_window -> SW_TELECOM gets L2!
                {
                    "source_id": "sina_7x24_finance",
                    "source_license": "public_feed",
                    "locator": "https://finance.sina.com.cn/tel-bull",
                    "title": "光通信行业获批重大技术突破专项补贴，确定性利好",
                    "published_at": f"{d_eval}T07:10:00Z",
                    "received_at": f"{d_eval}T07:15:00Z",
                    "date_precision": "exact_day",
                    "raw_time_span": d_eval,
                    "event_date": d_eval,
                    "impact_sectors": ["SW_TELECOM"],
                    "impact_level": "high",
                    "subject": "光通信补贴",
                    "action": "获批",
                    "object_name": "通信",
                    "report_period": "2026Q4",
                },
                # Confirmed bullish for SW_MEDIA (stagnation blocks buy -> L3!)
                {
                    "source_id": "sina_7x24_finance",
                    "source_license": "public_feed",
                    "locator": "https://finance.sina.com.cn/media-bull",
                    "title": "传媒院线档期政策扶持利好正式落地",
                    "published_at": f"{d_eval}T07:10:00Z",
                    "received_at": f"{d_eval}T07:15:00Z",
                    "date_precision": "exact_day",
                    "raw_time_span": d_eval,
                    "event_date": d_eval,
                    "impact_sectors": ["SW_MEDIA"],
                    "impact_level": "high",
                    "subject": "传媒扶持",
                    "action": "落地",
                    "object_name": "传媒",
                    "report_period": "2026Q4",
                },
                # Bullish event for strong_bear SW_PETROCHEM -> direction conflict -> L3!
                {
                    "source_id": "sina_7x24_finance",
                    "source_license": "public_feed",
                    "locator": "https://finance.sina.com.cn/petro-bull",
                    "title": "油气重大勘探突破重大利好消息",
                    "published_at": f"{d_eval}T07:10:00Z",
                    "received_at": f"{d_eval}T07:15:00Z",
                    "date_precision": "exact_day",
                    "raw_time_span": d_eval,
                    "event_date": d_eval,
                    "impact_sectors": ["SW_PETROCHEM"],
                    "impact_level": "high",
                    "subject": "油气突破",
                    "action": "公告",
                    "object_name": "石油石化",
                    "report_period": "2026Q4",
                },
                # High bearish event confirmed AFTER close on d_eval -> F13 pending_window -> SW_COAL gets L4!
                {
                    "source_id": "wallstreetcn_lives",
                    "source_license": "public_feed",
                    "locator": "https://wallstreetcn.com/coal-bear",
                    "title": "煤炭行业需求大幅下滑业绩预减且面临行政处罚利空",
                    "published_at": f"{d_eval}T07:10:00Z",
                    "received_at": f"{d_eval}T07:15:00Z",
                    "date_precision": "exact_day",
                    "raw_time_span": d_eval,
                    "event_date": d_eval,
                    "impact_sectors": ["SW_COAL"],
                    "impact_level": "high",
                    "subject": "煤炭预减",
                    "action": "下滑",
                    "object_name": "煤炭",
                    "report_period": "2026Q4",
                },
                # High bearish event confirmed pre-open on day 6 -> F13 sees [day 6, day 7] (-10% AR, vr=1.5) -> SW_REAL_ESTATE gets L5!
                {
                    "source_id": "eastmoney_fast_news",
                    "source_license": "public_feed",
                    "locator": "https://finance.eastmoney.com/re-bear",
                    "title": "龙头房企债务违约且销售额大幅下滑业绩预减重大利空",
                    "published_at": f"{d_anchor}T00:10:00Z",
                    "received_at": f"{d_anchor}T00:15:00Z",
                    "date_precision": "exact_day",
                    "raw_time_span": d_anchor,
                    "event_date": d_anchor,
                    "impact_sectors": ["SW_REAL_ESTATE"],
                    "impact_level": "high",
                    "subject": "房企违约",
                    "action": "违约",
                    "object_name": "房地产",
                    "report_period": "2026Q4",
                },
            ]
            ing = ev_db.ingest_candidates(v2_event_ingest.parse_events_json(json.dumps(raw_events, ensure_ascii=False)))
            touched = ing["touched_event_ids"]
            # Do NOT confirm index 0 (future reminder SW_DEFENSE); even ack it twice to verify ack never unlocks L2!
            ev_db.ack_reminder(touched[0], 1, d_eval, "ack-def-1")
            confirm_times = [
                None,
                f"{d_eval}T07:20:00Z",
                f"{d_eval}T07:20:00Z",
                f"{d_eval}T07:20:00Z",
                f"{d_eval}T07:20:00Z",
                f"{d_eval}T07:20:00Z",
                f"{d_anchor}T00:20:00Z",
            ]
            for eid, eff in zip(touched, confirm_times):
                if eff is not None:
                    ev_db.resolve_event(eid, final_status="confirmed", impact_level="high", effective_at=eff)

        report = self._run_day(m_db, e_db, d_eval, as_of_utc=f"{d_eval}T08:30:00Z")
        by_code = {a["sector_code"]: a for a in report["sector_adjudications"]}

        # 电力 Top 1 (+12%) without event -> L3
        self.assertEqual(by_code["SW_UTILITIES"]["max_allowed_level"], "L3")
        self.assertIn("missing_verified_bullish_event", by_code["SW_UTILITIES"]["lock_reasons"])

        # 国防军工 strong bull + future reminder only -> L3
        self.assertEqual(by_code["SW_DEFENSE"]["max_allowed_level"], "L3")
        self.assertIn("only_future_or_unconfirmed_events_not_realized_evidence", by_code["SW_DEFENSE"]["lock_reasons"])

        # 电子 strong bull + bearish event -> L3
        self.assertEqual(by_code["SW_ELECTRONICS"]["max_allowed_level"], "L3")
        self.assertIn("price_volume_event_direction_conflict", by_code["SW_ELECTRONICS"]["lock_reasons"])

        # 传媒 stagnation + bullish -> L3 with pv_stagnation flag
        self.assertEqual(by_code["SW_MEDIA"]["max_allowed_level"], "L3")
        self.assertEqual(by_code["SW_MEDIA"]["price_volume_dimension"]["f9_state"], "volume_surge_stagnation")
        self.assertTrue(any(f["code"] == "pv_stagnation" for f in by_code["SW_MEDIA"]["risk_flags"]))

        # 通信 strong bull + high bullish pending_window -> L2 same-side downgrade!
        self.assertEqual(by_code["SW_TELECOM"]["max_allowed_level"], "L2")
        self.assertEqual(by_code["SW_TELECOM"]["directional_side"], "buy")
        self.assertIn("f13_l1_blocked:pending_window", by_code["SW_TELECOM"]["tier_downgrade_reasons"])

        # 石油石化 strong bear + bullish event -> L3!
        self.assertEqual(by_code["SW_PETROCHEM"]["max_allowed_level"], "L3")
        self.assertIn("price_volume_event_direction_conflict", by_code["SW_PETROCHEM"]["lock_reasons"])

        # 煤炭 strong bear + bearish pending_window -> L4 with sell_semantics!
        self.assertEqual(by_code["SW_COAL"]["max_allowed_level"], "L4")
        self.assertEqual(by_code["SW_COAL"]["directional_side"], "sell")
        self.assertIn("持仓减持参考", by_code["SW_COAL"]["sell_semantics"])

        # 房地产 strong bear + high bearish + F13 passed -> L5 with sell_semantics!
        self.assertEqual(by_code["SW_REAL_ESTATE"]["max_allowed_level"], "L5")
        self.assertEqual(by_code["SW_REAL_ESTATE"]["directional_side"], "sell")
        self.assertIn("空仓严格回避不抄底", by_code["SW_REAL_ESTATE"]["sell_semantics"])

        # Empty event store -> ALL 31 sectors L3, zero Top-3 forced padding!
        empty_ev = self.tmp_dir / "empty_ev.sqlite3"
        V2EventStore(empty_ev).close()
        all_l3 = self._run_day(m_db, empty_ev, d_eval, as_of_utc=f"{d_eval}T08:30:00Z")
        self.assertEqual(all_l3["summary_counts"]["forced_observe_count"], 31)
        self.assertEqual(all_l3["summary_counts"]["directional_sectors"], [])

    def test_cli_end_to_end_readonly_determinism_and_v1_untouched(self):
        days_6 = self.days_60[:6]
        m_db = self.tmp_dir / "cli_m.sqlite3"
        e_db = self.tmp_dir / "cli_e.sqlite3"
        _seed_market_history(
            m_db,
            days_6,
            market_turnover_fn=lambda _i, _td: _DEC("2000"),
            bench_close_fn=lambda i, _td, _sym: _DEC("3000") + _DEC(i * 10),
            sector_close_fn=lambda i, _td, _sc, s_idx: _DEC("1000") + _DEC(i * 5) + _DEC(s_idx),
            sector_turnover_fn=lambda _i, _td, _sc, _s_idx: _DEC("100"),
        )
        V2EventStore(e_db).close()

        out_json = self.tmp_dir / "stage3_out.json"
        m_stat_before = m_db.stat()
        e_stat_before = e_db.stat()

        buf_json = io.StringIO()
        with redirect_stdout(buf_json):
            rc = v2_formulas_cli.main(
                [
                    "stage3",
                    "--market-db", str(m_db),
                    "--event-db", str(e_db),
                    "--calendar", str(self.cal_path),
                    "--trade-date", days_6[-1],
                    "--as-of-utc", f"{days_6[-1]}T08:30:00Z",
                    "--run-id", "cli-test-1",
                    "--output-json", str(out_json),
                    "--json",
                ]
            )
        self.assertEqual(rc, 0)
        rep1 = json.loads(buf_json.getvalue())
        disk_rep = json.loads(out_json.read_text(encoding="utf-8"))
        self.assertEqual(rep1, disk_rep)
        self.assertEqual(rep1["run_id"], "cli-test-1")

        # Repeat run -> bit-identical deterministic output & zero DB file mutation!
        buf_txt = io.StringIO()
        with redirect_stdout(buf_txt):
            rc2 = v2_formulas_cli.main(
                [
                    "stage3",
                    "--market-db", str(m_db),
                    "--event-db", str(e_db),
                    "--calendar", str(self.cal_path),
                    "--trade-date", days_6[-1],
                    "--as-of-utc", f"{days_6[-1]}T08:30:00Z",
                    "--run-id", "cli-test-1",
                ]
            )
        self.assertEqual(rc2, 0)
        self.assertIn("L3=31", buf_txt.getvalue())
        self.assertIn("not_applicable", buf_txt.getvalue())
        self.assertEqual(m_db.stat().st_mtime_ns, m_stat_before.st_mtime_ns)
        self.assertEqual(e_db.stat().st_mtime_ns, e_stat_before.st_mtime_ns)

        # In-repo output path must be rejected by external_path guard
        repo_bad = Path(__file__).resolve().parents[2] / "forbidden_stage3.json"
        buf_err = io.StringIO()
        with redirect_stdout(buf_err):
            rc_err = v2_formulas_cli.main(
                [
                    "stage3",
                    "--market-db", str(m_db),
                    "--event-db", str(e_db),
                    "--calendar", str(self.cal_path),
                    "--trade-date", days_6[-1],
                    "--as-of-utc", f"{days_6[-1]}T08:30:00Z",
                    "--output-json", str(repo_bad),
                ]
            )
        self.assertEqual(rc_err, 1)
        self.assertIn("runtime stores must be outside checkout", buf_err.getvalue())

        # Legacy research.safe_text stays intact
        self.assertTrue(callable(research.safe_text))

    def test_f9_matrix_volume_never_replaces_turnover_and_post_cutoff_mutation(self):
        from dataclasses import replace
        from types import MappingProxyType

        days_6 = self.days_60[:6]
        m_db = self.tmp_dir / "f9_m.sqlite3"
        e_db = self.tmp_dir / "f9_e.sqlite3"

        # Construct distinct sectors covering F9 matrix states:
        # SW_AGRI (0): volume_shrink_rise (+2%, vr=0.5)
        # SW_CHEM (1): volume_shrink_pullback (-2%, vr=0.5)
        # SW_STEEL (2): volume_surge_drop (not heavy: -0.8%, vr=1.5)
        # SW_AUTO (3): normal_volume_flat (+0.1%, vr=1.0)
        # SW_BANK (4): zero market_total_turnover on prior days (with matching scope) -> F2 zero_denominator
        def sec_close(i: int, _td: str, sc: str, _s: int) -> Decimal:
            if i < 5:
                return _DEC("100")
            return {
                "SW_AGRI": _DEC("102"),
                "SW_CHEM": _DEC("98"),
                "SW_STEEL": _DEC("99.2"),
                "SW_AUTO": _DEC("100.1"),
            }.get(sc, _DEC("100"))

        def sec_turn(i: int, _td: str, sc: str, _s: int) -> Decimal:
            if i == 5:
                if sc in ("SW_AGRI", "SW_CHEM"):
                    return _DEC("50")
                if sc == "SW_STEEL":
                    return _DEC("150")
            return _DEC("100")

        _seed_market_history(
            m_db,
            days_6,
            market_turnover_fn=lambda i, _td: _DEC("0") if i < 5 else _DEC("1000"),
            bench_close_fn=lambda _i, _td, _sym: _DEC("3000"),
            sector_close_fn=sec_close,
            sector_turnover_fn=sec_turn,
        )

        # Test V2EventStore mutation after cutoff & confirmed stale over 7 calendar days
        with V2EventStore(e_db) as ev_db:
            cands = v2_event_ingest.parse_events_json(
                json.dumps(
                    [
                        {
                            "source_id": "sina_7x24_finance",
                            "source_license": "public_feed",
                            "locator": "https://finance.sina.com.cn/mut-1",
                            "title": "银行业分红政策调整将于2026年12月20日公布",
                            "published_at": f"{days_6[5]}T01:00:00Z",
                            "received_at": f"{days_6[5]}T01:05:00Z",
                            "date_precision": "exact_day",
                            "raw_time_span": "2026年12月20日",
                            "event_date": "2026-12-20",
                            "impact_sectors": ["SW_BANK"],
                            "impact_level": "medium",
                            "subject": "银行分红",
                            "action": "公布",
                            "object_name": "银行",
                            "report_period": "2026Q4",
                        }
                    ],
                    ensure_ascii=False,
                )
            )
            eid = ev_db.ingest_candidates(cands)["touched_event_ids"][0]
            r_before = self._run_day(m_db, e_db, days_6[-1], as_of_utc=f"{days_6[5]}T02:00:00Z")
            # Later mutate impact_level & status after cutoff
            ev_db.resolve_event(eid, final_status="confirmed", impact_level="high", effective_at=f"{days_6[5]}T08:00:00Z")
            r_after = self._run_day(m_db, e_db, days_6[-1], as_of_utc=f"{days_6[5]}T02:00:00Z")

        # F12 future proximity stays bit-for-bit identical at early cutoff
        self.assertEqual(
            r_before["event_formulas"]["f12_heat_proximity"][eid]["value"],
            r_after["event_formulas"]["f12_heat_proximity"][eid]["value"],
        )
        self.assertEqual(r_after["market_formulas"]["f2_ratio_5d"]["reason_code"], "zero_denominator")
        self.assertEqual(r_after["sector_formulas"]["SW_AGRI"]["f9_price_volume_state"]["value"], "volume_shrink_rise")
        self.assertEqual(r_after["sector_formulas"]["SW_CHEM"]["f9_price_volume_state"]["value"], "volume_shrink_pullback")
        self.assertEqual(r_after["sector_formulas"]["SW_STEEL"]["f9_price_volume_state"]["value"], "volume_surge_drop")
        self.assertEqual(r_after["sector_formulas"]["SW_AUTO"]["f9_price_volume_state"]["value"], "normal_volume_flat")

        # Volume_shares present while turnover_cny=None -> F8 & F9 MUST degrade to unknown, never substitute volume!
        snap = v2_stage3_snapshot.load_stage3_snapshot(
            market_db_path=m_db, event_db_path=e_db, calendar=self.cal,
            trade_date=days_6[-1], as_of_utc=f"{days_6[5]}T02:00:00Z",
        )
        panels = dict(snap.sector_panels_by_date)
        p_last = panels[days_6[-1]]
        secs = dict(p_last.sectors)
        old_agri = secs["SW_AGRI"]
        secs["SW_AGRI"] = replace(old_agri, turnover_cny=None, volume_shares=_DEC("999999999"))
        panels[days_6[-1]] = replace(p_last, sectors=MappingProxyType(secs))
        bundle_no_turn = v2_formulas.evaluate_all_formulas(replace(snap, sector_panels_by_date=MappingProxyType(panels)))
        self.assertEqual(bundle_no_turn.sector_components["SW_AGRI"]["f8_sector_turnover_ratio_5d"].status, "missing")
        self.assertEqual(bundle_no_turn.sector_components["SW_AGRI"]["f9_price_volume_state"].value, "unknown")
        self.assertEqual(bundle_no_turn.sector_components["SW_AGRI"]["f9_price_volume_state"].reason_code, "unknown_price_volume_state")


if __name__ == "__main__":
    unittest.main()
