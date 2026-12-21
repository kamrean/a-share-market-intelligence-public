"""Offline tests for F24 deterministic Observe-Only leader watchlist screening & red lines."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from market_intelligence import research
from market_intelligence.models import Invalid, instant
from market_intelligence.v2_contracts import load_v2_taxonomy, validate_v2_contracts
from market_intelligence.v3_calendar import build_builtin_v3_calendar
from market_intelligence.v3_contracts import validate_v3_contracts
from market_intelligence.v3_market_store import V3MarketStore
from market_intelligence.v3_watchlist import select_observe_watchlist, validate_watchlist_observe_only


def _all_sector_codes() -> tuple[str, ...]:
    return tuple(s.sector_code for s in load_v2_taxonomy().sectors)


def _ingest_day_with_constituents(
    mstore: V3MarketStore,
    *,
    trade_date: str,
    received_at: str,
    sector_close_map: dict[str, tuple[str, str]],
    constituents: list[dict[str, object]],
    origin_kind: str = "live_capture",
    record_kind: str = "formal",
    run_suffix: str = "d",
    supersedes_batch_id: str | None = None,
) -> str:
    codes = _all_sector_codes()
    bench = [
        {
            "symbol": sym,
            "open": "3400",
            "high": "3400",
            "low": "3400",
            "close": "3400",
            "prev_close": "3400",
            "pct_change": "0",
            "turnover_cny": "300000000000",
            "volume_shares": "10000000000",
            "ohlc_status": "obtained",
        }
        for sym in ("000001.SH", "399001.SZ", "399006.SZ")
    ]
    sectors = []
    for sc in codes:
        c, p = sector_close_map.get(sc, ("1000", "1000"))
        from decimal import Decimal

        pct_s = str(((Decimal(c) / Decimal(p)) - Decimal("1")) * Decimal("100"))
        sectors.append(
            {
                "sector_code": sc,
                "open": c,
                "high": c,
                "low": c,
                "close": c,
                "prev_close": p,
                "pct_change": pct_s,
                "turnover_cny": "10000000000",
                "volume_shares": "500000000",
                "ohlc_status": "obtained",
                "valuation_status": "obtained",
                "is_valid_for_coverage": True,
            }
        )
    if supersedes_batch_id is not None:
        r_rev = mstore.ingest_domain_batch(
            {
                "run_id": f"{record_kind}-{origin_kind}-{trade_date}-{run_suffix}-const",
                "record_kind": record_kind,
                "origin_kind": origin_kind,
                "domain": "constituents",
                "provider_id": "test",
                "source_id": "test_src",
                "source_license": "personal_local_table",
                "trade_date": trade_date,
                "received_at": received_at,
                "supersedes_batch_id": supersedes_batch_id,
                "constituents": constituents,
            }
        )
        return str(r_rev["batch_id"])
    res_list = mstore.ingest_domain_batches_atomic(
        [
            {
                "run_id": f"{record_kind}-{origin_kind}-{trade_date}-{run_suffix}-core",
                "record_kind": record_kind,
                "origin_kind": origin_kind,
                "domain": "core_daily",
                "provider_id": "test",
                "source_id": "test_src",
                "source_license": "personal_local_table",
                "trade_date": trade_date,
                "received_at": received_at,
                "market_summary": {"total_turnover_cny": "900000000000", "turnover_status": "obtained"},
                "benchmarks": bench,
                "sectors": sectors,
            },
            {
                "run_id": f"{record_kind}-{origin_kind}-{trade_date}-{run_suffix}-const",
                "record_kind": record_kind,
                "origin_kind": origin_kind,
                "domain": "constituents",
                "provider_id": "test",
                "source_id": "test_src",
                "source_license": "personal_local_table",
                "trade_date": trade_date,
                "received_at": received_at,
                "constituents": constituents,
            },
        ]
    )
    return str(res_list[1]["batch_id"])


class V3WatchlistTests(unittest.TestCase):
    def test_f24_5d_pit_unknown_states_liquidity_leading_zero_tiebreak_and_omission(self):
        with tempfile.TemporaryDirectory() as tmp:
            m_path = Path(tmp) / "v3_market.sqlite3"
            cal = build_builtin_v3_calendar()
            # 6 consecutive trading days (prev_d0 + 5 window days ending 2026-12-11)
            days = sorted(d for d in cal.trading_days if "2026-12-03" <= d <= "2026-12-11")[-6:]
            prev_d0 = days[0]
            w5 = days[1:]
            eval_td = w5[-1]
            eval_ts = f"{eval_td}T08:00:00Z"
            post_ts = f"{eval_td}T10:00:00Z"

            codes = list(_all_sector_codes())
            sc_buy = codes[0]
            sc_empty = codes[1]
            sc_l3 = codes[2]
            sc_rank4 = codes[3]

            with V3MarketStore(m_path, clock=lambda: instant(post_ts)) as mstore:
                for i, td in enumerate(days):
                    # Sector 5d return across w5 (from prev_d0=100 -> w5[-1]=105 => +5%):
                    sec_map = {
                        sc_buy: ("105" if i == 5 else "100", "100"),
                        sc_empty: ("105" if i == 5 else "100", "100"),
                        sc_l3: ("100", "100"),
                        sc_rank4: ("108" if i == 5 else "100", "100"),
                    }
                    # Base closes on prev_d0 = 10; on w5[-1]:
                    # 000001.SZ: +15% (RS=+0.10, highest!), avg turnover 2e9, mv 500e8 -> rank 1, leading zero preserved!
                    # 600036.SH: +12% (RS=+0.07), avg turnover 3e9, mv 800e8 -> rank 2
                    # 002371.SZ: +10% (RS=+0.05), avg turnover 1.5e9, mv 300e8 -> rank 3 (beats 601398 on mv)
                    # 601398.SH: +10% (RS=+0.05), avg turnover 1.5e9, mv 200e8 -> excluded by max_stocks=3
                    # 601988.SH: +20% but omitted is_st (stored as -1) on i==3 -> MUST be excluded!
                    # 300750.SZ: +20% but omitted is_suspended (-1) on i==5 -> MUST be excluded!
                    # 000002.SZ: +20% but is_st=True on i==4 -> excluded!
                    # 600519.SH: +20% but low avg turnover (1e8 < 5e8 threshold) -> excluded!
                    # 600000.SH: missing on i==2 (only 4 of 5 window days) -> excluded!
                    # 000858.SZ (in sc_empty): effective_to expired before eval_td or is_suspended=True -> sc_empty has 0 eligible!
                    # 000999.SZ (in sc_rank4 / sc_l3): eligible rows present, MUST NEVER render because rank4/L3 forbidden!
                    c_list: list[dict[str, object]] = [
                        {"sector_code": sc_buy, "ts_code": "000001.SZ", "stock_name": "平安银行", "effective_from": "2021-01-01", "close": "11.5" if i == 5 else "10", "prev_close": "10", "turnover_cny": "2000000000", "float_mv_cny": "50000000000", "is_st": False, "is_suspended": False},
                        {"sector_code": sc_buy, "ts_code": "600036.SH", "stock_name": "招商银行", "effective_from": "2021-01-01", "close": "11.2" if i == 5 else "10", "prev_close": "10", "turnover_cny": "3000000000", "float_mv_cny": "80000000000", "is_st": False, "is_suspended": False},
                        {"sector_code": sc_buy, "ts_code": "002371.SZ", "stock_name": "北方华创", "effective_from": "2021-01-01", "close": "11.0" if i == 5 else "10", "prev_close": "10", "turnover_cny": "1500000000", "float_mv_cny": "30000000000", "is_st": False, "is_suspended": False},
                        {"sector_code": sc_buy, "ts_code": "601398.SH", "stock_name": "工商银行", "effective_from": "2021-01-01", "close": "11.0" if i == 5 else "10", "prev_close": "10", "turnover_cny": "1500000000", "float_mv_cny": "20000000000", "is_st": False, "is_suspended": False},
                        {"sector_code": sc_buy, "ts_code": "300750.SZ", "stock_name": "宁德时代", "effective_from": "2021-01-01", "close": "12.0" if i == 5 else "10", "prev_close": "10", "turnover_cny": "2000000000", "float_mv_cny": "90000000000", "is_st": False, **({} if i == 5 else {"is_suspended": False})},
                        {"sector_code": sc_buy, "ts_code": "000002.SZ", "stock_name": "万科A", "effective_from": "2021-01-01", "close": "12.0" if i == 5 else "10", "prev_close": "10", "turnover_cny": "2000000000", "float_mv_cny": "40000000000", "is_st": (i == 4), "is_suspended": False},
                        {"sector_code": sc_buy, "ts_code": "600519.SH", "stock_name": "低流动性样本", "effective_from": "2021-01-01", "close": "12.0" if i == 5 else "10", "prev_close": "10", "turnover_cny": "100000000", "float_mv_cny": "90000000000", "is_st": False, "is_suspended": False},
                        {"sector_code": sc_buy, "ts_code": "601988.SH", "stock_name": "未知ST状态", "effective_from": "2021-01-01", "close": "12.0" if i == 5 else "10", "prev_close": "10", "turnover_cny": "2000000000", "float_mv_cny": "90000000000", **({} if i == 3 else {"is_st": False}), "is_suspended": False},
                        {"sector_code": sc_empty, "ts_code": "000858.SZ", "stock_name": "停牌淘汰", "effective_from": "2021-01-01", "close": "11.0", "prev_close": "10", "turnover_cny": "2000000000", "float_mv_cny": "90000000000", "is_st": False, "is_suspended": True},
                        {"sector_code": sc_l3, "ts_code": "600001.SH", "stock_name": "L3禁入", "effective_from": "2021-01-01", "close": "11.0", "prev_close": "10", "turnover_cny": "2000000000", "float_mv_cny": "50000000000", "is_st": False, "is_suspended": False},
                        {"sector_code": sc_rank4, "ts_code": "600002.SH", "stock_name": "第四名禁入", "effective_from": "2021-01-01", "close": "12.0", "prev_close": "10", "turnover_cny": "2000000000", "float_mv_cny": "50000000000", "is_st": False, "is_suspended": False},
                    ]
                    if i != 2:
                        c_list.append(
                            {"sector_code": sc_buy, "ts_code": "600000.SH", "stock_name": "浦发银行_缺日", "effective_from": "2021-01-01", "close": "12.0" if i == 5 else "10", "prev_close": "10", "turnover_cny": "2000000000", "float_mv_cny": "50000000000", "is_st": False, "is_suspended": False}
                        )
                    b_id = _ingest_day_with_constituents(
                        mstore,
                        trade_date=td,
                        received_at=f"{td}T08:00:00Z",
                        sector_close_map=sec_map,
                        constituents=c_list,
                    )
                    # Post-cutoff revision received AFTER eval_ts flipping 000001.SZ to ST=True MUST NOT leak at eval_ts!
                    if td == eval_td:
                        rev_list = [dict(x) for x in c_list]
                        rev_list[0]["is_st"] = True
                        _ingest_day_with_constituents(
                            mstore,
                            trade_date=td,
                            received_at=post_ts,
                            sector_close_map=sec_map,
                            constituents=rev_list,
                            origin_kind="revision",
                            run_suffix="rev",
                            supersedes_batch_id=b_id,
                        )

            sector_rows = [
                {"sector_code": sc_buy, "in_top3": True, "top3_rank": 1, "final_level": "L1", "directional_side": "buy"},
                {"sector_code": sc_empty, "in_top3": True, "top3_rank": 2, "final_level": "L2", "directional_side": "buy"},
                {"sector_code": sc_l3, "in_top3": False, "top3_rank": None, "final_level": "L3", "directional_side": "observe"},
                {"sector_code": sc_rank4, "in_top3": False, "top3_rank": None, "final_level": "L2", "directional_side": "buy"},
            ]

            res = select_observe_watchlist(
                sector_rows=sector_rows,
                trade_date=eval_td,
                as_of_utc=eval_ts,
                market_store=m_path,
                min_avg_daily_turnover_cny="500000000",
                record_kind="formal",
                calendar=cal,
            )

            self.assertEqual(res["target_block"], "block_5_top3_signals_watchlist")
            self.assertEqual(res["mode"], "observe_only")
            self.assertEqual(res["status"], "partial")
            self.assertEqual(len(res["rendered_blocks"]), 1)
            blk = res["rendered_blocks"][0]
            self.assertEqual(blk["sector_code"], sc_buy)
            self.assertEqual(
                [x["stock_code_6"] for x in blk["items"]],
                ["000001", "600036", "002371"],
            )
            self.assertEqual([x["ts_code"] for x in blk["items"]], ["000001.SZ", "600036.SH", "002371.SZ"])
            self.assertEqual(blk["items"][0]["stock_rs_5d"], "0.1")

            # Disqualified sc_empty omitted from rendered_blocks and flagged missing_constituent_data privately
            self.assertEqual(res["sector_results"][sc_empty]["status"], "missing")
            self.assertEqual(res["sector_results"][sc_empty]["reason_code"], "missing_constituent_data")
            self.assertNotIn(sc_l3, res["sector_results"])
            self.assertNotIn(sc_rank4, res["sector_results"])

            # At post-cutoff timestamp, the revision marks 000001.SZ as is_st=True -> excluded!
            res_post = select_observe_watchlist(
                sector_rows=sector_rows,
                trade_date=eval_td,
                as_of_utc=post_ts,
                market_store=m_path,
                min_avg_daily_turnover_cny="500000000",
                record_kind="formal",
                calendar=cal,
            )
            self.assertEqual([x["stock_code_6"] for x in res_post["rendered_blocks"][0]["items"]], ["600036", "002371", "601398"])

            # Explicit threshold rules: None omits cleanly, <=0 / bool / float fail closed
            no_thr = select_observe_watchlist(
                sector_rows=sector_rows,
                trade_date=eval_td,
                as_of_utc=eval_ts,
                market_store=m_path,
                min_avg_daily_turnover_cny=None,
                record_kind="formal",
                calendar=cal,
            )
            self.assertEqual(no_thr["status"], "missing")
            self.assertEqual(no_thr["rendered_blocks"], [])
            for bad_thr in ("0", "-100", True, 100.5):
                with self.assertRaises(Invalid):
                    select_observe_watchlist(
                        sector_rows=sector_rows,
                        trade_date=eval_td,
                        as_of_utc=eval_ts,
                        market_store=m_path,
                        min_avg_daily_turnover_cny=bad_thr,
                        record_kind="formal",
                        calendar=cal,
                    )

    def test_f24_observe_only_validator_red_lines_and_v1_v2_isolation(self):
        codes = list(_all_sector_codes())
        valid_item = {
            "ts_code": "000001.SZ",
            "stock_code_6": "000001",
            "stock_name": "平安银行",
            "sector_code": codes[0],
            "latest_close": "11.5",
            "daily_pct_change": "5",
            "stock_ret_5d": "0.15",
            "stock_rs_5d": "0.1",
            "avg_turnover_5d_cny": "2000000000",
            "float_mv_cny": "50000000000",
            "objective_note": "5日超额0.1（仅观察）",
        }
        valid_block = {
            "block": "block_5_top3_signals_watchlist",
            "sector_code": codes[0],
            "sector_name_zh": "银行",
            "top3_rank": 1,
            "sector_level": "L1",
            "sector_side": "buy",
            "mode": "observe_only",
            "items": [valid_item],
        }
        validate_watchlist_observe_only({"rendered_blocks": [valid_block]})

        # Forbidden L3 / rank 4 / wrong block / wrong mode / extra fields / buy-sell / L1 stock rating / benchmark code
        bad_payloads = [
            {"rendered_blocks": [dict(valid_block, sector_level="L3")]},
            {"rendered_blocks": [dict(valid_block, sector_level="L1", sector_side="sell")]},
            {"rendered_blocks": [dict(valid_block, top3_rank=4)]},
            {
                "rendered_blocks": [
                    valid_block,
                    dict(valid_block, sector_code=codes[1], sector_name_zh="证券", top3_rank=1, items=[dict(valid_item, sector_code=codes[1])]),
                ]
            },
            {"record_kind": "formal", "replay_tag": "backfill_assisted_replay", "rendered_blocks": [valid_block]},
            {"rendered_blocks": [dict(valid_block, block="block_3_today_events")]},
            {"rendered_blocks": [dict(valid_block, mode="auto_trade")]},
            {"rendered_blocks": [dict(valid_block, items=[{**valid_item, "target_price": "15.0"}])]},
            {"rendered_blocks": [dict(valid_block, items=[{**valid_item, "objective_note": "个股 L1 强烈建议买入"}])]},
            {"rendered_blocks": [dict(valid_block, items=[{**valid_item, "objective_note": "目标价15止损10"}])]},
            {"rendered_blocks": [dict(valid_block, items=[{**valid_item, "objective_note": "target price 15"}])]},
            {"rendered_blocks": [dict(valid_block, items=[{**valid_item, "latest_close": "https://evil.com"}])]},
            {"rendered_blocks": [dict(valid_block, items=[{**valid_item, "stock_name": "news.example.com"}])]},
            {"rendered_blocks": [dict(valid_block, items=[{**valid_item, "stock_name": "平安600519"}])]},
            {"rendered_blocks": [dict(valid_block, items=[{**valid_item, "stock_name": "https://leak.com"}])]},
            {"rendered_blocks": [dict(valid_block, items=[valid_item, {**valid_item, "ts_code": "000001", "stock_code_6": "000001"}])]},
            {"rendered_blocks": [dict(valid_block, items=[{**valid_item, "ts_code": "000001.SH", "stock_code_6": "000001"}])]},
            {"rendered_blocks": [dict(valid_block, items=[dict(valid_item, ts_code=f"60000{i}.SH", stock_code_6=f"60000{i}") for i in range(4)])]},
        ]
        for bad in bad_payloads:
            with self.assertRaises(Invalid):
                validate_watchlist_observe_only(bad)

        # Non-bool in_top3 (including int 0!) MUST fail closed
        with tempfile.TemporaryDirectory() as tmp_in:
            with self.assertRaises(Invalid):
                select_observe_watchlist(
                    sector_rows=[{"sector_code": codes[0], "in_top3": 0, "top3_rank": 1, "final_level": "L1", "directional_side": "buy"}],
                    trade_date="2026-12-11",
                    as_of_utc="2026-12-11T08:00:00Z",
                    market_store=Path(tmp_in) / "unused.sqlite3",
                )

        # Replay data, conflicted aliases, and poisoned DB stock_name MUST fail closed in formal Block 5
        with tempfile.TemporaryDirectory() as tmp2:
            m2 = Path(tmp2) / "v3_m_p1.sqlite3"
            cal = build_builtin_v3_calendar()
            days = sorted(d for d in cal.trading_days if "2026-12-03" <= d <= "2026-12-11")[-6:]
            prev_d0, w5 = days[0], days[1:]
            eval_td = w5[-1]
            with V3MarketStore(m2, clock=lambda: instant(f"{eval_td}T10:00:00Z")) as ms:
                for idx_d, td in enumerate(days):
                    is_backfill = idx_d == len(days) - 1
                    c_rows = [
                        {"sector_code": codes[0], "ts_code": "000001.SZ", "stock_name": "平安银行", "effective_from": "2021-01-01", "close": "11" if idx_d == 5 else "10", "turnover_cny": "2000000000", "float_mv_cny": "50000000000", "is_st": True if idx_d == 2 else False, "is_suspended": False},
                        {"sector_code": codes[0], "ts_code": "000001.sz", "stock_name": "平安别名", "effective_from": "2021-01-01", "close": "11" if idx_d == 5 else "10", "turnover_cny": "2000000000", "float_mv_cny": "50000000000", "is_st": False, "is_suspended": False},
                        {"sector_code": codes[0], "ts_code": "000002", "stock_name": "万科裸码", "effective_from": "2021-01-01", "close": "12" if idx_d == 5 else "10", "turnover_cny": "2000000000", "float_mv_cny": "50000000000", "is_st": False, "is_suspended": False},
                        {"sector_code": codes[0], "ts_code": "000002.SZ", "stock_name": "万科后缀", "effective_from": "2021-01-01", "close": "12" if idx_d == 5 else "10", "turnover_cny": "2000000000", "float_mv_cny": "50000000000", "is_st": False, "is_suspended": False},
                        {"sector_code": codes[0], "ts_code": "600036.SH", "stock_name": "招行600519", "effective_from": "2021-01-01", "close": "10.5", "turnover_cny": "2000000000", "float_mv_cny": "50000000000", "is_st": False, "is_suspended": False},
                    ]
                    _ingest_day_with_constituents(
                        ms,
                        trade_date=td,
                        received_at=f"{td}T08:00:00Z" if not is_backfill else "2026-12-15T08:00:00Z",
                        sector_close_map={codes[0]: ("105" if idx_d == 5 else "100", "100")},
                        constituents=c_rows,
                        origin_kind="historical_backfill" if is_backfill else "live_capture",
                    )
            sec_top = [{"sector_code": codes[0], "in_top3": True, "top3_rank": 1, "final_level": "L1", "directional_side": "buy"}]
            with self.assertRaises(Invalid):
                select_observe_watchlist(
                    sector_rows=sec_top,
                    trade_date=eval_td,
                    as_of_utc=f"{eval_td}T08:00:00Z",
                    market_store=m2,
                    min_avg_daily_turnover_cny="500000000",
                    record_kind="formal",
                    allow_backfill_replay=True,
                    calendar=cal,
                )
            # Replay partition succeeds explicitly only if stock_name is safe, and still excludes aliases 000001 & 000002!
            with self.assertRaises(Invalid):
                select_observe_watchlist(
                    sector_rows=sec_top,
                    trade_date=eval_td,
                    as_of_utc=f"{eval_td}T08:00:00Z",
                    market_store=m2,
                    min_avg_daily_turnover_cny="500000000",
                    record_kind="replay",
                    allow_backfill_replay=True,
                    calendar=cal,
                )
            with V3MarketStore(m2, clock=lambda: instant(f"{eval_td}T10:00:00Z")) as ms:
                # Re-ingest clean replay with valid 600036.SH stock_name on another sector codes[1] to verify positive replay + alias exclusion
                for idx_d, td in enumerate(days):
                    _ingest_day_with_constituents(
                        ms,
                        trade_date=td,
                        received_at=f"{td}T08:00:00Z" if idx_d < len(days) - 1 else "2026-12-15T08:00:00Z",
                        sector_close_map={codes[1]: ("105" if idx_d == 5 else "100", "100")},
                        constituents=[
                            {"sector_code": codes[1], "ts_code": "000001.SZ", "stock_name": "平安银行", "effective_from": "2021-01-01", "close": "11" if idx_d == 5 else "10", "turnover_cny": "2000000000", "float_mv_cny": "50000000000", "is_st": True if idx_d == 2 else False, "is_suspended": False},
                            {"sector_code": codes[1], "ts_code": "000001.sz", "stock_name": "平安别名", "effective_from": "2021-01-01", "close": "11" if idx_d == 5 else "10", "turnover_cny": "2000000000", "float_mv_cny": "50000000000", "is_st": False, "is_suspended": False},
                            {"sector_code": codes[1], "ts_code": "000002", "stock_name": "万科裸码", "effective_from": "2021-01-01", "close": "12" if idx_d == 5 else "10", "turnover_cny": "2000000000", "float_mv_cny": "50000000000", "is_st": False, "is_suspended": False},
                            {"sector_code": codes[1], "ts_code": "000002.SZ", "stock_name": "万科后缀", "effective_from": "2021-01-01", "close": "12" if idx_d == 5 else "10", "turnover_cny": "2000000000", "float_mv_cny": "50000000000", "is_st": False, "is_suspended": False},
                            {"sector_code": codes[1], "ts_code": "600036.SH", "stock_name": "招商银行", "effective_from": "2021-01-01", "close": "10.5", "turnover_cny": "2000000000", "float_mv_cny": "50000000000", "is_st": False, "is_suspended": False},
                        ],
                        origin_kind="historical_backfill" if idx_d == len(days) - 1 else "live_capture",
                        run_suffix="clean_replay",
                    )
            rep_res = select_observe_watchlist(
                sector_rows=[{"sector_code": codes[1], "in_top3": True, "top3_rank": 1, "final_level": "L1", "directional_side": "buy"}],
                trade_date=eval_td,
                as_of_utc=f"{eval_td}T08:00:00Z",
                market_store=m2,
                min_avg_daily_turnover_cny="500000000",
                record_kind="replay",
                allow_backfill_replay=True,
                calendar=cal,
            )
            self.assertEqual(rep_res["replay_tag"], "backfill_assisted_replay")
            self.assertEqual([x["stock_code_6"] for x in rep_res["rendered_blocks"][0]["items"]], ["600036"])
            # Check prev_d0 ref is captured when window_5[0] lacks prev_close
            m3 = Path(tmp2) / "v3_m_d0.sqlite3"
            with V3MarketStore(m3, clock=lambda: instant(f"{eval_td}T10:00:00Z")) as ms3:
                for idx_d, td in enumerate(days):
                    c_row = {
                        "sector_code": codes[0],
                        "ts_code": "600036.SH",
                        "stock_name": "招商银行",
                        "effective_from": "2021-01-01",
                        "close": "11" if idx_d == 5 else "10",
                        "turnover_cny": "2000000000",
                        "float_mv_cny": "50000000000",
                        "is_st": False,
                        "is_suspended": False,
                    }
                    _ingest_day_with_constituents(
                        ms3,
                        trade_date=td,
                        received_at=f"{td}T08:00:00Z",
                        sector_close_map={codes[0]: ("105" if idx_d == 5 else "100", "100")},
                        constituents=[c_row],
                    )
            d0_res = select_observe_watchlist(
                sector_rows=sec_top,
                trade_date=eval_td,
                as_of_utc=f"{eval_td}T08:00:00Z",
                market_store=m3,
                min_avg_daily_turnover_cny="500000000",
                record_kind="formal",
                calendar=cal,
            )
            ref_dates = {(r.get("trade_date"), r.get("domain")) for r in d0_res["sector_results"][codes[0]]["input_refs"]}
            self.assertIn((prev_d0, "constituents"), ref_dates)
            self.assertIn((prev_d0, "core_daily"), ref_dates)

        # L3 or rank4 claiming in_top3 in input rows MUST fail upfront
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(Invalid):
                select_observe_watchlist(
                    sector_rows=[{"sector_code": codes[0], "in_top3": True, "top3_rank": 1, "final_level": "L3", "directional_side": "observe"}],
                    trade_date="2026-12-11",
                    as_of_utc="2026-12-11T08:00:00Z",
                    market_store=Path(tmp) / "unused.sqlite3",
                )

        # V1/V2 zero regression
        validate_v2_contracts()
        validate_v3_contracts()
        with self.assertRaises(Invalid):
            research.safe_text("建议买入", "claim")
