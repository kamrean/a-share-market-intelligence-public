"""Offline unit & adversarial negative tests for V3-S1 market store, Strategy 1 collector, and history."""

from __future__ import annotations

from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from market_intelligence import v3_market_store
from market_intelligence.models import Invalid, digest, instant
from market_intelligence.v2_market_ingest import parse_market_json
from market_intelligence.v2_market_store import V2MarketStore
from market_intelligence.v2_contracts import load_v2_taxonomy
from market_intelligence.v3_calendar import build_builtin_v3_calendar
from market_intelligence.v3_history import (
    backfill_market_history,
    history_gap_report,
    import_local_history_json,
    import_local_macro_csv,
)
from market_intelligence.v3_market_collect import (
    collect_market_day,
    parse_akshare_macro_payload,
    parse_akshare_margin_flow_payload,
    parse_akshare_sw_l1_payload,
    run_akshare_subprocess,
    sanitize_akshare_child_env,
)
from market_intelligence.v3_market_store import DATABASE_LIMIT, MAX_PAGE_COUNT, V3MarketStore


def _make_full_sectors(*, close: str = "2000", pct: str = "1.20", turnover_cny: str = "10000000000") -> list[dict]:
    tax = load_v2_taxonomy()
    return [
        {
            "sector_code": s.sector_code,
            "open": "1980",
            "high": "2020",
            "low": "1975",
            "close": close,
            "prev_close": "1976",
            "pct_change": pct,
            "turnover_cny": turnover_cny,
            "volume_shares": "500000000",
            "pe_ttm": "28.5",
            "pb": "2.4",
            "ohlc_status": "obtained",
            "valuation_status": "obtained",
            "is_valid_for_coverage": True,
        }
        for s in tax.sectors
    ]


def _make_benchmarks(*, close: str = "3400", pct: str = "0.80") -> list[dict]:
    return [
        {
            "symbol": sym,
            "open": "3380",
            "high": "3410",
            "low": "3370",
            "close": close,
            "prev_close": "3373",
            "pct_change": pct,
            "turnover_cny": "300000000000",
            "volume_shares": "10000000000",
            "ohlc_status": "obtained",
        }
        for sym in ("000001.SH", "399001.SZ", "399006.SZ")
    ]


def _make_tushare_payloads(*, trade_date: str) -> dict[str, bytes]:
    td_comp = trade_date.replace("-", "")
    tax = load_v2_taxonomy()
    idx_items = [
        [sym, td_comp, 3380.0, 3410.0, 3370.0, 3400.0, 3373.0, 0.80, 100000000.0, 300000000.0]
        for sym in ("000001.SH", "399001.SZ", "399006.SZ")
    ]
    idx_body = json.dumps(
        {
            "code": 0,
            "msg": "",
            "data": {
                "fields": ["ts_code", "trade_date", "open", "high", "low", "close", "pre_close", "pct_chg", "vol", "amount"],
                "items": idx_items,
            },
        }
    ).encode("utf-8")

    # Total SW turnover = 31 * 300,000 * 10000 = 930B CNY
    sw_items = [
        [f"8010{i:02d}.SI", td_comp, s.name_zh, 1980.0, 2020.0, 1975.0, 2000.0, 1.15, 50000.0, 3000000.0, 25.0, 2.3]
        for i, s in enumerate(tax.sectors, start=1)
    ]
    sw_body = json.dumps(
        {
            "code": 0,
            "msg": "",
            "data": {
                "fields": ["ts_code", "trade_date", "name", "open", "high", "low", "close", "pct_change", "vol", "amount", "pe", "pb"],
                "items": sw_items,
            },
        },
        ensure_ascii=False,
    ).encode("utf-8")
    return {"index_daily": idx_body, "sw_daily": sw_body}


def _make_v2_public_transport(*, trade_date: str, prev_date: str, sws_use_current: bool = False, szse_failures: int = 0):
    td_comp = trade_date.replace("-", "")
    tax = load_v2_taxonomy()
    state = {"szse_calls": 0, "sw_index_calls": 0}

    def tr(req):
        host = req["host"]
        path = req["path"]
        if host == "api.369.top":
            sym_code = "sh000001" if "sh000001" in path else ("sz399001" if "sz399001" in path else "sz399006")
            return (
                200,
                {},
                json.dumps(
                    {
                        "code": 200,
                        "data": {
                            "code": sym_code,
                            "adjust": "none",
                            "rows": [
                                {"date": prev_date, "close": 3350.0},
                                {"date": trade_date, "close": 3400.0},
                            ],
                        },
                    }
                ).encode("utf-8"),
            )
        if host == "query.sse.com.cn":
            return (
                200,
                {},
                json.dumps(
                    {
                        "result": [
                            {"PRODUCT_CODE": "01", "TRADE_DATE": td_comp, "TRADE_AMT": "3500"},
                            {"PRODUCT_CODE": "03", "TRADE_DATE": td_comp, "TRADE_AMT": "600"},
                        ]
                    }
                ).encode("utf-8"),
            )
        if host == "www.szse.cn":
            state["szse_calls"] += 1
            if state["szse_calls"] <= szse_failures:
                raise Invalid("collect_connection_error")
            return (
                200,
                {},
                json.dumps(
                    [
                        {
                            "metadata": {"subname": trade_date, "cols": {"cjje": "成交金额(亿元)"}},
                            "data": [
                                {"lbmc": "主板A股", "cjje": "3000"},
                                {"lbmc": "创业板A股", "cjje": "2200"},
                            ],
                        }
                    ],
                    ensure_ascii=False,
                ).encode("utf-8"),
            )
        if host == "www.swsresearch.com":
            if "/history/" in path:
                if sws_use_current:
                    return 200, {}, json.dumps({"code": 200, "data": {"results": []}}).encode("utf-8")
                results = [
                    {
                        "bargaindate": f"{trade_date} 00:00:00",
                        "swindexname": s.name_zh,
                        "closeindex": "2000",
                        "openindex": "1980",
                        "maxindex": "2015",
                        "minindex": "1970",
                        "markup": "1.1",
                        "bargainsum": "300",  # 31 * 300 亿元 = 9300 亿元 == SSE(4100)+SZSE(5200)
                        "bargainamount": "50",
                    }
                    for s in tax.sectors
                ]
                return 200, {}, json.dumps({"code": 200, "data": {"results": results}}, ensure_ascii=False).encode("utf-8")
            if "/sw_index/" in path:
                state["sw_index_calls"] += 1
                # First call sees 14:57:30, second call sees 15:00:05
                t_str = "14:57:30" if state["sw_index_calls"] == 1 else "15:00:05"
                return (
                    200,
                    {},
                    json.dumps({"code": 200, "data": [{"trading_date": td_comp, "trading_time": t_str}]}).encode("utf-8"),
                )
            if "/current/" in path:
                results = [
                    {
                        "swindexname": s.name_zh,
                        "l8": "2000",
                        "l3": "1980",
                        "l5": "30000",  # 百万元 -> 300 亿元 * 31 = 9300 亿元
                        "l11": "5000",
                    }
                    for s in tax.sectors
                ]
                return 200, {}, json.dumps({"code": 200, "data": {"results": results}}, ensure_ascii=False).encode("utf-8")
        raise Invalid(f"unexpected_host:{host}:{path}")

    return tr, state


class V3MarketFoundationTests(unittest.TestCase):
    def test_256mib_pragmas_and_record_kind_isolation(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "v3_market.sqlite3"
            with V3MarketStore(db_path) as mstore:
                stats = mstore.storage_stats()
                self.assertEqual(stats["max_db_bytes"], DATABASE_LIMIT)
                self.assertEqual(stats["max_page_count"], MAX_PAGE_COUNT)
                self.assertEqual(mstore.db.execute("PRAGMA max_page_count").fetchone()[0], MAX_PAGE_COUNT)

                # Write formal vs shadow vs drill on same date -> isolated!
                for rk, close_val in (("formal", "2100"), ("shadow", "2200"), ("drill", "9999")):
                    mstore.ingest_domain_batch(
                        {
                            "run_id": f"run-{rk}",
                            "record_kind": rk,
                            "origin_kind": "live_capture",
                            "domain": "core_daily",
                            "provider_id": "test",
                            "source_id": "test_src",
                            "source_license": "personal_local_table",
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T08:00:00Z",
                            "market_summary": {"total_turnover_cny": "900000000000", "turnover_status": "obtained"},
                            "benchmarks": _make_benchmarks(close=close_val),
                            "sectors": _make_full_sectors(close=close_val),
                        }
                    )

                formal_snap = mstore.load_market_snapshot_as_of("2026-12-18", "2026-12-18T09:00:00Z", record_kind="formal")
                shadow_snap = mstore.load_market_snapshot_as_of("2026-12-18", "2026-12-18T09:00:00Z", record_kind="shadow")
                self.assertEqual(formal_snap["benchmarks"][0]["close"], "2100")
                self.assertEqual(shadow_snap["benchmarks"][0]["close"], "2200")
                self.assertEqual(len(formal_snap["sectors"]), 31)

    def test_dual_layer_point_in_time_and_revision_non_leakage(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "v3_market.sqlite3"
            with V3MarketStore(db_path) as mstore:
                t1 = "2026-12-18T08:05:00Z"
                t2 = "2026-12-18T10:00:00Z"
                # Original live capture at T1
                mstore.ingest_domain_batch(
                    {
                        "run_id": "run-live-t1",
                        "record_kind": "formal",
                        "origin_kind": "live_capture",
                        "domain": "core_daily",
                        "provider_id": "v2_public",
                        "source_id": "v3_bundle",
                        "source_license": "v2_public_market_bundle",
                        "trade_date": "2026-12-18",
                        "received_at": t1,
                        "benchmarks": _make_benchmarks(close="3400"),
                        "sectors": _make_full_sectors(close="2000"),
                    }
                )
                # Later revision arrives at T2 (which sets is_active=0 on T1 batch in DB!)
                mstore.ingest_domain_batch(
                    {
                        "run_id": "run-rev-t2",
                        "record_kind": "formal",
                        "origin_kind": "revision",
                        "domain": "core_daily",
                        "provider_id": "v2_public",
                        "source_id": "v3_bundle",
                        "source_license": "v2_public_market_bundle",
                        "trade_date": "2026-12-18",
                        "received_at": t2,
                        "benchmarks": _make_benchmarks(close="3415"),
                        "sectors": _make_full_sectors(close="2025"),
                    }
                )
                # Later backfill arrives at T2 for older trade date 2026-12-10
                mstore.ingest_domain_batch(
                    {
                        "run_id": "run-bf-1210",
                        "record_kind": "formal",
                        "origin_kind": "historical_backfill",
                        "domain": "core_daily",
                        "provider_id": "v2_import",
                        "source_id": "v2_import",
                        "source_license": "v2_public_market_bundle",
                        "trade_date": "2026-12-10",
                        "received_at": t2,
                        "benchmarks": _make_benchmarks(close="3380"),
                        "sectors": _make_full_sectors(close="1950"),
                    }
                )

                # Query T1 MUST reconstruct 3400/2000 (not leaked 3415/2025 even though T1 has is_active=0!)
                snap_t1 = mstore.load_market_snapshot_as_of("2026-12-18", t1)
                self.assertEqual(snap_t1["benchmarks"][0]["close"], "3400")
                self.assertEqual(snap_t1["sectors"][0]["close"], "2000")
                self.assertEqual(snap_t1["replay_tag"], "point_in_time")
                self.assertTrue(snap_t1["eligible_for_forward_stats"])

                # Query T2 gets the revision 3415/2025
                snap_t2 = mstore.load_market_snapshot_as_of("2026-12-18", t2)
                self.assertEqual(snap_t2["benchmarks"][0]["close"], "3415")

                # Backfill at T2 is invisible at 2026-12-10T08:00:00Z unless replay explicitly allowed
                self.assertIsNone(mstore.load_market_snapshot_as_of("2026-12-10", "2026-12-10T08:00:00Z"))
                replay_snap = mstore.load_market_snapshot_as_of(
                    "2026-12-10", "2026-12-10T08:00:00Z", allow_backfill_replay=True
                )
                self.assertEqual(replay_snap["replay_tag"], "backfill_assisted_replay")
                self.assertFalse(replay_snap["eligible_for_forward_stats"])

    def test_macro_release_cutoff_and_forbid_current_constituent_backfill(self):
        with tempfile.TemporaryDirectory() as tmp:
            with V3MarketStore(Path(tmp) / "v3_market.sqlite3") as mstore:
                with self.assertRaisesRegex(Invalid, "forbid_current_constituent_backfill"):
                    mstore.ingest_domain_batch(
                        {
                            "run_id": "bad-cur-const",
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T08:00:00Z",
                            "provider_id": "p",
                            "source_id": "s",
                            "source_license": "personal_local_table",
                            "domain": "constituents",
                            "backfill_with_current_constituents": True,
                        }
                    )
                with self.assertRaisesRegex(Invalid, "taxonomy_history_floor"):
                    mstore.ingest_domain_batch(
                        {
                            "run_id": "too-early-const",
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T08:00:00Z",
                            "provider_id": "p",
                            "source_id": "s",
                            "source_license": "personal_local_table",
                            "domain": "constituents",
                            "constituents": [
                                {"sector_code": "SW_ELECTRONICS", "ts_code": "002371.SZ", "effective_from": "2020-12-31"}
                            ],
                        }
                    )

                csv_path = Path(tmp) / "macro.csv"
                csv_path.write_text(
                    "series_id,region,period_key,observation_date,value,unit,released_at\n"
                    "CN_SHIBOR_ON,CN,2026-12-18,2026-12-18,1.52,pct,2026-12-18T03:30:00Z\n"
                    "CN_SHIBOR_ON,CN,2026-12-21,2026-12-21,1.60,pct,2026-12-21T03:30:00Z\n",
                    encoding="utf-8",
                )
                res = import_local_macro_csv(store=mstore, csv_path=csv_path, received_at_utc="2026-12-18T08:00:00Z")
                self.assertEqual(res["count"], 2)
                obs_as_of_18 = mstore.load_macro_series_as_of("2026-12-18T08:00:00Z")
                self.assertEqual([r["period_key"] for r in obs_as_of_18], ["2026-12-18"])

    def test_strategy1_fallback_no_tushare_and_szse_sws_retries(self):
        td = "2026-12-18"
        prev_td = "2026-12-17"
        tr, state = _make_v2_public_transport(
            trade_date=td, prev_date=prev_td, sws_use_current=True, szse_failures=2
        )
        sleeps: list[float] = []

        def fake_ak(domain: str, trade_date: str) -> dict:
            if domain == "benchmark_ohlc":
                return {
                    "status": "ok",
                    "rows": [
                        {"symbol": "000001.SH", "trade_date": trade_date, "open": 3380, "high": 3412, "low": 3371, "close": 3400}
                    ],
                }
            if domain == "sw_l1_daily_valuation":
                return {
                    "status": "ok",
                    "rows": [{"指数名称": "电子", "发布日期": trade_date, "TTM(滚动)市盈率": "41.5", "市净率": "3.8"}],
                }
            return {"status": "empty", "rows": []}

        with tempfile.TemporaryDirectory() as tmp:
            with V3MarketStore(Path(tmp) / "v3_market.sqlite3", clock=lambda: instant("2026-12-18T08:10:00Z")) as mstore:
                with patch.dict(os.environ, {"DATA369_API_KEY": "k369_test"}, clear=True):
                    with patch("market_intelligence.v3_transport._read_windows_user_env", return_value=None):
                        out = collect_market_day(
                            trade_date=td,
                            store=mstore,
                            as_of_utc="2026-12-18T08:10:00Z",
                            transport=tr,
                            api_key_369="k369_test",
                            akshare_runner=fake_ak,
                            sleep_fn=sleeps.append,
                        )
                self.assertEqual(out["status"], "OK")
                self.assertEqual(out["domain_outcomes"]["tushare_pro"]["status"], "skipped_no_token")
                self.assertEqual(state["szse_calls"], 3)
                self.assertEqual(state["sw_index_calls"], 2)
                self.assertEqual(out["domain_outcomes"]["akshare_benchmark_ohlc"]["count"], 1)
                self.assertEqual(out["domain_outcomes"]["akshare_valuation"]["count"], 1)

                snap = mstore.load_market_snapshot_as_of(td, "2026-12-18T08:10:00Z")
                self.assertEqual(snap["valid_sector_count"], 31)
                elec = next(s for s in snap["sectors"] if s["sector_code"] == "SW_ELECTRONICS")
                self.assertEqual(elec["pe_ttm"], "41.5")
                self.assertEqual(elec["pb"], "3.8")
                sh = next(b for b in snap["benchmarks"] if b["symbol"] == "000001.SH")
                self.assertEqual(sh["ohlc_status"], "obtained")
                # P1-01: AkShare OHLC extension MUST preserve real 369 pct_change (3350->3400 = 1.4925%)!
                self.assertEqual(sh["pct_change"], "1.4925")

    def test_tushare_primary_with_token_and_akshare_child_env_strips_secrets(self):
        td = "2026-12-18"
        ts_bodies = _make_tushare_payloads(trade_date=td)

        def ts_transport(req):
            self.assertEqual(req["host"], "api.tushare.pro")
            self.assertEqual(req["method"], "POST")
            body_obj = json.loads(req["body"].decode("utf-8"))
            self.assertEqual(body_obj["token"], "ts_secret_tok")
            return 200, {}, ts_bodies[body_obj["api_name"]]

        with tempfile.TemporaryDirectory() as tmp:
            with V3MarketStore(Path(tmp) / "v3_market.sqlite3", clock=lambda: instant("2026-12-18T08:15:00Z")) as mstore:
                with patch.dict(
                    os.environ,
                    {
                        "TUSHARE_TOKEN": "ts_secret_tok",
                        "DATA369_API_KEY": "secret_369",
                        "deepseek api key": "sk-secret-ds",
                        "DEEPSEEK_API_KEY": "sk-secret-ds",
                    },
                    clear=True,
                ):
                    with patch("market_intelligence.v3_transport._read_windows_user_env", return_value=None):
                        child_env = sanitize_akshare_child_env()
                        self.assertNotIn("TUSHARE_TOKEN", child_env)
                        self.assertNotIn("DATA369_API_KEY", child_env)
                        self.assertNotIn("DEEPSEEK_API_KEY", child_env)
                        self.assertNotIn("deepseek api key", child_env)

                        out = collect_market_day(
                            trade_date=td,
                            store=mstore,
                            as_of_utc="2026-12-18T08:15:00Z",
                            transport=ts_transport,
                            tushare_token="ts_secret_tok",
                            akshare_runner=lambda d, x: {"status": "empty", "rows": []},
                        )
                self.assertEqual(out["domain_outcomes"]["tushare_pro"]["status"], "obtained")
                snap = mstore.load_market_snapshot_as_of(td, "2026-12-18T08:15:00Z")
                self.assertEqual(snap["domains"]["core_daily"]["provider_id"], "tushare_pro")
                self.assertEqual(snap["sectors"][0]["ohlc_status"], "obtained")
                self.assertEqual(snap["sectors"][0]["valuation_status"], "obtained")
                # Tushare sw_daily amount unit normalization: 3,000,000 万元 == 30,000,000,000 CNY
                self.assertEqual(snap["sectors"][0]["turnover_cny"], "30000000000")

    def test_v2_read_only_import_leaves_source_byte_identical(self):
        tax = load_v2_taxonomy()
        v2_payload = {
            "run_id": "v2-src-run",
            "source_id": "v2_daily_market_bundle",
            "source_license": "v2_public_market_bundle",
            "requested_date": "2026-12-10",
            "received_at": "2026-12-10T08:00:00Z",
            "taxonomy_version": tax.taxonomy_version,
            "backfill_with_current_constituents": False,
            "market_summary": {
                "trade_date": "2026-12-10",
                "market_scope": "SSE_SZSE",
                "turnover": "900000000000",
                "turnover_unit": "CNY",
                "volume": None,
                "volume_unit": None,
            },
            "benchmarks": [
                {"trade_date": "2026-12-10", "symbol": s, "close": "3400", "prev_close": "3390", "pct_change": "0.29", "turnover": None, "turnover_unit": None, "volume": None, "volume_unit": None}
                for s in ("000001.SH", "399001.SZ", "399006.SZ")
            ],
            "sectors": [
                {"trade_date": "2026-12-10", "sector": sc.sector_code, "close": "2000", "pct_change": "1.0", "turnover": "20000000000", "turnover_unit": "CNY", "volume": None, "volume_unit": None}
                for sc in tax.sectors
            ],
        }
        batch = parse_market_json(json.dumps(v2_payload).encode("utf-8"))
        with tempfile.TemporaryDirectory() as tmp:
            v2_path = Path(tmp) / "v2_market.sqlite3"
            with V2MarketStore(v2_path) as v2s:
                v2s.ingest_batch(batch)
            before_sha = hashlib.sha256(v2_path.read_bytes()).hexdigest()

            v3_path = Path(tmp) / "v3_market.sqlite3"
            with V3MarketStore(v3_path) as v3s:
                imp = v3s.import_from_v2_market_db(v2_path)
                self.assertEqual(imp["imported_batches"], 1)
                # Idempotent repeat skips
                imp2 = v3s.import_from_v2_market_db(v2_path)
                self.assertEqual(imp2["imported_batches"], 0)
                self.assertEqual(imp2["skipped_batches"], 1)
                snap = v3s.load_market_snapshot_as_of("2026-12-10", "2026-12-10T09:00:00Z")
                self.assertEqual(snap["valid_sector_count"], 31)
                self.assertEqual(snap["replay_tag"], "point_in_time")
                # Also verify gap report + constituent capacity footprint
                cal = build_builtin_v3_calendar()
                gap = history_gap_report(v3s, cal, "2026-12-09", "2026-12-11")
                self.assertEqual(gap["missing_core_days"], ["2026-12-09", "2026-12-11"])

            after_sha = hashlib.sha256(v2_path.read_bytes()).hexdigest()
            self.assertEqual(before_sha, after_sha)

    def test_synthetic_constituent_capacity_under_256mib(self):
        with tempfile.TemporaryDirectory() as tmp:
            with V3MarketStore(Path(tmp) / "v3_market.sqlite3") as mstore:
                rows = [
                    {
                        "sector_code": "SW_ELECTRONICS" if i % 2 == 0 else "SW_COMPUTER",
                        "ts_code": f"{600000 + i}.SH",
                        "stock_name": f"样本{i}",
                        "effective_from": "2026-01-01",
                        "close": "25.5",
                        "prev_close": "25.0",
                        "pct_change": "2.0",
                        "turnover_cny": "500000000",
                        "float_mv_cny": "15000000000",
                        "is_st": False,
                        "is_suspended": False,
                    }
                    for i in range(500)
                ]
                mstore.ingest_domain_batch(
                    {
                        "run_id": "cap-test-1",
                        "trade_date": "2026-12-18",
                        "received_at": "2026-12-18T08:00:00Z",
                        "domain": "constituents",
                        "provider_id": "local",
                        "source_id": "cap_test",
                        "source_license": "personal_local_table",
                        "constituents": rows,
                    }
                )
                stats = mstore.storage_stats()
                self.assertLess(stats["utilization_ratio"], 0.01)
                self.assertEqual(stats["row_counts"]["v3_sector_constituents"], 500)

    def test_akshare_1_20_sw_daily_margin_units_and_macro_cutoffs(self):
        tax = load_v2_taxonomy()
        sw_payload = {
            "status": "ok",
            "rows": [
                {"指数名称": s.name_zh, "发布日期": "2026-12-18", "收盘指数": 2504.55, "涨跌幅": -0.73, "市盈率": 42.1, "市净率": 2.4}
                for s in tax.sectors
            ]
            + [{"指数名称": "农林牧渔", "发布日期": "2026-12-17", "收盘指数": 9999.0, "涨跌幅": 5.0, "市盈率": 99.0, "市净率": 9.9}],
        }
        parsed_sw = parse_akshare_sw_l1_payload(sw_payload, trade_date="2026-12-18", taxonomy=tax)
        self.assertEqual(len(parsed_sw), 31)
        agri = next(r for r in parsed_sw if r["sector_code"] == "SW_AGRI")
        self.assertEqual(agri["pe_ttm"], "42.1")
        self.assertEqual(agri["close"], "2504.55")

        # SSE unit = CNY (x1), SZSE unit = 亿元 (x1e8)
        flow_payload = {
            "status": "ok",
            "rows": [
                {"exchange": "SSE", "trade_date": "2026-12-17", "rows": [{"信用交易日期": "20261217", "融资余额": 1000000000000, "融资买入额": 50000000000}]},
                {"exchange": "SZSE", "trade_date": "2026-12-17", "rows": [{"融资余额": 8000, "融资买入额": 400}]},
            ],
        }
        parsed_flows = parse_akshare_margin_flow_payload(flow_payload, trade_date="2026-12-17")
        fmap = {f["flow_kind"]: f for f in parsed_flows}
        self.assertEqual(fmap["sse_margin_balance"]["value_cny"], "1000000000000")
        self.assertEqual(fmap["szse_margin_balance"]["value_cny"], "800000000000")
        self.assertEqual(fmap["market_margin_balance"]["value_cny"], "1800000000000")
        self.assertEqual(fmap["market_margin_balance"]["disclosure_tag"], "exchange_official")
        self.assertEqual(parse_akshare_margin_flow_payload(flow_payload, trade_date="2026-12-18"), [])

        # Macro LPR & SHIBOR release cutoff filtering
        macro_payload = {
            "status": "ok",
            "rows": [
                {"series": "cn_lpr", "rows": [{"日期": "2026-11-20", "1年期LPR": 3.0, "5年期以上LPR": 3.5}, {"日期": "2026-12-21", "1年期LPR": 2.9, "5年期以上LPR": 3.4}]},
                {"series": "cn_shibor", "rows": [{"日期": "2026-12-18", "O/N-定价": 1.35, "1W-定价": 1.45, "3M-定价": 1.65}]},
            ],
        }
        obs = parse_akshare_macro_payload(macro_payload, trade_date="2026-12-18")
        self.assertEqual(len(obs), 5)
        self.assertFalse(any(o["observation_date"] == "2026-12-21" for o in obs))
        with tempfile.TemporaryDirectory() as tmp:
            with V3MarketStore(Path(tmp) / "m.sqlite3") as mstore:
                mstore.ingest_domain_batch(
                    {
                        "run_id": "ak-m1",
                        "trade_date": "2026-12-18",
                        "received_at": "2026-12-18T08:00:00Z",
                        "domain": "macro",
                        "provider_id": "akshare_isolated",
                        "source_id": "akshare_cn_rates",
                        "source_license": "akshare_public_adapter",
                        "macro_observations": obs,
                    }
                )
                loaded = mstore.load_macro_series_as_of("2026-12-18T08:00:00Z")
                self.assertEqual(len(loaded), 5)
                self.assertEqual(len(mstore.load_macro_series_as_of("2026-11-19T00:00:00Z")), 0)

    def test_adversarial_market_store_and_collector_defenses(self):
        tax = load_v2_taxonomy()
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)

            # 1. P0-01: Reflected / escaped Tushare token never enters lineage_json or persists
            with V3MarketStore(tmp_p / "sec.sqlite3", clock=lambda: instant("2026-12-18T08:10:00Z")) as mstore:
                tok = "ts_secret_tok_999"
                esc = "".join(f"\\u{ord(c):04x}" for c in tok)

                def leak_ts(req):
                    return 200, {}, f'{{"code":1,"msg":"bad {esc}"}}'.encode("utf-8")

                with patch.dict(os.environ, {"TUSHARE_TOKEN": tok}, clear=True):
                    with patch("market_intelligence.v3_transport._read_windows_user_env", return_value=None):
                        with self.assertRaisesRegex(Invalid, "secret_reflected"):
                            collect_market_day(
                                trade_date="2026-12-18",
                                store=mstore,
                                as_of_utc="2026-12-18T08:10:00Z",
                                transport=leak_ts,
                                tushare_token=tok,
                            )
                self.assertEqual(mstore.db.execute("SELECT COUNT(*) FROM v3_market_batches").fetchone()[0], 0)

            # 2. P0-04: Runtime clock after as_of_utc raises capture_received_after_as_of_utc
            bad_tbl = tmp_p / "local_1218.json"
            bad_tbl.write_text(
                json.dumps(
                    {
                        "trade_date": "2026-12-18",
                        "benchmarks": _make_benchmarks(),
                        "sectors": _make_full_sectors(),
                    }
                ),
                encoding="utf-8",
            )
            with V3MarketStore(tmp_p / "clock.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as mstore:
                with patch.dict(os.environ, {}, clear=True), patch("market_intelligence.v3_transport._read_windows_user_env", return_value=None):
                    with self.assertRaisesRegex(Invalid, "capture_received_after_as_of_utc"):
                        collect_market_day(
                            trade_date="2026-12-18",
                            store=mstore,
                            as_of_utc="2026-12-18T08:00:00Z",
                            local_table_path=bad_tbl,
                        )

            # 3. P0-05 & P1-07: Cross-date local table rejected, missing effective_from rejected, empty sectors = 0/31, first trading day works
            wrong_day_tbl = tmp_p / "wrong_day.json"
            wrong_day_tbl.write_text(
                json.dumps(
                    {
                        "trade_date": "2026-12-21",
                        "benchmarks": _make_benchmarks(),
                        "sectors": _make_full_sectors(),
                    }
                ),
                encoding="utf-8",
            )
            first_td_tbl = tmp_p / "first_td.json"
            first_td_tbl.write_text(
                json.dumps(
                    {
                        "trade_date": "2026-01-05",
                        "benchmarks": _make_benchmarks(),
                        "sectors": _make_full_sectors(),
                    }
                ),
                encoding="utf-8",
            )
            with V3MarketStore(tmp_p / "def5.sqlite3", clock=lambda: instant("2026-12-18T08:00:00Z")) as mstore:
                with patch.dict(os.environ, {}, clear=True), patch("market_intelligence.v3_transport._read_windows_user_env", return_value=None):
                    with self.assertRaisesRegex(Invalid, "local_daily_table_trade_date_mismatch"):
                        collect_market_day(
                            trade_date="2026-12-18",
                            store=mstore,
                            as_of_utc="2026-12-18T08:00:00Z",
                            local_table_path=wrong_day_tbl,
                        )
                    # P0-07: formal + live_capture past trade_date refused under 2026-12-18 clock; pre-close refused; post-close on 2026-01-05 succeeds without prev_td
                    with self.assertRaisesRegex(Invalid, "live_capture_past_trade_date_must_use_backfill"):
                        collect_market_day(
                            trade_date="2026-01-05",
                            store=mstore,
                            as_of_utc="2026-12-18T08:00:00Z",
                            local_table_path=first_td_tbl,
                        )
                    with self.assertRaisesRegex(Invalid, "live_capture_before_market_close_forbidden"):
                        collect_market_day(
                            trade_date="2026-01-05",
                            store=mstore,
                            as_of_utc="2026-01-05T06:30:00Z",
                            local_table_path=first_td_tbl,
                            clock=lambda: instant("2026-01-05T06:30:00Z"),
                        )
                    first_res = collect_market_day(
                        trade_date="2026-01-05",
                        store=mstore,
                        as_of_utc="2026-01-05T08:00:00Z",
                        local_table_path=first_td_tbl,
                        clock=lambda: instant("2026-01-05T08:00:00Z"),
                    )
                    self.assertEqual(first_res["status"], "OK")

                with self.assertRaisesRegex(Invalid, "invalid_effective_from"):
                    mstore.ingest_domain_batch(
                        {
                            "run_id": "missing-eff-from",
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T08:00:00Z",
                            "domain": "constituents",
                            "provider_id": "p",
                            "source_id": "s",
                            "source_license": "personal_local_table",
                            "constituents": [{"sector_code": "SW_ELECTRONICS", "ts_code": "002371.SZ"}],
                        }
                    )

                empty_sectors = [{"sector_code": s.sector_code} for s in tax.sectors]
                mstore.ingest_domain_batch(
                    {
                        "run_id": "empty-sec-cov",
                        "trade_date": "2026-12-17",
                        "received_at": "2026-12-17T08:00:00Z",
                        "domain": "core_daily",
                        "provider_id": "p",
                        "source_id": "s",
                        "source_license": "personal_local_table",
                        "benchmarks": _make_benchmarks(),
                        "sectors": empty_sectors,
                    }
                )
                empty_snap = mstore.load_market_snapshot_as_of("2026-12-17", "2026-12-17T09:00:00Z")
                self.assertEqual(empty_snap["valid_sector_count"], 0)

            # 4. P0-06 & P1-02: Backfill core + live flow MUST NOT become eligible_for_forward_stats; history live_capture forbidden; explicit_supersedes + out-of-order + macro revision
            with V3MarketStore(tmp_p / "adv6.sqlite3", clock=lambda: instant("2026-12-18T09:00:00Z")) as mstore:
                bf_res = mstore.ingest_domain_batch(
                    {
                        "run_id": "bf-core",
                        "record_kind": "formal",
                        "origin_kind": "historical_backfill",
                        "domain": "core_daily",
                        "provider_id": "local",
                        "source_id": "bf",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-15",
                        "received_at": "2026-12-18T07:00:00Z",
                        "benchmarks": _make_benchmarks(close="3300"),
                        "sectors": _make_full_sectors(close="1900"),
                    }
                )
                mstore.ingest_domain_batch(
                    {
                        "run_id": "live-flow-on-bf",
                        "record_kind": "formal",
                        "origin_kind": "live_capture",
                        "domain": "flow",
                        "provider_id": "local",
                        "source_id": "fl",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-15",
                        "received_at": "2026-12-18T08:00:00Z",
                        "flows": [{"flow_kind": "market_margin_balance", "disclosure_tag": "exchange_official", "value_cny": "1000"}],
                    }
                )
                snap_bf = mstore.load_market_snapshot_as_of("2026-12-15", "2026-12-18T08:30:00Z")
                self.assertFalse(snap_bf["eligible_for_forward_stats"])

                bad_hist = tmp_p / "hist_live.json"
                bad_hist.write_text(
                    json.dumps(
                        {
                            "daily_batches": [
                                {
                                    "trade_date": "2026-12-14",
                                    "origin_kind": "live_capture",
                                    "domain": "core_daily",
                                    "benchmarks": _make_benchmarks(),
                                    "sectors": _make_full_sectors(),
                                }
                            ]
                        }
                    ),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(Invalid, "history_json_forbids_origin_kind"):
                    import_local_history_json(store=mstore, json_path=bad_hist)

                # explicit_supersedes fixes UnboundLocalError & out-of-order cannot deactivate newer active batch
                rev_res = mstore.ingest_domain_batch(
                    {
                        "run_id": "exp-sup",
                        "record_kind": "formal",
                        "origin_kind": "revision",
                        "domain": "core_daily",
                        "provider_id": "local",
                        "source_id": "bf",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-15",
                        "received_at": "2026-12-18T08:30:00Z",
                        "supersedes_batch_id": bf_res["batch_id"],
                        "benchmarks": _make_benchmarks(close="3310"),
                        "sectors": _make_full_sectors(close="1910"),
                    }
                )
                self.assertEqual(rev_res["supersedes_batch_id"], bf_res["batch_id"])
                old_active = mstore.db.execute("SELECT is_active FROM v3_market_batches WHERE batch_id = ?", (bf_res["batch_id"],)).fetchone()[0]
                self.assertEqual(old_active, 0)

                # Out-of-order older batch on 2026-12-16 arrives after 09:00 batch
                newer = mstore.ingest_domain_batch(
                    {
                        "run_id": "live-new-16",
                        "record_kind": "formal",
                        "origin_kind": "live_capture",
                        "domain": "core_daily",
                        "provider_id": "local",
                        "source_id": "live",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-16",
                        "received_at": "2026-12-16T09:00:00Z",
                        "benchmarks": _make_benchmarks(close="3450"),
                        "sectors": _make_full_sectors(close="2050"),
                    }
                )
                older = mstore.ingest_domain_batch(
                    {
                        "run_id": "live-old-16",
                        "record_kind": "formal",
                        "origin_kind": "live_capture",
                        "domain": "core_daily",
                        "provider_id": "local",
                        "source_id": "live",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-16",
                        "received_at": "2026-12-16T08:00:00Z",
                        "benchmarks": _make_benchmarks(close="3420"),
                        "sectors": _make_full_sectors(close="2020"),
                    }
                )
                self.assertEqual(
                    mstore.db.execute("SELECT is_active FROM v3_market_batches WHERE batch_id = ?", (newer["batch_id"],)).fetchone()[0],
                    1,
                )
                self.assertEqual(
                    mstore.db.execute("SELECT is_active FROM v3_market_batches WHERE batch_id = ?", (older["batch_id"],)).fetchone()[0],
                    0,
                )

                # Macro revision at same released_at_utc with later received_at_utc supersedes previous value
                mstore.ingest_domain_batch(
                    {
                        "run_id": "mac-v1",
                        "domain": "macro",
                        "origin_kind": "live_capture",
                        "provider_id": "p",
                        "source_id": "cn_rates",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-16",
                        "received_at": "2026-12-16T08:00:00Z",
                        "macro_observations": [
                            {
                                "series_id": "CN_SHIBOR_ON",
                                "region": "CN",
                                "period_key": "2026-12-16",
                                "observation_date": "2026-12-16",
                                "value": "1.50",
                                "unit": "pct",
                                "released_at": "2026-12-16T03:30:00Z",
                            }
                        ],
                    }
                )
                mstore.ingest_domain_batch(
                    {
                        "run_id": "mac-v2",
                        "domain": "macro",
                        "origin_kind": "revision",
                        "provider_id": "p",
                        "source_id": "cn_rates",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-16",
                        "received_at": "2026-12-16T10:00:00Z",
                        "macro_observations": [
                            {
                                "series_id": "CN_SHIBOR_ON",
                                "region": "CN",
                                "period_key": "2026-12-16",
                                "observation_date": "2026-12-16",
                                "value": "1.58",
                                "unit": "pct",
                                "released_at": "2026-12-16T03:30:00Z",
                            }
                        ],
                    }
                )
                self.assertEqual(mstore.load_macro_series_as_of("2026-12-16T09:00:00Z")[0]["value"], "1.5")
                self.assertEqual(mstore.load_macro_series_as_of("2026-12-16T10:00:00Z")[0]["value"], "1.58")

            # 5. P0-08: Pre-COMMIT capacity rollback leaves zero committed rows
            cap_db = tmp_p / "cap_rollback.sqlite3"
            with V3MarketStore(cap_db, clock=lambda: instant("2026-12-18T08:00:00Z")) as mstore:
                calls = {"n": 0}

                def fake_sidecar(path):
                    calls["n"] += 1
                    return 0 if calls["n"] == 1 else DATABASE_LIMIT

                with patch.object(v3_market_store, "_sidecar_bytes", side_effect=fake_sidecar):
                    with self.assertRaisesRegex(Invalid, "v3_market_store_capacity_exceeded"):
                        mstore.ingest_domain_batch(
                            {
                                "run_id": "cap-fail",
                                "trade_date": "2026-12-18",
                                "received_at": "2026-12-18T08:00:00Z",
                                "domain": "core_daily",
                                "provider_id": "p",
                                "source_id": "s",
                                "source_license": "personal_local_table",
                                "benchmarks": _make_benchmarks(),
                                "sectors": _make_full_sectors(),
                            }
                        )
                self.assertEqual(mstore.db.execute("SELECT COUNT(*) FROM v3_market_batches").fetchone()[0], 0)

            # 6. P1-08: AkShare subprocess timeout returns structured error instead of crashing
            fake_exe = tmp_p / "python.exe"
            fake_exe.write_text("stub", encoding="utf-8")
            with patch.dict(os.environ, {}, clear=True):
                with patch("market_intelligence.v3_market_collect.subprocess.run", side_effect=subprocess.TimeoutExpired("ak", 5)):
                    ak_res = run_akshare_subprocess(domain="flow", trade_date="2026-12-18", allow_network=True, akshare_python=fake_exe)
            self.assertEqual(ak_res["status"], "error")
            self.assertEqual(ak_res["reason"], "akshare_timeout")

    def test_round2_market_store_history_and_gap_defenses(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            # 1. P0-08: backfill cannot supersede live_capture; import_local_history_json blocks nested supersedes, date mismatch & backdated received_at; V2 RO chronological + non-backdated
            with V3MarketStore(tmp_p / "r2_mkt.sqlite3", clock=lambda: instant("2026-12-18T09:00:00Z")) as mstore:
                live_b = mstore.ingest_domain_batch(
                    {
                        "run_id": "live-c1",
                        "record_kind": "formal",
                        "origin_kind": "live_capture",
                        "domain": "core_daily",
                        "provider_id": "local",
                        "source_id": "s",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-17",
                        "received_at": "2026-12-17T08:00:00Z",
                        "benchmarks": _make_benchmarks(close="3400"),
                        "sectors": _make_full_sectors(close="2000"),
                    }
                )
                with self.assertRaisesRegex(Invalid, "backfill_cannot_supersede_live_or_revision"):
                    mstore.ingest_domain_batch(
                        {
                            "run_id": "bf-sup-live",
                            "record_kind": "formal",
                            "origin_kind": "historical_backfill",
                            "domain": "core_daily",
                            "provider_id": "local",
                            "source_id": "bf",
                            "source_license": "personal_local_table",
                            "trade_date": "2026-12-17",
                            "received_at": "2026-12-18T08:00:00Z",
                            "supersedes_batch_id": live_b["batch_id"],
                            "benchmarks": _make_benchmarks(close="3390"),
                            "sectors": _make_full_sectors(close="1990"),
                        }
                    )

                # P0-09: revision over historical_backfill inherits backfill ancestor -> NOT eligible_for_forward_stats; incomplete benchmarks NOT eligible
                bf_base = mstore.ingest_domain_batch(
                    {
                        "run_id": "bf-base-15",
                        "record_kind": "formal",
                        "origin_kind": "historical_backfill",
                        "domain": "core_daily",
                        "provider_id": "local",
                        "source_id": "bf",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-15",
                        "received_at": "2026-12-18T07:00:00Z",
                        "benchmarks": _make_benchmarks(close="3300"),
                        "sectors": _make_full_sectors(close="1900"),
                    }
                )
                mstore.ingest_domain_batch(
                    {
                        "run_id": "rev-over-bf",
                        "record_kind": "formal",
                        "origin_kind": "revision",
                        "domain": "core_daily",
                        "provider_id": "local",
                        "source_id": "bf",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-15",
                        "received_at": "2026-12-18T07:30:00Z",
                        "supersedes_batch_id": bf_base["batch_id"],
                        "benchmarks": _make_benchmarks(close="3310"),
                        "sectors": _make_full_sectors(close="1910"),
                    }
                )
                snap_rev_bf = mstore.load_market_snapshot_as_of("2026-12-15", "2026-12-18T08:00:00Z")
                self.assertFalse(snap_rev_bf["eligible_for_forward_stats"])

                mstore.ingest_domain_batch(
                    {
                        "run_id": "live-1bench-16",
                        "record_kind": "formal",
                        "origin_kind": "live_capture",
                        "domain": "core_daily",
                        "provider_id": "local",
                        "source_id": "s",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-16",
                        "received_at": "2026-12-16T08:00:00Z",
                        "benchmarks": _make_benchmarks()[:1],
                        "sectors": _make_full_sectors(),
                    }
                )
                snap_1b = mstore.load_market_snapshot_as_of("2026-12-16", "2026-12-16T09:00:00Z")
                self.assertFalse(snap_1b["eligible_for_forward_stats"])

                # P0-09: Live macro takes precedence over backfill macro at same received_at_utc
                mstore.ingest_domain_batch(
                    {
                        "run_id": "mac-bf-same",
                        "domain": "macro",
                        "origin_kind": "historical_backfill",
                        "provider_id": "p",
                        "source_id": "s",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-16",
                        "received_at": "2026-12-16T08:00:00Z",
                        "macro_observations": [{"series_id": "CN_SHIBOR_ON", "region": "CN", "period_key": "2026-12-16", "observation_date": "2026-12-16", "value": "1.11", "unit": "pct", "released_at": "2026-12-16T03:00:00Z"}],
                    }
                )
                mstore.ingest_domain_batch(
                    {
                        "run_id": "mac-live-same",
                        "domain": "macro",
                        "origin_kind": "live_capture",
                        "provider_id": "p",
                        "source_id": "s",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-16",
                        "received_at": "2026-12-16T08:00:00Z",
                        "macro_observations": [{"series_id": "CN_SHIBOR_ON", "region": "CN", "period_key": "2026-12-16", "observation_date": "2026-12-16", "value": "1.99", "unit": "pct", "released_at": "2026-12-16T03:00:00Z"}],
                    }
                )
                self.assertEqual(mstore.load_macro_series_as_of("2026-12-16T09:00:00Z")[0]["value"], "1.99")

                # P1-08: High < low OHLC stored as inconsistent_ohlc rather than obtained; stale ohlc_extended skipped; re-ingest superseded core digest writes new active batch
                bad_secs = _make_full_sectors()
                bad_secs[0]["high"] = "1900"
                bad_secs[0]["low"] = "2050"
                mstore.ingest_domain_batch(
                    {
                        "run_id": "bad-ohlc-14",
                        "domain": "core_daily",
                        "origin_kind": "historical_backfill",
                        "provider_id": "local",
                        "source_id": "s",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-14",
                        "received_at": "2026-12-18T08:00:00Z",
                        "benchmarks": _make_benchmarks(),
                        "sectors": bad_secs,
                    }
                )
                snap_ohlc = mstore.load_market_snapshot_as_of("2026-12-14", "2026-12-18T08:30:00Z")
                self.assertEqual(snap_ohlc["sectors"][0]["ohlc_status"], "inconsistent_ohlc")

                # P2-02: history_gap_report counts core batches that carry obtained valuation/ohlc
                gap = history_gap_report(
                    store=mstore,
                    calendar=build_builtin_v3_calendar(),
                    start_date="2026-12-14",
                    end_date="2026-12-17",
                )
                self.assertGreaterEqual(gap["valuation_present_days"], 1)
                self.assertGreaterEqual(gap["ohlc_extended_present_days"], 1)

                # History JSON guards (P0-08)
                h_sup = tmp_p / "h_sup.json"
                h_sup.write_text(json.dumps({"daily_batches": [{"trade_date": "2026-12-11", "supersedes_batch_id": "x"}]}), encoding="utf-8")
                with self.assertRaisesRegex(Invalid, "history_json_forbids_supersedes_batch_id"):
                    import_local_history_json(store=mstore, json_path=h_sup)
                h_mismatch = tmp_p / "h_mis.json"
                h_mismatch.write_text(
                    json.dumps({"daily_batches": [{"trade_date": "2026-12-11", "benchmarks": [{"symbol": "000001.SH", "trade_date": "2026-12-10", "close": "3300"}]}]}),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(Invalid, "history_json_row_trade_date_mismatch"):
                    import_local_history_json(store=mstore, json_path=h_mismatch)
                h_back = tmp_p / "h_back.json"
                h_back.write_text(json.dumps({"daily_batches": [{"trade_date": "2026-12-11", "received_at": "2026-12-18T10:00:00Z"}]}), encoding="utf-8")
                with self.assertRaisesRegex(Invalid, "history_json_received_at_backdate_forbidden"):
                    import_local_history_json(store=mstore, json_path=h_back, received_at_utc="2026-12-18T08:00:00Z")

            # V2 RO import forbids backdated received_at_override (P0-08)
            tax_ro = load_v2_taxonomy()
            v2_ro_batch = parse_market_json(
                json.dumps(
                    {
                        "run_id": "v2-ro-backdate",
                        "source_id": "v2_daily_market_bundle",
                        "source_license": "v2_public_market_bundle",
                        "requested_date": "2026-12-10",
                        "received_at": "2026-12-10T08:00:00Z",
                        "taxonomy_version": tax_ro.taxonomy_version,
                        "backfill_with_current_constituents": False,
                        "market_summary": {"trade_date": "2026-12-10", "market_scope": "SSE_SZSE", "turnover": "900000000000", "turnover_unit": "CNY", "volume": None, "volume_unit": None},
                        "benchmarks": [
                            {"trade_date": "2026-12-10", "symbol": s, "close": "3400", "prev_close": "3390", "pct_change": "0.29", "turnover": None, "turnover_unit": None, "volume": None, "volume_unit": None}
                            for s in ("000001.SH", "399001.SZ", "399006.SZ")
                        ],
                        "sectors": [
                            {"trade_date": "2026-12-10", "sector": sc.sector_code, "close": "2000", "pct_change": "1.0", "turnover": "20000000000", "turnover_unit": "CNY", "volume": None, "volume_unit": None}
                            for sc in tax_ro.sectors
                        ],
                    }
                ).encode("utf-8")
            )
            v2_ro_db = tmp_p / "v2_ro_chk.sqlite3"
            with V2MarketStore(v2_ro_db) as v2s_ro:
                v2s_ro.ingest_batch(v2_ro_batch)
            with V3MarketStore(tmp_p / "r2_v2imp.sqlite3") as mimp:
                with self.assertRaisesRegex(Invalid, "v2_import_received_at_backdate_forbidden"):
                    mimp.import_from_v2_market_db(v2_ro_db, received_at_override="2020-01-01T00:00:00Z")

    def test_round3_market_store_collector_and_history_defenses(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            tax = load_v2_taxonomy()
            cal = build_builtin_v3_calendar()

            # 1. P0-07: Intraday / future T+1..T+5 / negative benchmark close / arbitrary benchmark symbols / local table checks
            with V3MarketStore(tmp_p / "r3_p007.sqlite3", clock=lambda: instant("2026-12-18T08:00:00Z")) as mstore:
                with self.assertRaisesRegex(Invalid, "live_capture_before_market_close_forbidden"):
                    mstore.ingest_domain_batch(
                        {
                            "run_id": "intraday-store-fail",
                            "record_kind": "formal",
                            "origin_kind": "live_capture",
                            "domain": "core_daily",
                            "provider_id": "p",
                            "source_id": "s",
                            "source_license": "personal_local_table",
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T03:00:00Z",  # 11:00 CST
                            "benchmarks": _make_benchmarks(),
                            "sectors": _make_full_sectors(),
                        }
                    )
                with self.assertRaisesRegex(Invalid, "live_capture_future_trade_date_forbidden"):
                    mstore.ingest_domain_batch(
                        {
                            "run_id": "future-store-fail",
                            "record_kind": "formal",
                            "origin_kind": "live_capture",
                            "domain": "core_daily",
                            "provider_id": "p",
                            "source_id": "s",
                            "source_license": "personal_local_table",
                            "trade_date": "2026-12-21",
                            "received_at": "2026-12-18T08:00:00Z",
                            "benchmarks": _make_benchmarks(),
                            "sectors": _make_full_sectors(),
                        }
                    )
                bad_b = _make_benchmarks()
                bad_b[0]["close"] = "-10"
                with self.assertRaisesRegex(Invalid, "non_positive_benchmark_close"):
                    mstore.ingest_domain_batch(
                        {
                            "run_id": "neg-bench",
                            "record_kind": "formal",
                            "origin_kind": "historical_backfill",
                            "domain": "core_daily",
                            "provider_id": "p",
                            "source_id": "s",
                            "source_license": "personal_local_table",
                            "trade_date": "2026-12-17",
                            "received_at": "2026-12-18T08:00:00Z",
                            "benchmarks": bad_b,
                            "sectors": _make_full_sectors(),
                        }
                    )
                arb_b = [
                    {"symbol": s, "close": "100", "prev_close": "99", "pct_change": "1.0"}
                    for s in ("999991.ZZ", "999992.ZZ", "999993.ZZ")
                ]
                mstore.ingest_domain_batch(
                    {
                        "run_id": "arb-bench-nonformal-root",
                        "record_kind": "formal",
                        "origin_kind": "revision",
                        "domain": "core_daily",
                        "provider_id": "p",
                        "source_id": "s",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-18",
                        "received_at": "2026-12-18T08:00:00Z",
                        "benchmarks": arb_b,
                        "sectors": _make_full_sectors(),
                    }
                )
                snap_arb = mstore.load_market_snapshot_as_of("2026-12-18", "2026-12-18T09:00:00Z")
                self.assertFalse(snap_arb["eligible_for_forward_stats"])

                # Local table guards: record_kind mismatch, source_license preservation, intraday local capture rejected, pre-core constituent check (R3-P1-12)
                lt_kind = tmp_p / "lt_kind.json"
                lt_kind.write_text(
                    json.dumps(
                        {
                            "record_kind": "replay",
                            "trade_date": "2026-12-18",
                            "benchmarks": _make_benchmarks(),
                            "sectors": _make_full_sectors(),
                        }
                    ),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(Invalid, "local_daily_table_record_kind_mismatch"):
                    collect_market_day(
                        trade_date="2026-12-18",
                        store=mstore,
                        record_kind="formal",
                        local_table_path=lt_kind,
                        clock=lambda: instant("2026-12-18T12:00:00Z"),
                    )
                lt_intraday = tmp_p / "lt_intraday.json"
                lt_intraday.write_text(
                    json.dumps(
                        {
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T11:00:00+08:00",
                            "source_license": "custom_local_lic",
                            "benchmarks": _make_benchmarks(),
                            "sectors": _make_full_sectors(),
                        }
                    ),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(Invalid, "local_daily_table_before_market_close_forbidden"):
                    collect_market_day(
                        trade_date="2026-12-18",
                        store=mstore,
                        record_kind="formal",
                        origin_kind="live_capture",
                        local_table_path=lt_intraday,
                        clock=lambda: instant("2026-12-18T12:00:00Z"),
                    )

            # R3-P1-12 & R3-P1-13 & license preservation in isolated fresh store
            with V3MarketStore(tmp_p / "r3_local_ok.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as ms_loc:
                lt_bad_const = tmp_p / "lt_bad_const.json"
                lt_bad_const.write_text(
                    json.dumps(
                        {
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T15:05:00+08:00",
                            "source_license": "custom_denied_lic",
                            "benchmarks": _make_benchmarks(),
                            "sectors": _make_full_sectors(),
                            "constituents": [{"sector_code": "SW_ELECTRONICS", "ts_code": "002371.SZ"}],
                        }
                    ),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(Invalid, "invalid_effective_from"):
                    collect_market_day(
                        trade_date="2026-12-18",
                        store=ms_loc,
                        local_table_path=lt_bad_const,
                        clock=lambda: instant("2026-12-18T12:00:00Z"),
                    )
                self.assertEqual(ms_loc.db.execute("SELECT COUNT(*) FROM v3_market_batches").fetchone()[0], 0)

                lt_ok_lic = tmp_p / "lt_ok_lic.json"
                lt_ok_lic.write_text(
                    json.dumps(
                        {
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T15:05:00+08:00",
                            "source_license": "custom_lic_preserved",
                            "benchmarks": _make_benchmarks(),
                            "sectors": _make_full_sectors(),
                        }
                    ),
                    encoding="utf-8",
                )
                # R3-P1-13: offline local_table_path must NEVER read Windows user env secrets; direct run_akshare_subprocess requires allow_network=True
                with patch("market_intelligence.v3_transport._read_windows_user_env", side_effect=AssertionError("offline_must_not_read_env")):
                    res_loc = collect_market_day(
                        trade_date="2026-12-18",
                        store=ms_loc,
                        allow_network=False,
                        local_table_path=lt_ok_lic,
                        clock=lambda: instant("2026-12-18T12:00:00Z"),
                    )
                self.assertEqual(res_loc["status"], "OK")
                snap_lic = ms_loc.load_market_snapshot_as_of("2026-12-18", "2026-12-18T12:00:00Z")
                self.assertEqual(snap_lic["domains"]["core_daily"]["source_license"], "custom_lic_preserved")
                with self.assertRaisesRegex(Invalid, "network_opt_in_required"):
                    run_akshare_subprocess(domain="flow", trade_date="2026-12-18")

            # 2. P0-09 + P1-08 + P2-02: Future parent supersedes, out-of-order 10->08 revision, macro conflict, same-digest out-of-order, same-timestamp PE tie-break, P2-02 gap report
            with V3MarketStore(tmp_p / "r3_p009.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as ms9:
                b_late = ms9.ingest_domain_batch(
                    {
                        "run_id": "live-1000",
                        "record_kind": "formal",
                        "origin_kind": "live_capture",
                        "domain": "core_daily",
                        "provider_id": "p",
                        "source_id": "s",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-18",
                        "received_at": "2026-12-18T10:00:00Z",
                        "benchmarks": _make_benchmarks(close="3400"),
                        "sectors": _make_full_sectors(),
                    }
                )
                with self.assertRaisesRegex(Invalid, "supersedes_future_parent_batch_forbidden"):
                    ms9.ingest_domain_batch(
                        {
                            "run_id": "rev-early-parent-later",
                            "record_kind": "formal",
                            "origin_kind": "revision",
                            "domain": "core_daily",
                            "provider_id": "p",
                            "source_id": "s",
                            "source_license": "personal_local_table",
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T08:00:00Z",
                            "supersedes_batch_id": b_late["batch_id"],
                            "benchmarks": _make_benchmarks(close="3391"),
                            "sectors": _make_full_sectors(),
                        }
                    )
                ms9.ingest_domain_batch(
                    {
                        "run_id": "rev-early-auto",
                        "record_kind": "formal",
                        "origin_kind": "revision",
                        "domain": "core_daily",
                        "provider_id": "p",
                        "source_id": "s",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-18",
                        "received_at": "2026-12-18T08:00:00Z",
                        "benchmarks": _make_benchmarks(close="3391"),
                        "sectors": _make_full_sectors(),
                    }
                )
                s_09 = ms9.load_market_snapshot_as_of("2026-12-18", "2026-12-18T09:00:00Z")
                self.assertFalse(s_09["eligible_for_forward_stats"])
                s_11 = ms9.load_market_snapshot_as_of("2026-12-18", "2026-12-18T11:00:00Z")
                self.assertEqual(s_11["benchmarks"][0]["close"], "3400")

                # Macro conflict on identical key MUST raise Invalid (never silent INSERT OR IGNORE)
                ms9.ingest_domain_batch(
                    {
                        "run_id": "m-c1",
                        "trade_date": "2026-12-18",
                        "received_at": "2026-12-18T10:00:00Z",
                        "domain": "macro",
                        "provider_id": "p",
                        "source_id": "same_macro_src",
                        "source_license": "personal_local_table",
                        "macro_observations": [
                            {"series_id": "CN_SHIBOR_ON", "region": "CN", "period_key": "2026-12-18", "observation_date": "2026-12-18", "value": "1.50", "unit": "pct", "released_at": "2026-12-18T03:30:00Z"}
                        ],
                    }
                )
                with self.assertRaisesRegex(Invalid, "conflicting_macro_observation"):
                    ms9.ingest_domain_batch(
                        {
                            "run_id": "m-c2",
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T10:00:00Z",
                            "domain": "macro",
                            "provider_id": "p",
                            "source_id": "same_macro_src",
                            "source_license": "personal_local_table",
                            "macro_observations": [
                                {"series_id": "CN_SHIBOR_ON", "region": "CN", "period_key": "2026-12-18", "observation_date": "2026-12-18", "value": "9.99", "unit": "pct", "released_at": "2026-12-18T03:30:00Z"}
                            ],
                        }
                    )

                # P1-08: Out-of-order identical-digest re-ingest (10->09->08) + same-timestamp PE tie-break
                ms9.ingest_domain_batch(
                    {
                        "run_id": "ooo-10",
                        "origin_kind": "historical_backfill",
                        "domain": "core_daily",
                        "provider_id": "p",
                        "source_id": "ooo_src",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-15",
                        "received_at": "2026-12-18T10:00:00Z",
                        "benchmarks": _make_benchmarks(close="3400"),
                        "sectors": _make_full_sectors(),
                    }
                )
                ms9.ingest_domain_batch(
                    {
                        "run_id": "ooo-09",
                        "origin_kind": "historical_backfill",
                        "domain": "core_daily",
                        "provider_id": "p",
                        "source_id": "ooo_src",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-15",
                        "received_at": "2026-12-18T09:00:00Z",
                        "benchmarks": _make_benchmarks(close="3401"),
                        "sectors": _make_full_sectors(),
                    }
                )
                r_ooo8 = ms9.ingest_domain_batch(
                    {
                        "run_id": "ooo-08",
                        "origin_kind": "historical_backfill",
                        "domain": "core_daily",
                        "provider_id": "p",
                        "source_id": "ooo_src",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-15",
                        "received_at": "2026-12-18T08:00:00Z",
                        "benchmarks": _make_benchmarks(close="3400"),
                        "sectors": _make_full_sectors(),
                    }
                )
                self.assertTrue(r_ooo8["written"])
                self.assertEqual(ms9.load_market_snapshot_as_of("2026-12-15", "2026-12-18T08:30:00Z")["benchmarks"][0]["close"], "3400")

                # R3-P1-11 + P2-02: unknown is_st/is_suspended = -1, missing flow tag rejects value/obtained, gap report ignores superseded core OHLC/val
                stripped_secs = [{**s, "open": None, "high": None, "low": None, "pe_ttm": None, "pb": None, "ohlc_status": "missing_ohlc", "valuation_status": "insufficient_valuation_history"} for s in _make_full_sectors()]
                ms9.ingest_domain_batch(
                    {
                        "run_id": "gap-init-14",
                        "origin_kind": "historical_backfill",
                        "domain": "core_daily",
                        "provider_id": "p",
                        "source_id": "gap_s",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-14",
                        "received_at": "2026-12-18T08:00:00Z",
                        "benchmarks": _make_benchmarks(),
                        "sectors": _make_full_sectors(),
                    }
                )
                ms9.ingest_domain_batch(
                    {
                        "run_id": "gap-sup-14",
                        "origin_kind": "revision",
                        "domain": "core_daily",
                        "provider_id": "p",
                        "source_id": "gap_s",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-14",
                        "received_at": "2026-12-18T10:00:00Z",
                        "benchmarks": [{"symbol": sym, "close": "3400", "prev_close": "3390", "pct_change": "0.29", "ohlc_status": "missing_ohlc"} for sym in ("000001.SH", "399001.SZ", "399006.SZ")],
                        "sectors": stripped_secs,
                    }
                )
                gap_14 = history_gap_report(ms9, cal, "2026-12-14", "2026-12-14")
                self.assertEqual(gap_14["valuation_present_days"], 0)
                self.assertEqual(gap_14["ohlc_extended_present_days"], 0)

                ms9.ingest_domain_batch(
                    {
                        "run_id": "const-unk-14",
                        "origin_kind": "historical_backfill",
                        "domain": "constituents",
                        "provider_id": "p",
                        "source_id": "c",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-14",
                        "received_at": "2026-12-18T10:00:00Z",
                        "constituents": [{"sector_code": "SW_ELECTRONICS", "ts_code": "002371.SZ", "effective_from": "2026-01-01"}],
                    }
                )
                c_snap = ms9.load_market_snapshot_as_of("2026-12-14", "2026-12-18T11:00:00Z", allow_backfill_replay=True)
                self.assertEqual(c_snap["constituents"][0]["is_st"], -1)
                self.assertEqual(c_snap["constituents"][0]["is_suspended"], -1)
                with self.assertRaisesRegex(Invalid, "missing_flow_tag_must_not_carry_value_or_obtained_status"):
                    ms9.ingest_domain_batch(
                        {
                            "run_id": "bad-flow-zero",
                            "trade_date": "2026-12-14",
                            "received_at": "2026-12-18T10:00:00Z",
                            "domain": "flow",
                            "provider_id": "p",
                            "source_id": "f",
                            "source_license": "personal_local_table",
                            "flows": [{"flow_kind": "northbound", "disclosure_tag": "missing", "value_cny": "0", "status": "obtained"}],
                        }
                    )

            # 3. R3-P0-13 + R3-P1-11: SZSE margin row future date conflict + SW L1 static PE excluded
            with self.assertRaisesRegex(Invalid, "szse_margin_row_trade_date_mismatch"):
                parse_akshare_margin_flow_payload(
                    {
                        "status": "ok",
                        "rows": [{"exchange": "SZSE", "trade_date": "2026-12-18", "rows": [{"信用交易日期": "20261221", "融资余额": 8}]}],
                    },
                    trade_date="2026-12-18",
                )
            self.assertEqual(
                parse_akshare_sw_l1_payload(
                    {"status": "ok", "rows": [{"指数名称": "电子", "发布日期": "2026-12-18", "静态市盈率": "99.0"}]},
                    trade_date="2026-12-18",
                    taxonomy=tax,
                ),
                [],
            )

            # 4. P0-08: V2 DB inactive alternate batch does NOT overwrite active V2 batch, and JSON/CSV backdates blocked
            v2_db = tmp_p / "v2_inactive_chk.sqlite3"
            tax_v2 = load_v2_taxonomy()
            with V2MarketStore(v2_db) as v2s:
                base_doc = {
                    "run_id": "v2-active-08",
                    "source_id": "v2_daily_market_bundle",
                    "source_license": "v2_public_market_bundle",
                    "requested_date": "2026-12-10",
                    "received_at": "2026-12-10T08:00:00Z",
                    "taxonomy_version": tax_v2.taxonomy_version,
                    "backfill_with_current_constituents": False,
                    "market_summary": {"trade_date": "2026-12-10", "market_scope": "SSE_SZSE", "turnover": "900000000000", "turnover_unit": "CNY", "volume": None, "volume_unit": None},
                    "benchmarks": [
                        {"trade_date": "2026-12-10", "symbol": s, "close": "3400", "prev_close": "3390", "pct_change": "0.29", "turnover": None, "turnover_unit": None, "volume": None, "volume_unit": None}
                        for s in ("000001.SH", "399001.SZ", "399006.SZ")
                    ],
                    "sectors": [
                        {"trade_date": "2026-12-10", "sector": sc.sector_code, "close": "2000", "pct_change": "1.0", "turnover": "20000000000", "turnover_unit": "CNY", "volume": None, "volume_unit": None}
                        for sc in tax_v2.sectors
                    ],
                }
                b1 = parse_market_json(json.dumps(base_doc).encode("utf-8"))
                r1_v2 = v2s.ingest_batch(b1)
                alt_doc = {
                    **base_doc,
                    "run_id": "v2-inact-10",
                    "source_id": "alt_source",
                    "received_at": "2026-12-10T10:00:00Z",
                    "benchmarks": [
                        {**bk, "close": "3500", "pct_change": "3.24"}
                        for bk in base_doc["benchmarks"]
                    ],
                }
                b2 = parse_market_json(json.dumps(alt_doc).encode("utf-8"))
                r2_v2 = v2s.ingest_batch(b2)
                v2s.db.execute("UPDATE v2_market_batches SET is_active = 1 WHERE batch_id = ?", (r1_v2["batch_id"],))
                v2s.db.execute("UPDATE v2_market_batches SET is_active = 0, supersedes_batch_id = NULL WHERE batch_id = ?", (r2_v2["batch_id"],))
                v2s.db.commit()
            with V3MarketStore(tmp_p / "v3_from_v2_inact.sqlite3") as ms_v2:
                imp = ms_v2.import_from_v2_market_db(v2_db)
                self.assertEqual(imp["skipped_inactive_batches"], 1)
                snap_10 = ms_v2.load_market_snapshot_as_of("2026-12-10", "2026-12-10T11:00:00Z", allow_backfill_replay=True)
                self.assertEqual(snap_10["benchmarks"][0]["close"], "3400")

                h_top_back = tmp_p / "h_top_back.json"
                h_top_back.write_text(
                    json.dumps(
                        {
                            "received_at": "2026-12-18T11:00:00Z",
                            "daily_batches": [{"trade_date": "2026-12-11", "benchmarks": _make_benchmarks()}],
                        }
                    ),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(Invalid, "history_json_received_at_backdate_forbidden"):
                    import_local_history_json(store=ms_v2, json_path=h_top_back, received_at_utc="2026-12-18T08:00:00Z")
                h_mac_back = tmp_p / "h_mac_back.json"
                h_mac_back.write_text(
                    json.dumps(
                        {
                            "received_at": "2026-12-18T08:00:00Z",
                            "macro_observations": [{"series_id": "CN_SHIBOR_ON", "region": "CN", "period_key": "2026-12-18", "observation_date": "2026-12-18", "value": "1.5", "unit": "pct", "released_at": "2026-12-18T03:00:00Z", "received_at": "2026-12-18T11:00:00Z"}],
                        }
                    ),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(Invalid, "history_json_macro_received_at_backdate_forbidden"):
                    import_local_history_json(store=ms_v2, json_path=h_mac_back)

    def test_round4_market_and_history_defenses(self):
        cal = build_builtin_v3_calendar()
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            with V3MarketStore(tmp_p / "r4_mkt.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as ms:
                # 1. P0-07: Benchmark / sector future row-level trade_date rejected
                fut_bench = _make_benchmarks()
                fut_bench[0]["trade_date"] = "2026-12-21"
                with self.assertRaisesRegex(Invalid, "row_trade_date_mismatch_with_batch:benchmarks"):
                    ms.ingest_domain_batch(
                        {
                            "run_id": "fut-b-row",
                            "record_kind": "formal",
                            "origin_kind": "live_capture",
                            "domain": "core_daily",
                            "provider_id": "p",
                            "source_id": "s",
                            "source_license": "personal_local_table",
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T08:00:00Z",
                            "benchmarks": fut_bench,
                            "sectors": _make_full_sectors(),
                        }
                    )
                fut_secs = _make_full_sectors()
                fut_secs[0]["trade_date"] = "2026-12-25"
                with self.assertRaisesRegex(Invalid, "row_trade_date_mismatch_with_batch:sectors"):
                    ms.ingest_domain_batch(
                        {
                            "run_id": "fut-s-row",
                            "record_kind": "formal",
                            "origin_kind": "live_capture",
                            "domain": "core_daily",
                            "provider_id": "p",
                            "source_id": "s",
                            "source_license": "personal_local_table",
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T08:00:00Z",
                            "benchmarks": _make_benchmarks(),
                            "sectors": fut_secs,
                        }
                    )

                # 2. P0-07: Intraday ohlc_extended rejected + incomplete core_daily cannot use ohlc_extended to gain forward eligibility
                with self.assertRaisesRegex(Invalid, "live_capture_before_market_close_forbidden"):
                    ms.ingest_domain_batch(
                        {
                            "run_id": "intra-ohlc",
                            "record_kind": "formal",
                            "origin_kind": "live_capture",
                            "domain": "ohlc_extended",
                            "provider_id": "p",
                            "source_id": "s",
                            "source_license": "personal_local_table",
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T03:00:00Z",
                            "benchmarks": _make_benchmarks(),
                        }
                    )
                ms.ingest_domain_batch(
                    {
                        "run_id": "incomplete-core-2b",
                        "record_kind": "formal",
                        "origin_kind": "live_capture",
                        "domain": "core_daily",
                        "provider_id": "p",
                        "source_id": "s",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-18",
                        "received_at": "2026-12-18T08:00:00Z",
                        "benchmarks": _make_benchmarks()[:2],
                        "sectors": _make_full_sectors(),
                    }
                )
                ms.ingest_domain_batch(
                    {
                        "run_id": "postclose-ohlc-3rd",
                        "record_kind": "formal",
                        "origin_kind": "live_capture",
                        "domain": "ohlc_extended",
                        "provider_id": "p",
                        "source_id": "s",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-18",
                        "received_at": "2026-12-18T08:05:00Z",
                        "benchmarks": [_make_benchmarks()[2]],
                    }
                )
                snap_inc = ms.load_market_snapshot_as_of("2026-12-18", "2026-12-18T09:00:00Z")
                self.assertFalse(snap_inc["eligible_for_forward_stats"])

                # 3. P1-08: Forged caller batch_digest rejected
                with self.assertRaisesRegex(Invalid, "batch_digest_mismatch"):
                    ms.ingest_domain_batch(
                        {
                            "run_id": "bad-dig-mac",
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T08:00:00Z",
                            "domain": "macro",
                            "provider_id": "p",
                            "source_id": "s",
                            "source_license": "personal_local_table",
                            "batch_digest": "deadbeef" * 8,
                            "macro_observations": [{"series_id": "CN_SHIBOR_ON", "region": "CN", "period_key": "2026-12-18", "observation_date": "2026-12-18", "value": "1.45", "unit": "pct", "released_at": "2026-12-18T03:30:00Z"}],
                        }
                    )

            # 4. R3-P1-12 + R3-P1-13: Local bad constituent close leaves 0 core_daily batches; offline transport ignores env tokens; "false" rejected
            with V3MarketStore(tmp_p / "r4_clean.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as ms_c:
                bad_c = tmp_p / "bad_close_const.json"
                bad_c.write_text(
                    json.dumps(
                        {
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T15:05:00+08:00",
                            "benchmarks": _make_benchmarks(),
                            "sectors": _make_full_sectors(),
                            "constituents": [
                                {"sector_code": "SW_ELECTRONICS", "ts_code": "002371.SZ", "effective_from": "2026-01-01", "close": "oops"}
                            ],
                        }
                    ),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(Invalid, "invalid_stock_close"):
                    collect_market_day(trade_date="2026-12-18", store=ms_c, local_table_path=bad_c)
                self.assertEqual(ms_c.db.execute("SELECT COUNT(*) FROM v3_market_batches").fetchone()[0], 0)

                seen_hosts: list[str] = []

                def env_spy_tr(req):
                    seen_hosts.append(req["host"])
                    return 200, {}, b"{}"

                ok_c = tmp_p / "ok_const.json"
                ok_c.write_text(
                    json.dumps(
                        {
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T15:05:00+08:00",
                            "benchmarks": _make_benchmarks(),
                            "sectors": _make_full_sectors(),
                        }
                    ),
                    encoding="utf-8",
                )
                with patch.dict(os.environ, {"TUSHARE_TOKEN": "env_ts_leak", "DATA369_API_KEY": "env_369_leak"}, clear=True):
                    with patch("market_intelligence.v3_transport._read_windows_user_env", return_value=None):
                        res_off = collect_market_day(
                            trade_date="2026-12-18",
                            store=ms_c,
                            allow_network=False,
                            transport=env_spy_tr,
                            local_table_path=ok_c,
                            akshare_runner=lambda d, td: {"status": "empty", "rows": []},
                        )
                self.assertEqual(res_off["status"], "OK")
                self.assertEqual(seen_hosts, [])
                with self.assertRaisesRegex(Invalid, "allow_network_must_be_bool"):
                    collect_market_day(
                        trade_date="2026-12-18",
                        store=ms_c,
                        allow_network="false",  # type: ignore[arg-type]
                        local_table_path=ok_c,
                    )

            # 5. R3-P0-13: SZSE conflicting date keys in same row
            with self.assertRaisesRegex(Invalid, "margin_row_conflicting_trade_dates"):
                parse_akshare_margin_flow_payload(
                    {
                        "status": "ok",
                        "rows": [{"exchange": "SZSE", "trade_date": "2026-12-18", "rows": [{"信用交易日期": "20261218", "交易日期": "20261221", "融资余额": 8}]}],
                    },
                    trade_date="2026-12-18",
                )

            # 6. P0-08 + P2-02: History JSON record_kind mismatch, nested macro backdate, duplicate CSV columns, gap_report as_of_utc
            with V3MarketStore(tmp_p / "r4_hist.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as ms_h:
                h_rk = tmp_p / "h_rk.json"
                h_rk.write_text(
                    json.dumps({"daily_batches": [{"record_kind": "replay", "trade_date": "2026-12-14", "benchmarks": _make_benchmarks()}]}),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(Invalid, "history_json_record_kind_mismatch"):
                    import_local_history_json(store=ms_h, json_path=h_rk, record_kind="formal")

                h_nested = tmp_p / "h_nested.json"
                h_nested.write_text(
                    json.dumps(
                        {
                            "daily_batches": [
                                {
                                    "trade_date": "2026-12-14",
                                    "received_at": "2026-12-18T08:00:00Z",
                                    "benchmarks": _make_benchmarks(),
                                    "macro_observations": [
                                        {"series_id": "CN_SHIBOR_ON", "region": "CN", "period_key": "2026-12-14", "observation_date": "2026-12-14", "value": "1.5", "unit": "pct", "released_at": "2026-12-14T03:30:00Z", "received_at": "2026-12-18T11:00:00Z"}
                                    ],
                                }
                            ]
                        }
                    ),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(Invalid, "history_json_macro_received_at_backdate_forbidden"):
                    import_local_history_json(store=ms_h, json_path=h_nested)

                dup_csv = tmp_p / "dup_hdr.csv"
                dup_csv.write_text(
                    "series_id,region,period_key,observation_date,value,unit,released_at,received_at,received_at\n"
                    "CN_SHIBOR_ON,CN,2026-12-14,2026-12-14,1.5,pct,2026-12-14T03:30:00Z,2026-12-18T11:00:00Z,2026-12-18T07:00:00Z\n",
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(Invalid, "macro_csv_duplicate_header_columns"):
                    import_local_macro_csv(store=ms_h, csv_path=dup_csv, received_at_utc="2026-12-18T08:00:00Z")

                ms_h.ingest_domain_batch(
                    {
                        "run_id": "late-bf-14",
                        "origin_kind": "historical_backfill",
                        "domain": "core_daily",
                        "provider_id": "p",
                        "source_id": "s",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-14",
                        "received_at": "2026-12-18T11:00:00Z",
                        "benchmarks": _make_benchmarks(),
                        "sectors": _make_full_sectors(),
                    }
                )
                gap_early = history_gap_report(
                    ms_h,
                    cal,
                    "2026-12-14",
                    "2026-12-14",
                    as_of_utc="2026-12-18T09:00:00Z",
                )
                self.assertEqual(gap_early["core_present_days"], 0)
                self.assertEqual(gap_early["missing_core_days"], ["2026-12-14"])

    def test_round5_market_isolation_eligibility_and_parser_defenses(self):
        from market_intelligence.v3_market_collect import (
            parse_akshare_benchmark_ohlc_payload,
            parse_tushare_benchmarks,
        )

        cal = build_builtin_v3_calendar()
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            # 1. R5-06: Row-level record_kind / received_at leakage across local table, history JSON, CSV, direct macro
            with V3MarketStore(tmp_p / "r5_iso.sqlite3", clock=lambda: instant("2026-12-18T12:00:00Z")) as ms:
                # 1a) Local formal table with replay sector row or late received_at on sector row
                bad_sec = _make_full_sectors()
                bad_sec[0]["record_kind"] = "replay"
                loc_rk = tmp_p / "loc_row_rk.json"
                loc_rk.write_text(
                    json.dumps(
                        {
                            "record_kind": "formal",
                            "origin_kind": "live_capture",
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T08:00:00Z",
                            "benchmarks": _make_benchmarks(),
                            "sectors": bad_sec,
                        }
                    ),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(Invalid, "row_record_kind_mismatch:sectors"):
                    collect_market_day(
                        trade_date="2026-12-18",
                        store=ms,
                        local_table_path=loc_rk,
                        akshare_runner=lambda d, td: {"status": "empty", "rows": []},
                    )
                self.assertEqual(ms.db.execute("SELECT COUNT(*) FROM v3_market_batches").fetchone()[0], 0)

                bad_sec2 = _make_full_sectors()
                bad_sec2[0]["received_at"] = "2026-12-18T11:00:00Z"
                loc_rec = tmp_p / "loc_row_rec.json"
                loc_rec.write_text(
                    json.dumps(
                        {
                            "record_kind": "formal",
                            "origin_kind": "live_capture",
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T08:00:00Z",
                            "benchmarks": _make_benchmarks(),
                            "sectors": bad_sec2,
                        }
                    ),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(Invalid, "row_received_at_after_batch:sectors"):
                    collect_market_day(
                        trade_date="2026-12-18",
                        store=ms,
                        local_table_path=loc_rec,
                        akshare_runner=lambda d, td: {"status": "empty", "rows": []},
                    )
                self.assertEqual(ms.db.execute("SELECT COUNT(*) FROM v3_market_batches").fetchone()[0], 0)

                # 1b) History JSON top-level & nested macro row record_kind mismatch
                h_top_m = tmp_p / "h_top_macro_rk.json"
                h_top_m.write_text(
                    json.dumps(
                        {
                            "trade_date": "2026-12-14",
                            "macro_observations": [
                                {
                                    "series_id": "CN_SHIBOR_ON",
                                    "region": "CN",
                                    "period_key": "2026-12-14",
                                    "observation_date": "2026-12-14",
                                    "value": "1.5",
                                    "unit": "pct",
                                    "released_at": "2026-12-14T03:30:00Z",
                                    "record_kind": "replay",
                                }
                            ],
                        }
                    ),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(Invalid, "history_json_row_record_kind_mismatch"):
                    import_local_history_json(store=ms, json_path=h_top_m, record_kind="formal")

                h_nest_m = tmp_p / "h_nest_macro_rk.json"
                h_nest_m.write_text(
                    json.dumps(
                        {
                            "daily_batches": [
                                {
                                    "trade_date": "2026-12-14",
                                    "benchmarks": _make_benchmarks(),
                                    "macro_observations": [
                                        {
                                            "series_id": "CN_SHIBOR_ON",
                                            "region": "CN",
                                            "period_key": "2026-12-14",
                                            "observation_date": "2026-12-14",
                                            "value": "1.5",
                                            "unit": "pct",
                                            "released_at": "2026-12-14T03:30:00Z",
                                            "record_kind": "replay",
                                        }
                                    ],
                                }
                            ]
                        }
                    ),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(Invalid, "history_json_row_record_kind_mismatch"):
                    import_local_history_json(store=ms, json_path=h_nest_m, record_kind="formal")

                # 1c) Macro CSV row with drill record_kind
                csv_rk = tmp_p / "macro_rk.csv"
                csv_rk.write_text(
                    "series_id,region,period_key,observation_date,value,unit,released_at,record_kind\n"
                    "CN_SHIBOR_ON,CN,2026-12-14,2026-12-14,1.5,pct,2026-12-14T03:30:00Z,drill\n",
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(Invalid, "macro_csv_record_kind_mismatch"):
                    import_local_macro_csv(store=ms, csv_path=csv_rk, record_kind="formal")

                # 1d) Direct macro batch at 08Z with row received_at=11Z rejected
                with self.assertRaisesRegex(Invalid, "row_received_at_after_batch:macro_observations"):
                    ms.ingest_domain_batch(
                        {
                            "run_id": "macro-late-row",
                            "record_kind": "formal",
                            "origin_kind": "live_capture",
                            "domain": "macro",
                            "provider_id": "p",
                            "source_id": "s",
                            "source_license": "personal_local_table",
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T08:00:00Z",
                            "macro_observations": [
                                {
                                    "series_id": "CN_SHIBOR_ON",
                                    "region": "CN",
                                    "period_key": "2026-12-18",
                                    "observation_date": "2026-12-18",
                                    "value": "1.6",
                                    "unit": "pct",
                                    "released_at": "2026-12-18T03:30:00Z",
                                    "received_at": "2026-12-18T11:00:00Z",
                                }
                            ],
                        }
                    )

                # 2. R5-11: Bad flows.raw_unit=["x"] fails upfront BEFORE committing core_daily
                bad_flow_loc = tmp_p / "bad_flow_unit.json"
                bad_flow_loc.write_text(
                    json.dumps(
                        {
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T15:05:00+08:00",
                            "benchmarks": _make_benchmarks(),
                            "sectors": _make_full_sectors(),
                            "flows": [
                                {
                                    "flow_kind": "market_margin_balance",
                                    "disclosure_tag": "exchange_official",
                                    "value_cny": "1000000",
                                    "raw_unit": ["x"],
                                    "status": "obtained",
                                }
                            ],
                        }
                    ),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(Invalid, "invalid_flow_raw_unit_must_be_str"):
                    collect_market_day(
                        trade_date="2026-12-18",
                        store=ms,
                        local_table_path=bad_flow_loc,
                        akshare_runner=lambda d, td: {"status": "empty", "rows": []},
                    )
                self.assertEqual(ms.db.execute("SELECT COUNT(*) FROM v3_market_batches").fetchone()[0], 0)

                # 3. R5-12 & R5-17: Past live flow ineligible, Saturday core refused, string is_valid_for_coverage refused, non-bool allow_backfill_replay refused
                ms.ingest_domain_batch(
                    {
                        "run_id": "core-17",
                        "record_kind": "formal",
                        "origin_kind": "live_capture",
                        "domain": "core_daily",
                        "provider_id": "p",
                        "source_id": "s",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-17",
                        "received_at": "2026-12-17T08:00:00Z",
                        "benchmarks": _make_benchmarks(),
                        "sectors": _make_full_sectors(),
                    }
                )
                ms.ingest_domain_batch(
                    {
                        "run_id": "flow-17-late",
                        "record_kind": "formal",
                        "origin_kind": "live_capture",
                        "domain": "flow",
                        "provider_id": "p",
                        "source_id": "s",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-17",
                        "received_at": "2026-12-18T08:00:00Z",
                        "flows": [
                            {
                                "flow_kind": "market_margin_balance",
                                "disclosure_tag": "exchange_official",
                                "value_cny": "1000000",
                                "raw_unit": "CNY",
                                "status": "obtained",
                            }
                        ],
                    }
                )
                snap_17 = ms.load_market_snapshot_as_of("2026-12-17", "2026-12-18T09:00:00Z")
                self.assertIsNotNone(snap_17)
                self.assertFalse(snap_17["eligible_for_forward_stats"])

                with self.assertRaisesRegex(Invalid, "non_trading_day_live_capture_forbidden"):
                    ms.ingest_domain_batch(
                        {
                            "run_id": "sat-live",
                            "record_kind": "formal",
                            "origin_kind": "live_capture",
                            "domain": "core_daily",
                            "provider_id": "p",
                            "source_id": "s",
                            "source_license": "personal_local_table",
                            "trade_date": "2026-12-19",
                            "received_at": "2026-12-19T08:00:00Z",
                            "benchmarks": _make_benchmarks(),
                            "sectors": _make_full_sectors(),
                        }
                    )

                str_cov_secs = _make_full_sectors()
                for s_item in str_cov_secs:
                    s_item["is_valid_for_coverage"] = "false"
                with self.assertRaisesRegex(Invalid, "invalid_is_valid_for_coverage_must_be_bool"):
                    ms.ingest_domain_batch(
                        {
                            "run_id": "str-cov",
                            "record_kind": "formal",
                            "origin_kind": "live_capture",
                            "domain": "core_daily",
                            "provider_id": "p",
                            "source_id": "s",
                            "source_license": "personal_local_table",
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T08:00:00Z",
                            "benchmarks": _make_benchmarks(),
                            "sectors": str_cov_secs,
                        }
                    )

                with self.assertRaisesRegex(Invalid, "allow_backfill_replay_must_be_bool"):
                    ms.load_market_snapshot_as_of(
                        "2026-12-17",
                        "2026-12-18T09:00:00Z",
                        allow_backfill_replay="false",  # type: ignore[arg-type]
                    )

            # 4. R5-13: Tushare duplicate fields & AkShare conflicting dates
            dup_ts_body = json.dumps(
                {
                    "code": 0,
                    "data": {
                        "fields": ["ts_code", "trade_date", "trade_date", "open", "high", "low", "close", "pct_chg"],
                        "items": [["000001.SH", "20261217", "20261218", 3400, 3410, 3390, 3405, 0.5]],
                    },
                }
            ).encode("utf-8")
            with self.assertRaisesRegex(Invalid, "tushare_duplicate_fields"):
                parse_tushare_benchmarks(dup_ts_body, trade_date="2026-12-18")

            with self.assertRaisesRegex(Invalid, "akshare_sw_l1_conflicting_dates"):
                parse_akshare_sw_l1_payload(
                    {
                        "status": "ok",
                        "rows": [{"指数名称": "银行", "发布日期": "2026-12-18", "trade_date": "2026-12-21", "市盈率": "6.2"}],
                    },
                    trade_date="2026-12-18",
                )
            with self.assertRaisesRegex(Invalid, "akshare_benchmark_ohlc_conflicting_dates"):
                parse_akshare_benchmark_ohlc_payload(
                    {
                        "status": "ok",
                        "rows": [{"symbol": "000001.SH", "日期": "2026-12-18", "trade_date": "2026-12-21", "open": 3400, "high": 3410, "low": 3390, "close": 3405}],
                    },
                    trade_date="2026-12-18",
                )
            _ = cal

    def test_round6_regressions(self):
        import contextlib
        import io
        import json
        import sys
        import tempfile
        import types
        from pathlib import Path
        from unittest.mock import patch

        from market_intelligence.models import Invalid, instant
        from market_intelligence.v3_history import import_local_history_json
        from market_intelligence.v3_market_collect import (
            _AKSHARE_HELPER_SCRIPT,
            collect_market_day,
            parse_akshare_benchmark_ohlc_payload,
        )
        from market_intelligence.v3_market_store import V3MarketStore

        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            with V3MarketStore(tmp_p / "r6_market.sqlite3", clock=lambda: instant("2026-12-18T08:00:00Z")) as ms:
                # 1. P0-04: Untrimmed/non-str record_kind & origin_kind rejected in store and collector
                for bad_rk in (" formal ", 123):
                    with self.assertRaisesRegex(Invalid, "invalid_record_kind"):
                        ms.ingest_domain_batch(
                            {
                                "run_id": "bad-rk",
                                "record_kind": bad_rk,  # type: ignore[arg-type]
                                "origin_kind": "live_capture",
                                "domain": "core_daily",
                                "provider_id": "p",
                                "source_id": "s",
                                "source_license": "personal_local_table",
                                "trade_date": "2026-12-18",
                                "received_at": "2026-12-18T08:00:00Z",
                                "benchmarks": _make_benchmarks(),
                                "sectors": _make_full_sectors(),
                            }
                        )
                    with self.assertRaisesRegex(Invalid, "invalid_record_kind"):
                        collect_market_day(
                            trade_date="2026-12-18",
                            store=ms,
                            record_kind=bad_rk,  # type: ignore[arg-type]
                            akshare_runner=lambda d, td: {"status": "empty", "rows": []},
                        )
                for bad_ok in (" live_capture ", 456):
                    with self.assertRaisesRegex(Invalid, "invalid_origin_kind"):
                        ms.ingest_domain_batch(
                            {
                                "run_id": "bad-ok",
                                "record_kind": "formal",
                                "origin_kind": bad_ok,  # type: ignore[arg-type]
                                "domain": "core_daily",
                                "provider_id": "p",
                                "source_id": "s",
                                "source_license": "personal_local_table",
                                "trade_date": "2026-12-18",
                                "received_at": "2026-12-18T08:00:00Z",
                                "benchmarks": _make_benchmarks(),
                                "sectors": _make_full_sectors(),
                            }
                        )
                    with self.assertRaisesRegex(Invalid, "invalid_origin_kind"):
                        collect_market_day(
                            trade_date="2026-12-18",
                            store=ms,
                            origin_kind=bad_ok,  # type: ignore[arg-type]
                            akshare_runner=lambda d, td: {"status": "empty", "rows": []},
                        )

                # P0-04: Row-level received_at before 15:00 CST or date mismatch rejected in store & collector
                pre_close_ts = "2026-12-18T14:55:00+08:00"
                bad_benches = _make_benchmarks()
                bad_benches[0]["received_at"] = pre_close_ts
                with self.assertRaisesRegex(Invalid, "row_received_at_before_market_close_or_date_mismatch:benchmarks"):
                    ms.ingest_domain_batch(
                        {
                            "run_id": "row-preclose-b",
                            "record_kind": "formal",
                            "origin_kind": "live_capture",
                            "domain": "core_daily",
                            "provider_id": "p",
                            "source_id": "s",
                            "source_license": "personal_local_table",
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T15:10:00+08:00",
                            "benchmarks": bad_benches,
                            "sectors": _make_full_sectors(),
                        }
                    )
                with self.assertRaisesRegex(Invalid, "row_received_at_before_market_close_or_date_mismatch:constituents"):
                    ms.ingest_domain_batch(
                        {
                            "run_id": "row-preclose-c",
                            "record_kind": "formal",
                            "origin_kind": "live_capture",
                            "domain": "constituents",
                            "provider_id": "p",
                            "source_id": "s",
                            "source_license": "personal_local_table",
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T15:10:00+08:00",
                            "constituents": [
                                {
                                    "sector_code": "SW_BANK",
                                    "ts_code": "600036.SH",
                                    "stock_name": "招商银行",
                                    "effective_from": "2021-01-01",
                                    "received_at": pre_close_ts,
                                }
                            ],
                        }
                    )
                with self.assertRaisesRegex(Invalid, "row_received_at_before_market_close_or_date_mismatch:flows"):
                    ms.ingest_domain_batch(
                        {
                            "run_id": "row-preclose-f",
                            "record_kind": "formal",
                            "origin_kind": "live_capture",
                            "domain": "flow",
                            "provider_id": "p",
                            "source_id": "s",
                            "source_license": "personal_local_table",
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T15:10:00+08:00",
                            "flows": [
                                {
                                    "flow_kind": "market_margin_balance",
                                    "disclosure_tag": "exchange_official",
                                    "value_cny": "1000000",
                                    "raw_unit": "CNY",
                                    "status": "obtained",
                                    "received_at": pre_close_ts,
                                }
                            ],
                        }
                    )

                bad_loc_c = tmp_p / "bad_loc_const_rec.json"
                bad_loc_c.write_text(
                    json.dumps(
                        {
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T15:10:00+08:00",
                            "benchmarks": _make_benchmarks(),
                            "sectors": _make_full_sectors(),
                            "constituents": [
                                {
                                    "sector_code": "SW_BANK",
                                    "ts_code": "600036.SH",
                                    "stock_name": "招商银行",
                                    "effective_from": "2021-01-01",
                                    "received_at": pre_close_ts,
                                }
                            ],
                        }
                    ),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(
                    Invalid,
                    "local_daily_table_row_before_market_close_or_date_mismatch:constituents",
                ):
                    collect_market_day(
                        trade_date="2026-12-18",
                        store=ms,
                        local_table_path=bad_loc_c,
                        akshare_runner=lambda d, td: {"status": "empty", "rows": []},
                    )
                self.assertEqual(ms.db.execute("SELECT COUNT(*) FROM v3_market_batches").fetchone()[0], 0)

                # 2. P1-07: Root origin_kind guard & atomic rollback across multiple history batches
                h_root_ok = tmp_p / "h_bad_root_origin.json"
                h_root_ok.write_text(
                    json.dumps(
                        {
                            "origin_kind": "live_capture",
                            "daily_batches": [
                                {
                                    "trade_date": "2026-12-14",
                                    "benchmarks": _make_benchmarks(),
                                    "sectors": _make_full_sectors(),
                                }
                            ],
                        }
                    ),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(Invalid, "history_json_forbids_origin_kind"):
                    import_local_history_json(store=ms, json_path=h_root_ok, record_kind="formal")

                bad_secs_b2 = _make_full_sectors()
                bad_secs_b2[1]["sector_code"] = bad_secs_b2[0]["sector_code"]
                h_atomic = tmp_p / "h_atomic_fail.json"
                h_atomic.write_text(
                    json.dumps(
                        {
                            "received_at": "2026-12-18T08:00:00Z",
                            "daily_batches": [
                                {
                                    "trade_date": "2026-12-14",
                                    "benchmarks": _make_benchmarks(),
                                    "sectors": _make_full_sectors(),
                                },
                                {
                                    "trade_date": "2026-12-15",
                                    "benchmarks": _make_benchmarks(),
                                    "sectors": bad_secs_b2,
                                },
                            ],
                        }
                    ),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(Invalid, "duplicate_sector_code"):
                    import_local_history_json(store=ms, json_path=h_atomic, record_kind="formal")
                self.assertEqual(ms.db.execute("SELECT COUNT(*) FROM v3_market_batches").fetchone()[0], 0)

                # 3. P1-12: local_data macro_observations upfront rejection & successful persistence
                bad_loc_m = tmp_p / "bad_loc_macro.json"
                bad_loc_m.write_text(
                    json.dumps(
                        {
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T15:10:00+08:00",
                            "benchmarks": _make_benchmarks(),
                            "sectors": _make_full_sectors(),
                            "macro_observations": [
                                {
                                    "series_id": "CN_LPR_1Y",
                                    "region": "CN",
                                    "period_key": "2026-12",
                                    "observation_date": "2026-12-18",
                                    "released_at": "2026-12-18T01:30:00Z",
                                }
                            ],
                        }
                    ),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(Invalid, "missing_local_macro_value"):
                    collect_market_day(
                        trade_date="2026-12-18",
                        store=ms,
                        local_table_path=bad_loc_m,
                        akshare_runner=lambda d, td: {"status": "empty", "rows": []},
                    )
                self.assertEqual(ms.db.execute("SELECT COUNT(*) FROM v3_market_batches").fetchone()[0], 0)

                ok_loc_m = tmp_p / "ok_loc_macro.json"
                ok_loc_m.write_text(
                    json.dumps(
                        {
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T15:10:00+08:00",
                            "benchmarks": _make_benchmarks(),
                            "sectors": _make_full_sectors(),
                            "macro_observations": [
                                {
                                    "series_id": "CN_LPR_1Y",
                                    "region": "CN",
                                    "period_key": "2026-12",
                                    "observation_date": "2026-12-18",
                                    "value": "3.15",
                                    "unit": "pct",
                                    "released_at": "2026-12-18T01:30:00Z",
                                }
                            ],
                        }
                    ),
                    encoding="utf-8",
                )
                col_m = collect_market_day(
                    trade_date="2026-12-18",
                    store=ms,
                    local_table_path=ok_loc_m,
                    akshare_runner=lambda d, td: {"status": "empty", "rows": []},
                )
                self.assertEqual(col_m["domain_outcomes"]["local_macro"], {"status": "obtained", "count": 1})
                m_rows_db = ms.db.execute(
                    "SELECT series_id, value, source_id FROM v3_macro_observations"
                ).fetchall()
                self.assertEqual(len(m_rows_db), 1)
                self.assertEqual(dict(m_rows_db[0]), {"series_id": "CN_LPR_1Y", "value": "3.15", "source_id": "local_macro_table"})

            # 4. P1-10: _AKSHARE_HELPER_SCRIPT preserves conflicting date columns for parent detection
            class _FakeDF:
                def __init__(self, rows):
                    self._rows = list(rows)

                @property
                def empty(self):
                    return not self._rows

                def notnull(self):
                    return self

                def where(self, _cond, _other=None):
                    return self

                def to_dict(self, orient="records"):
                    assert orient == "records"
                    return list(self._rows)

            fake_ak = types.ModuleType("akshare")
            fake_ak.index_zh_a_hist = lambda **kw: _FakeDF(  # type: ignore[attr-defined]
                [
                    {
                        "日期": "2026-12-18",
                        "trade_date": "2026-12-21",
                        "open": 3400,
                        "high": 3410,
                        "low": 3390,
                        "close": 3405,
                        "amount": 100000000000,
                        "volume": 1000000000,
                    }
                ]
            )
            fake_out = io.StringIO()
            fake_in = io.StringIO(json.dumps({"domain": "benchmark_ohlc", "trade_date": "2026-12-18"}))
            with (
                patch.dict(sys.modules, {"akshare": fake_ak}),
                patch.object(sys, "stdin", fake_in),
                contextlib.redirect_stdout(fake_out),
            ):
                exec(compile(_AKSHARE_HELPER_SCRIPT, "<ak_helper>", "exec"), {})
            marker = [ln for ln in fake_out.getvalue().splitlines() if ln.startswith("__V3_AKSHARE_JSON__=")][-1]
            helper_payload = json.loads(marker.split("=", 1)[1])
            self.assertEqual(helper_payload["status"], "ok")
            with self.assertRaisesRegex(Invalid, "akshare_benchmark_ohlc_conflicting_dates"):
                parse_akshare_benchmark_ohlc_payload(helper_payload, trade_date="2026-12-18")

    def test_round7_regressions(self):
        import contextlib
        import io
        import json
        import sys
        import tempfile
        import types
        from pathlib import Path
        from unittest.mock import patch

        from market_intelligence.models import Invalid, instant
        from market_intelligence.v3_history import import_local_history_json
        from market_intelligence.v3_market_collect import (
            _AKSHARE_HELPER_SCRIPT,
            collect_market_day,
            load_local_market_table,
            parse_akshare_benchmark_ohlc_payload,
        )
        from market_intelligence.v3_market_store import V3MarketStore

        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            # 1. P0-3: Pre-fetch post-close gate blocks capture starting at 14:59:59 CST even if 2nd tick is 15:00:01 CST
            with V3MarketStore(tmp_p / "r7_preclose.sqlite3", clock=lambda: instant("2026-12-18T08:00:00Z")) as ms:
                clks = iter([instant("2026-12-18T14:59:59+08:00"), instant("2026-12-18T15:00:01+08:00")])
                tr_calls = 0
                ak_calls = 0

                def trap_tr(_req):
                    nonlocal tr_calls
                    tr_calls += 1
                    return 200, {}, b"{}"

                def trap_ak(_dom, _td):
                    nonlocal ak_calls
                    ak_calls += 1
                    return {"status": "empty", "rows": []}

                with self.assertRaisesRegex(Invalid, "live_capture_before_market_close_forbidden"):
                    collect_market_day(
                        trade_date="2026-12-18",
                        store=ms,
                        transport=trap_tr,
                        tushare_token="tok_dummy_r8_secret",
                        api_key_369="key_dummy_r8_secret",
                        clock=lambda: next(clks),
                        akshare_runner=trap_ak,
                    )
                self.assertEqual(tr_calls, 0)
                self.assertEqual(ak_calls, 0)

                # 2. P1-8: Nested caller transaction uses SAVEPOINT rollback on partial atomic batch failure
                b_pre = {
                    "run_id": "pre-row",
                    "record_kind": "formal",
                    "origin_kind": "historical_backfill",
                    "domain": "macro",
                    "provider_id": "p",
                    "source_id": "s",
                    "source_license": "personal_local_table",
                    "trade_date": "2026-12-14",
                    "received_at": "2026-12-18T08:00:00Z",
                    "macro_observations": [
                        {
                            "series_id": "CN_LPR_1Y",
                            "region": "CN",
                            "period_key": "2026-11",
                            "observation_date": "2026-11-20",
                            "value": "3.1",
                            "unit": "pct",
                            "released_at": "2026-11-20T01:30:00Z",
                        }
                    ],
                }
                ms.ingest_domain_batch(b_pre)
                bad_secs_r7 = _make_full_sectors()
                bad_secs_r7[1]["sector_code"] = bad_secs_r7[0]["sector_code"]
                ms.db.execute("BEGIN IMMEDIATE")
                with self.assertRaisesRegex(Invalid, "duplicate_sector_code"):
                    ms.ingest_domain_batches_atomic(
                        [
                            {
                                "run_id": "atomic-1",
                                "record_kind": "formal",
                                "origin_kind": "historical_backfill",
                                "domain": "core_daily",
                                "provider_id": "p",
                                "source_id": "s",
                                "source_license": "personal_local_table",
                                "trade_date": "2026-12-15",
                                "received_at": "2026-12-18T08:00:00Z",
                                "benchmarks": _make_benchmarks(),
                                "sectors": _make_full_sectors(),
                            },
                            {
                                "run_id": "atomic-2",
                                "record_kind": "formal",
                                "origin_kind": "historical_backfill",
                                "domain": "core_daily",
                                "provider_id": "p",
                                "source_id": "s",
                                "source_license": "personal_local_table",
                                "trade_date": "2026-12-16",
                                "received_at": "2026-12-18T08:00:00Z",
                                "benchmarks": _make_benchmarks(),
                                "sectors": bad_secs_r7,
                            },
                        ]
                    )
                ms.db.execute("COMMIT")
                self.assertEqual(ms.db.execute("SELECT COUNT(*) FROM v3_market_batches").fetchone()[0], 1)

            # 3. P1-9 & P2-2: macro unit=7 upfront reject + strict unpadded enums in local table and history JSON
            with V3MarketStore(tmp_p / "r7_local.sqlite3", clock=lambda: instant("2026-12-18T08:00:00Z")) as ms2:
                bad_unit_p = tmp_p / "bad_unit.json"
                bad_unit_p.write_text(
                    json.dumps(
                        {
                            "trade_date": "2026-12-18",
                            "received_at": "2026-12-18T15:10:00+08:00",
                            "benchmarks": _make_benchmarks(),
                            "sectors": _make_full_sectors(),
                            "macro_observations": [
                                {
                                    "series_id": "CN_LPR_1Y",
                                    "region": "CN",
                                    "period_key": "2026-12",
                                    "observation_date": "2026-12-18",
                                    "value": "3.15",
                                    "unit": 7,
                                    "released_at": "2026-12-18T01:30:00Z",
                                }
                            ],
                        }
                    ),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(Invalid, "invalid_local_macro_unit_must_be_str"):
                    collect_market_day(
                        trade_date="2026-12-18",
                        store=ms2,
                        local_table_path=bad_unit_p,
                        akshare_runner=lambda d, td: {"status": "empty", "rows": []},
                    )
                self.assertEqual(ms2.db.execute("SELECT COUNT(*) FROM v3_market_batches").fetchone()[0], 0)

                ws_loc = tmp_p / "ws_loc.json"
                ws_loc.write_text(
                    json.dumps(
                        {
                            "record_kind": " formal ",
                            "origin_kind": "live_capture",
                            "trade_date": "2026-12-18",
                            "benchmarks": _make_benchmarks(),
                            "sectors": _make_full_sectors(),
                        }
                    ),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(Invalid, "local_daily_table_record_kind_mismatch"):
                    load_local_market_table(ws_loc, expected_trade_date="2026-12-18", expected_record_kind="formal")

                ws_hist = tmp_p / "ws_hist.json"
                ws_hist.write_text(
                    json.dumps(
                        {
                            "origin_kind": " historical_backfill ",
                            "daily_batches": [],
                        }
                    ),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(Invalid, "history_json_forbids_origin_kind"):
                    import_local_history_json(store=ms2, json_path=ws_hist, record_kind="formal")

            # 4. P1-7: Mixed-case "Date" vs "日期" conflict preserved by _AKSHARE_HELPER_SCRIPT
            class _FakeDF2:
                def __init__(self, rows):
                    self._rows = list(rows)

                @property
                def empty(self):
                    return not self._rows

                def notnull(self):
                    return self

                def where(self, _cond, _other=None):
                    return self

                def to_dict(self, orient="records"):
                    return list(self._rows)

            fake_ak2 = types.ModuleType("akshare")
            fake_ak2.index_zh_a_hist = lambda **kw: _FakeDF2(  # type: ignore[attr-defined]
                [
                    {
                        "日期": "2026-12-18",
                        "Date": "2026-12-21",
                        "open": 3400,
                        "high": 3410,
                        "low": 3390,
                        "close": 3405,
                    }
                ]
            )
            fake_out2 = io.StringIO()
            fake_in2 = io.StringIO(json.dumps({"domain": "benchmark_ohlc", "trade_date": "2026-12-18"}))
            with (
                patch.dict(sys.modules, {"akshare": fake_ak2}),
                patch.object(sys, "stdin", fake_in2),
                contextlib.redirect_stdout(fake_out2),
            ):
                exec(compile(_AKSHARE_HELPER_SCRIPT, "<ak_helper2>", "exec"), {})
            marker2 = [ln for ln in fake_out2.getvalue().splitlines() if ln.startswith("__V3_AKSHARE_JSON__=")][-1]
            payload2 = json.loads(marker2.split("=", 1)[1])
            with self.assertRaisesRegex(Invalid, "akshare_benchmark_ohlc_conflicting_dates"):
                parse_akshare_benchmark_ohlc_payload(payload2, trade_date="2026-12-18")

    def test_round8_regressions(self):
        import json
        import tempfile
        from pathlib import Path

        from market_intelligence.models import Invalid, instant
        from market_intelligence.v3_market_collect import collect_market_day, load_local_market_table
        from market_intelligence.v3_market_store import V3MarketStore

        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            ts_post = "2026-12-18T08:00:00Z"
            with V3MarketStore(tmp_p / "r8_mkt.sqlite3", clock=lambda: instant(ts_post)) as ms:
                # Seed an existing persisted macro observation at 2026-12-18T08:00:00Z
                ms.ingest_domain_batch(
                    {
                        "run_id": "r8-seed-macro",
                        "record_kind": "formal",
                        "origin_kind": "live_capture",
                        "domain": "macro",
                        "provider_id": "local_daily_table",
                        "source_id": "local_macro_table",
                        "source_license": "personal_local_table",
                        "trade_date": "2026-12-18",
                        "received_at": ts_post,
                        "macro_observations": [
                            {
                                "series_id": "CN_LPR_1Y",
                                "region": "CN",
                                "period_key": "2026-12",
                                "observation_date": "2026-12-18",
                                "value": "3.1",
                                "unit": "pct",
                                "released_at": "2026-12-18T01:30:00Z",
                            }
                        ],
                    }
                )
                batches_before = ms.db.execute("SELECT COUNT(*) FROM v3_market_batches").fetchone()[0]
                sectors_before = ms.db.execute("SELECT COUNT(*) FROM v3_sector_daily").fetchone()[0]

                # 1. P1-11b: Same-key same-value macro rows with conflicting region/unit/license rejected in store & local loader
                for diff_field, diff_val in [("region", "US"), ("unit", "bps"), ("observation_date", "2026-12-17"), ("source_license", "other_license")]:
                    bad_row = {
                        "series_id": "CN_LPR_1Y",
                        "region": "CN",
                        "period_key": "2026-12",
                        "observation_date": "2026-12-18",
                        "value": "3.1",
                        "unit": "pct",
                        "released_at": "2026-12-18T01:30:00Z",
                    }
                    if diff_field == "source_license":
                        bad_row["source_license"] = diff_val
                    else:
                        bad_row[diff_field] = diff_val

                    with self.assertRaisesRegex(Invalid, "conflicting_macro_observation"):
                        ms.ingest_domain_batch(
                            {
                                "run_id": f"r8-prov-{diff_field}",
                                "record_kind": "formal",
                                "origin_kind": "live_capture",
                                "domain": "macro",
                                "provider_id": "local_daily_table",
                                "source_id": "local_macro_table",
                                "source_license": "personal_local_table",
                                "trade_date": "2026-12-18",
                                "received_at": ts_post,
                                "macro_observations": [bad_row],
                            }
                        )

                    loc_bad = tmp_p / f"loc_prov_{diff_field}.json"
                    loc_bad.write_text(
                        json.dumps(
                            {
                                "trade_date": "2026-12-18",
                                "macro_observations": [
                                    {
                                        "series_id": "CN_LPR_1Y",
                                        "region": "CN",
                                        "period_key": "2026-12",
                                        "observation_date": "2026-12-18",
                                        "value": "3.1",
                                        "unit": "pct",
                                        "released_at": "2026-12-18T01:30:00Z",
                                    },
                                    bad_row,
                                ],
                            }
                        ),
                        encoding="utf-8",
                    )
                    with self.assertRaisesRegex(Invalid, "conflicting_macro_observation"):
                        load_local_market_table(loc_bad, expected_trade_date="2026-12-18", expected_record_kind="formal")

                # Exact-identical duplicate rows in local table reconcile cleanly to 1 observation
                loc_dup = tmp_p / "loc_dup.json"
                m_same = {
                    "series_id": "CN_LPR_5Y",
                    "region": "CN",
                    "period_key": "2026-12",
                    "observation_date": "2026-12-18",
                    "value": "3.6",
                    "unit": "pct",
                    "released_at": "2026-12-18T01:30:00Z",
                }
                loc_dup.write_text(
                    json.dumps({"trade_date": "2026-12-18", "macro_observations": [m_same, dict(m_same)]}),
                    encoding="utf-8",
                )
                parsed_dup = load_local_market_table(loc_dup, expected_trade_date="2026-12-18", expected_record_kind="formal")
                self.assertEqual(len(parsed_dup["macro_observations"]), 1)

                # 2. P1-11a: Cross-batch DB conflict during collect_market_day rolls back core_daily + sectors + audit atomically
                loc_conflict = tmp_p / "loc_conflict.json"
                loc_conflict.write_text(
                    json.dumps(
                        {
                            "trade_date": "2026-12-18",
                            "received_at": ts_post,
                            "market_summary": {"market_scope": "A_SHARE_ALL", "total_turnover_cny": "950000000000"},
                            "benchmarks": _make_benchmarks(),
                            "sectors": _make_full_sectors(),
                            "macro_observations": [
                                {
                                    "series_id": "CN_LPR_1Y",
                                    "region": "CN",
                                    "period_key": "2026-12",
                                    "observation_date": "2026-12-18",
                                    "value": "3.0",
                                    "unit": "pct",
                                    "released_at": "2026-12-18T01:30:00Z",
                                }
                            ],
                        }
                    ),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(Invalid, "conflicting_macro_observation"):
                    collect_market_day(
                        trade_date="2026-12-18",
                        store=ms,
                        local_table_path=loc_conflict,
                        akshare_runner=lambda d, td: {"status": "empty", "rows": []},
                    )
                self.assertEqual(ms.db.execute("SELECT COUNT(*) FROM v3_market_batches").fetchone()[0], batches_before)
                self.assertEqual(ms.db.execute("SELECT COUNT(*) FROM v3_sector_daily").fetchone()[0], sectors_before)
                self.assertEqual(ms.db.execute("SELECT COUNT(*) FROM v3_market_daily").fetchone()[0], 0)

    def test_round9_regressions(self):
        import json
        import tempfile
        from pathlib import Path

        from market_intelligence.models import Invalid, instant
        from market_intelligence.v3_market_collect import collect_market_day, load_local_market_table
        from market_intelligence.v3_market_store import V3MarketStore

        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            # 1. P1-4: Omitted macro row source_license inherits document source_license consistently with V3MarketStore
            loc_doc_lic_conflict = tmp_p / "loc_doc_lic_conflict.json"
            m_base = {
                "series_id": "CN_LPR_1Y",
                "region": "CN",
                "period_key": "2026-12",
                "observation_date": "2026-12-18",
                "value": "3.1",
                "unit": "pct",
                "released_at": "2026-12-18T01:30:00Z",
            }
            loc_doc_lic_conflict.write_text(
                json.dumps(
                    {
                        "trade_date": "2026-12-18",
                        "source_license": "custom_doc_license",
                        "macro_observations": [
                            dict(m_base),  # inherits custom_doc_license
                            {**m_base, "source_license": "personal_local_table"},  # conflicts with custom_doc_license
                        ],
                    }
                ),
                encoding="utf-8",
            )
            with self.assertRaisesRegex(Invalid, "conflicting_macro_observation"):
                load_local_market_table(loc_doc_lic_conflict, expected_trade_date="2026-12-18", expected_record_kind="formal")

            loc_doc_lic_dup = tmp_p / "loc_doc_lic_dup.json"
            loc_doc_lic_dup.write_text(
                json.dumps(
                    {
                        "trade_date": "2026-12-18",
                        "source_license": "custom_doc_license",
                        "macro_observations": [
                            dict(m_base),
                            {**m_base, "source_license": "custom_doc_license"},
                        ],
                    }
                ),
                encoding="utf-8",
            )
            parsed_lic_dup = load_local_market_table(loc_doc_lic_dup, expected_trade_date="2026-12-18", expected_record_kind="formal")
            self.assertEqual(len(parsed_lic_dup["macro_observations"]), 1)

            # 2. P2-4: Duplicate macro rows preserve max received_at regardless of ordering under 08:00 batch cutoff
            ts08 = "2026-12-18T08:00:00Z"
            ts09 = "2026-12-18T09:00:00Z"
            with V3MarketStore(tmp_p / "r9_cutoff.sqlite3", clock=lambda: instant(ts08)) as ms9:
                for tag, rows_order in [
                    ("asc", [{**m_base, "received_at": ts08}, {**m_base, "received_at": ts09}]),
                    ("desc", [{**m_base, "received_at": ts09}, {**m_base, "received_at": ts08}]),
                ]:
                    p_ord = tmp_p / f"loc_ord_{tag}.json"
                    p_ord.write_text(
                        json.dumps(
                            {
                                "trade_date": "2026-12-18",
                                "benchmarks": _make_benchmarks(),
                                "sectors": _make_full_sectors(),
                                "macro_observations": rows_order,
                            }
                        ),
                        encoding="utf-8",
                    )
                    with self.assertRaisesRegex(Invalid, "local_daily_table_row_received_at_after_batch:macro_observations"):
                        collect_market_day(
                            trade_date="2026-12-18",
                            store=ms9,
                            local_table_path=p_ord,
                            akshare_runner=lambda d, td: {"status": "empty", "rows": []},
                        )
