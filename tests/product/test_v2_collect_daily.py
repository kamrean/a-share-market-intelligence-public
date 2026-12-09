"""Offline unit and end-to-end pipeline tests for v2_collect_daily (zero live network/LLM)."""

from __future__ import annotations

from contextlib import redirect_stdout
from decimal import Decimal
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from market_intelligence import research, v2_brief_guard, v2_collect_daily, v2_contracts, v2_daily, v2_outbound, v2_review
from market_intelligence.models import Invalid


def _sse_payload(trade_date: str = "2026-12-08", *, main_a: str = "4858.82", star: str = "2578.38", omit_star: bool = False) -> bytes:
    compact = trade_date.replace("-", "")
    rows = [
        {"PRODUCT_CODE": "00", "TRADE_DATE": compact, "TRADE_AMT": "42087.58"},
        {"PRODUCT_CODE": "01", "TRADE_DATE": compact, "TRADE_AMT": main_a},
        {"PRODUCT_CODE": "02", "TRADE_DATE": compact, "TRADE_AMT": "1.02"},
        {"PRODUCT_CODE": "17", "TRADE_DATE": compact, "TRADE_AMT": "7438.22"},
        {"PRODUCT_CODE": "05", "TRADE_DATE": compact, "TRADE_AMT": "4590.41"},
    ]
    if not omit_star:
        rows.append({"PRODUCT_CODE": "03", "TRADE_DATE": compact, "TRADE_AMT": star})
    return json.dumps({"result": rows}).encode("utf-8")


def _szse_payload(trade_date: str = "2026-12-08", *, main_a: str = "4,495.15", gem_a: str = "3,661.15", unit_col: str = "成交金额<br>(亿元)") -> bytes:
    doc = [
        {
            "metadata": {"subname": trade_date, "cols": {"cjje": unit_col}},
            "data": [
                {"lbmc": "股票", "cjje": "8,156.69"},
                {"lbmc": "&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;主板A股", "cjje": main_a},
                {"lbmc": "&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;主板B股", "cjje": "0.38"},
                {"lbmc": "&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;创业板A股", "cjje": gem_a},
                {"lbmc": "基金", "cjje": "1,606.02"},
                {"lbmc": "债券", "cjje": "3,456.91"},
            ],
        }
    ]
    return json.dumps(doc, ensure_ascii=False).encode("utf-8")


def _sws_history_payload(
    trade_date: str = "2026-12-08",
    *,
    count: int = 31,
    close_override: str | None = None,
    turnover_each_yi: str = "500.00",
    empty: bool = False,
) -> bytes:
    if empty:
        return json.dumps({"code": "200", "message": "ok", "data": {"count": 0, "results": []}}).encode("utf-8")
    tax = v2_contracts.load_v2_taxonomy()
    rows = []
    for idx, sec in enumerate(tax.sectors[:count]):
        c_val = close_override if (idx == 0 and close_override is not None) else f"{2000 + idx}.50"
        rows.append(
            {
                "swindexcode": f"8010{idx:02d}",
                "swindexname": sec.name_zh,
                "bargaindate": f"{trade_date}T08:00:00+08:00",
                "closeindex": c_val,
                "prevcloseindex": f"{1990 + idx}.00",
                "markup": "0.52" if idx != 4 else "2.15",
                "bargainsum": turnover_each_yi,
                "bargainamount": "25.40",
            }
        )
    return json.dumps({"code": "200", "message": "ok", "data": {"count": len(rows), "results": rows}}, ensure_ascii=False).encode("utf-8")


def _sws_sw_index_payload(trade_date: str = "2026-12-08", *, max_time: str = "15:00:00") -> bytes:
    compact = trade_date.replace("-", "")
    rows = [
        {"l1": "801001", "trading_date": compact, "trading_time": "09:30:00"},
        {"l1": "801001", "trading_date": compact, "trading_time": max_time},
    ]
    return json.dumps({"code": "200", "message": "ok", "data": rows}).encode("utf-8")


def _sws_current_payload(*, turnover_million_each: str = "50000.00", count: int = 31) -> bytes:
    tax = v2_contracts.load_v2_taxonomy()
    rows = []
    for idx, sec in enumerate(tax.sectors[:count]):
        rows.append(
            {
                "swindexcode": f"8010{idx:02d}",
                "swindexname": sec.name_zh,
                "l3": "2000.00",
                "l4": "2005.00",
                "l5": turnover_million_each,
                "l6": "2030.00",
                "l7": "1995.00",
                "l8": "2020.00",
                "l11": "2500.00",
            }
        )
    return json.dumps({"code": "200", "message": "ok", "data": {"count": len(rows), "results": rows}}, ensure_ascii=False).encode("utf-8")


def _369_payload(symbol: str, prev_date: str, prev_close: float, trade_date: str, close: float) -> bytes:
    code_map = {"000001.SH": "sh000001", "399001.SZ": "sz399001", "399006.SZ": "sz399006"}
    psym = code_map[symbol]
    doc = {
        "code": 200,
        "data": {
            "code": psym,
            "adjust": "none",
            "rows": [
                {"date": prev_date, "close": prev_close},
                {"date": trade_date, "close": close},
            ],
        },
    }
    return json.dumps(doc).encode("utf-8")


def _news_payload(host: str, trade_date: str) -> bytes:
    if host == "zhibo.sina.com.cn":
        return json.dumps(
            {
                "result": {
                    "data": {
                        "feed": {
                            "list": [
                                {
                                    "id": "101",
                                    "create_time": f"{trade_date} 10:15:00",
                                    "rich_text": "【新浪财经12月8日电】算力与半导体产业规划将于2026-12-15发布，据美联储官网关注全球流动性。",
                                    "docurl": "https://finance.sina.com.cn/7x24/101.shtml",
                                }
                            ]
                        }
                    }
                }
            },
            ensure_ascii=False,
        ).encode("utf-8")
    if host == "np-weblist.eastmoney.com":
        return json.dumps(
            {
                "data": {
                    "fastNewsList": [
                        {
                            "code": "em202",
                            "showTime": f"{trade_date} 11:00:00",
                            "title": "东方财富网讯：美联储议息会议讨论政策路径，电子板块景气度上行",
                            "summary": "财联社12月8日电，来源：东方财富网 算力服务器需求维持高位。",
                            "url": "https://kuaixun.eastmoney.com/202.html",
                        }
                    ]
                }
            },
            ensure_ascii=False,
        ).encode("utf-8")
    if host == "api-one-wscn.awtmt.com":
        return json.dumps(
            {
                "data": {
                    "items": [
                        {
                            "id": 303,
                            "display_time": 1796695200,
                            "title": "华尔街见闻：新能源电力设备招标规模同比增长",
                            "content_text": "电网设备与储能招标保持扩张节奏。",
                            "uri": "https://wallstreetcn.com/live/303",
                        }
                    ]
                }
            },
            ensure_ascii=False,
        ).encode("utf-8")
    raise AssertionError(f"unexpected news host {host}")


class V2CollectDailyTest(unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.temp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self.temp.name).resolve()

    def tearDown(self):
        self.temp.cleanup()
        super().tearDown()

    def test_sse_and_szse_turnover_parsers_and_negative_guards(self):
        sse_cny = v2_collect_daily.parse_sse_a_share_turnover(_sse_payload(), trade_date="2026-12-08")
        self.assertEqual(sse_cny, Decimal("743720000000.00"))

        szse_cny = v2_collect_daily.parse_szse_a_share_turnover(_szse_payload(), trade_date="2026-12-08")
        self.assertEqual(szse_cny, Decimal("815630000000.00"))

        with self.assertRaisesRegex(Invalid, "sse_trade_date_mismatch"):
            v2_collect_daily.parse_sse_a_share_turnover(_sse_payload("2026-12-07"), trade_date="2026-12-08")
        with self.assertRaisesRegex(Invalid, "sse_missing_a_share_products"):
            v2_collect_daily.parse_sse_a_share_turnover(_sse_payload(omit_star=True), trade_date="2026-12-08")
        with self.assertRaisesRegex(Invalid, "szse_trade_date_mismatch"):
            v2_collect_daily.parse_szse_a_share_turnover(_szse_payload("2026-12-07"), trade_date="2026-12-08")
        with self.assertRaisesRegex(Invalid, "szse_unexpected_turnover_unit"):
            v2_collect_daily.parse_szse_a_share_turnover(_szse_payload(unit_col="成交金额(万元)"), trade_date="2026-12-08")
        with self.assertRaisesRegex(Invalid, "szse_unexpected_turnover_unit"):
            v2_collect_daily.parse_szse_a_share_turnover(_szse_payload(unit_col="成交金额(万亿元)"), trade_date="2026-12-08")
        with self.assertRaisesRegex(Invalid, "szse_unexpected_turnover_unit"):
            v2_collect_daily.parse_szse_a_share_turnover(_szse_payload(unit_col="成交金额(百万元)"), trade_date="2026-12-08")

    def test_sws_dual_routes_coverage_post_close_and_cross_table_bounds(self):
        hist_rows = v2_collect_daily.parse_sws_history_l1(_sws_history_payload(), trade_date="2026-12-08")
        assert hist_rows is not None
        self.assertEqual(len(hist_rows), 31)
        self.assertIsNone(v2_collect_daily.parse_sws_history_l1(_sws_history_payload(empty=True), trade_date="2026-12-08"))

        with self.assertRaisesRegex(Invalid, "sws_history_low_coverage"):
            v2_collect_daily.parse_sws_history_l1(_sws_history_payload(count=20), trade_date="2026-12-08")
        with self.assertRaisesRegex(Invalid, "nonpositive_sws_close"):
            v2_collect_daily.parse_sws_history_l1(_sws_history_payload(close_override="0"), trade_date="2026-12-08")
        with self.assertRaisesRegex(Invalid, "sws_history_trade_date_mismatch"):
            v2_collect_daily.parse_sws_history_l1(_sws_history_payload("2026-12-07"), trade_date="2026-12-08")

        meta = v2_collect_daily.verify_sws_current_post_close(_sws_sw_index_payload("2026-12-08", max_time="15:00:00"), trade_date="2026-12-08")
        self.assertEqual(meta["max_trading_time"], "15:00:00")
        with self.assertRaisesRegex(Invalid, "intraday_time"):
            v2_collect_daily.verify_sws_current_post_close(_sws_sw_index_payload("2026-12-08", max_time="14:59:50"), trade_date="2026-12-08")
        with self.assertRaisesRegex(Invalid, "date_mismatch"):
            v2_collect_daily.verify_sws_current_post_close(_sws_sw_index_payload("2026-12-09", max_time="15:00:00"), trade_date="2026-12-08")
        with self.assertRaisesRegex(Invalid, "sws_not_available_or_not_post_close"):
            v2_collect_daily.verify_sws_current_post_close(_sws_sw_index_payload("2026-12-08", max_time="99:99:99"), trade_date="2026-12-08")

        cur_rows = v2_collect_daily.parse_sws_current_l1(_sws_current_payload(), trade_date="2026-12-08")
        self.assertEqual(len(cur_rows), 31)
        self.assertEqual(cur_rows[0]["pct_change"], "1")
        self.assertEqual(cur_rows[0]["turnover"], "50000000000")
        self.assertEqual(cur_rows[0]["turnover_unit"], "CNY")

        benches = v2_collect_daily.parse_369_benchmarks(
            {
                "000001.SH": _369_payload("000001.SH", "2026-12-07", 3600.0, "2026-12-08", 3636.0),
                "399001.SZ": _369_payload("399001.SZ", "2026-12-07", 10000.0, "2026-12-08", 10100.0),
                "399006.SZ": _369_payload("399006.SZ", "2026-12-07", 2000.0, "2026-12-08", 2040.0),
            },
            sessions=("2026-12-07", "2026-12-08"),
            as_of_utc="2026-12-08T08:30:00Z",
        )
        self.assertEqual(benches[0]["pct_change"], "1")

        # 31 * 500 yi = 15500 yi vs 15593.5 yi -> ratio ~0.994 ok
        built = v2_collect_daily.build_market_batch_payload(
            trade_date="2026-12-08",
            run_id="r-ok",
            received_at_utc="2026-12-08T08:30:00Z",
            market_turnover_cny=Decimal("1559350000000"),
            benchmarks=benches,
            sectors=hist_rows,
        )
        self.assertEqual(built["market_summary"]["market_scope"], "SSE_SZSE")

        # 100x unit error must fail cross-table turnover ratio check
        with self.assertRaisesRegex(Invalid, "cross_table_turnover_ratio_out_of_bounds"):
            v2_collect_daily.build_market_batch_payload(
                trade_date="2026-12-08",
                run_id="r-bad-ratio",
                received_at_utc="2026-12-08T08:30:00Z",
                market_turnover_cny=Decimal("15593500000"),
                benchmarks=benches,
                sectors=hist_rows,
            )

    def test_news_sanitizer_blocks_leak_and_never_fakes_empty_on_failure(self):
        cleaned_1 = v2_collect_daily.sanitize_news_wire_prefix(
            "【财联社12月8日电】据美联储官网消息，算力板块迎来催化。"
        )
        self.assertNotIn("财联社", cleaned_1)
        self.assertIn("美联储", cleaned_1)
        self.assertEqual(v2_brief_guard.scan_brief_text(cleaned_1, block_name="block_2"), [])

        cleaned_2 = v2_collect_daily.sanitize_news_wire_prefix(
            "东方财富网发布快讯：美联储议息会议受关注 https://example.com/a"
        )
        self.assertNotIn("东方财富", cleaned_2)
        self.assertNotIn("https://", cleaned_2)
        self.assertIn("美联储议息", cleaned_2)
        self.assertEqual(v2_brief_guard.scan_brief_text(cleaned_2, block_name="block_2"), [])

        # Non-wire lead brackets must be preserved; bare domains (incl. .news and trailing '.') stripped while keeping benchmark tickers
        cleaned_3 = v2_collect_daily.sanitize_news_wire_prefix(
            "【停电】某园区设备检修停电，000001.SH 波动参见 finance.sina.com.cn/a 与 source.news 以及 example.com."
        )
        self.assertIn("【停电】", cleaned_3)
        self.assertIn("000001.SH", cleaned_3)
        self.assertNotIn("finance.sina.com.cn", cleaned_3)
        self.assertNotIn("source.news", cleaned_3)
        self.assertNotIn("example.com", cleaned_3)

        with self.assertRaisesRegex(Invalid, "network_opt_in_required"):
            v2_collect_daily.collect_news_candidates(
                run_id="r-no-net",
                allow_network=False,
                transport=None,
            )

        with self.assertRaisesRegex(Invalid, "news_collection_failed"):
            v2_collect_daily.collect_news_candidates(
                run_id="r-fail",
                transport=lambda _req: (500, {}, b""),
            )

        # A source whose items all sanitize to empty must NOT count as succeeded
        def empty_after_sanitize_transport(req: dict):
            host = req["host"]
            if host == "zhibo.sina.com.cn":
                bad_payload = json.dumps(
                    {
                        "result": {
                            "status": {"code": 0},
                            "data": {
                                "feed": {
                                    "list": [
                                        {
                                            "id": 9001,
                                            "rich_text": "【财联社12月8日电】",
                                            "create_time": "2026-12-08 15:10:00",
                                        }
                                    ]
                                }
                            },
                        }
                    },
                    ensure_ascii=False,
                ).encode("utf-8")
                return 200, {}, bad_payload
            return 200, {}, _news_payload(host, "2026-12-08")

        events_ok, stats_partial = v2_collect_daily.collect_news_candidates(
            run_id="r-empty-strip",
            transport=empty_after_sanitize_transport,
            clock=lambda: v2_collect_daily.instant("2026-12-08T08:15:00Z"),
        )
        self.assertEqual(stats_partial["sina_7x24_finance"]["status"], "FAILED")
        self.assertEqual(stats_partial["sina_7x24_finance"]["error"], "all_items_empty_after_sanitize")
        self.assertEqual(len(events_ok), 2)

    def test_ci_guard_key_reflection_workspace_protection_and_local_fallback(self):
        v2_dir = self.tmp_dir / "v2"

        # 1. Must refuse live network when CI=true or allow_network=False
        with patch.dict(os.environ, {"CI": "true"}, clear=False):
            with self.assertRaisesRegex(Invalid, "network_opt_in_required"):
                v2_collect_daily.collect_daily_inputs(trade_date="2026-12-08", data_dir=v2_dir, allow_network=False)
            with self.assertRaisesRegex(Invalid, r"(?:ci_runtime_forbidden|network_dispatch_forbidden_in_ci)"):
                v2_collect_daily.collect_daily_inputs(trade_date="2026-12-08", data_dir=v2_dir, allow_network=True)

        # 2. Must refuse overlapping V1 directory and any nested daily_briefs segment
        v1_fake = self.tmp_dir / "v1_root"
        (v1_fake / "daily_briefs").mkdir(parents=True)
        with self.assertRaisesRegex(Invalid, "v2_workspace_must_not_overlap_v1_root"):
            v2_collect_daily.ensure_v2_workspace(v1_fake)
        with self.assertRaisesRegex(Invalid, "protected_v1_path_forbidden"):
            v2_collect_daily.ensure_v2_workspace(v1_fake / "daily_briefs" / "sub")

        # 2b. Default outbound policy is fail-closed; upstream license denial disables bundle outbound
        default_ws = v2_collect_daily.ensure_v2_workspace(self.tmp_dir / "v2_default_fail_closed")
        loaded_default_pol = v2_outbound.load_outbound_policy(default_ws["policy"])
        self.assertFalse(loaded_default_pol.licenses[v2_collect_daily.COLLECT_SOURCE_LICENSE].allow_external_model_input)

        pol_dict = v2_collect_daily.default_outbound_policy_dict(allow_external_model_input=True)
        pol_dict["licenses"]["swsresearch_public_web"]["allow_external_model_input"] = False
        intersected = v2_collect_daily.intersect_bundle_outbound_policy(
            pol_dict,
            v2_collect_daily.UPSTREAM_MARKET_LICENSES,
        )
        self.assertFalse(intersected.licenses[v2_collect_daily.COLLECT_SOURCE_LICENSE].allow_external_model_input)

        # 2c. Non-adjacent prev_trade_date must be rejected when calendar exists, and duplicate_json_key must omit key name
        cal = v2_collect_daily.TradingCalendar.from_json(default_ws["calendar"])
        with self.assertRaisesRegex(Invalid, "prev_trade_date_not_adjacent"):
            v2_collect_daily._resolve_prev_trade_date("2026-12-08", "2026-12-04", cal)
        with self.assertRaises(Invalid) as dup_ctx:
            v2_collect_daily._parse_json_bytes(b'{"sensitiveKeyAlpha": 1, "sensitiveKeyAlpha": 2}')
        self.assertEqual(str(dup_ctx.exception), "duplicate_json_key")
        self.assertNotIn("sensitiveKeyAlpha", str(dup_ctx.exception))

        # 3. Resolve secret with space in env var name
        with patch.dict(os.environ, {"DATA369_API_KEY": "test369key", "deepseek api key": "sk-spacekey123456"}, clear=True):
            resolved = v2_collect_daily.resolve_runtime_secrets(require_369=True, require_deepseek=True)
            self.assertEqual(resolved["DATA369_API_KEY"], "test369key")
            self.assertEqual(os.environ["DEEPSEEK_API_KEY"], "sk-spacekey123456")

        # 4. Secret reflection in upstream response must be rejected
        def reflected_transport(req: dict):
            if req["host"] == "api.369.top":
                return 200, {}, b'{"echo":"test369secretkey"}'
            return 200, {}, b"{}"

        with patch.dict(os.environ, {"DATA369_API_KEY": "test369secretkey"}, clear=False):
            with self.assertRaisesRegex(Invalid, "secret_reflected"):
                v2_collect_daily.collect_daily_inputs(
                    trade_date="2026-12-08",
                    prev_trade_date="2026-12-07",
                    data_dir=v2_dir,
                    transport=reflected_transport,
                )

        # 5. CLI plan is zero-network
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = v2_collect_daily.main(["plan", "--trade-date", "2026-12-08", "--data-dir", str(v2_dir), "--json"])
        self.assertEqual(rc, 0)
        plan_doc = json.loads(buf.getvalue())
        self.assertEqual(plan_doc["requests_executed"], 0)
        self.assertEqual(plan_doc["thresholds_sha256"], v2_daily.current_thresholds_sha256())

    def test_e2e_collect_and_run_with_sws_current_fallback_and_v1_regression_intact(self):
        v2_dir = self.tmp_dir / "v2_e2e"

        def collect_transport(req: dict):
            host = req["host"]
            if host == "api.369.top":
                sym = req["symbol"]
                closes = {"000001.SH": (3600.0, 3636.0), "399001.SZ": (10000.0, 10100.0), "399006.SZ": (2000.0, 2040.0)}
                p, c = closes[sym]
                return 200, {}, _369_payload(sym, "2026-12-07", p, "2026-12-08", c)
            if host == "query.sse.com.cn":
                return 200, {}, _sse_payload("2026-12-08")
            if host == "www.szse.cn":
                return 200, {}, _szse_payload("2026-12-08")
            if host == "www.swsresearch.com":
                ep = req["endpoint_id"]
                if ep == "sws_history_l1":
                    return 200, {}, _sws_history_payload("2026-12-08", empty=True)
                if ep == "sws_sw_index":
                    return 200, {}, _sws_sw_index_payload("2026-12-08", max_time="15:00:00")
                if ep == "sws_current_l1":
                    return 200, {}, _sws_current_payload(turnover_million_each="50000.00")
            if host in ("zhibo.sina.com.cn", "np-weblist.eastmoney.com", "api-one-wscn.awtmt.com"):
                return 200, {}, _news_payload(host, "2026-12-08")
            raise AssertionError(f"unexpected request {req}")

        llm_calls = 0

        def llm_transport(_req: dict):
            nonlocal llm_calls
            llm_calls += 1
            if llm_calls == 1:
                content = {"today_events": [], "sector_candidates": []}
            else:
                content = {"verdicts": [], "event_audit_notes": []}
            env = {
                "id": f"chatcmpl-e2e-{llm_calls}",
                "choices": [{"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": json.dumps(content)}}],
                "usage": {"prompt_tokens": 300, "completion_tokens": 100, "total_tokens": 400},
            }
            return 200, {}, json.dumps(env).encode("utf-8")

        # Un-authorized default workspace must fail-closed to local_observe_only with 0 LLM calls
        v2_unauth_dir = self.tmp_dir / "v2_e2e_unauth"
        with patch.dict(os.environ, {"DATA369_API_KEY": "offline-key-369"}, clear=False):
            unauth_res = v2_collect_daily.collect_and_run_daily(
                trade_date="2026-12-08",
                prev_trade_date="2026-12-07",
                data_dir=v2_unauth_dir,
                as_of_utc="2026-12-08T08:30:00Z",
                collect_transport=collect_transport,
                llm_transport=llm_transport,
                clock=lambda: v2_collect_daily.instant("2026-12-08T08:15:00Z"),
            )
        self.assertEqual(unauth_res["daily_pipeline"]["stage4_execution_mode"], "local_observe_only")
        self.assertEqual(llm_calls, 0)

        with patch.dict(os.environ, {"DATA369_API_KEY": "offline-key-369"}, clear=False):
            res = v2_collect_daily.collect_and_run_daily(
                trade_date="2026-12-08",
                prev_trade_date="2026-12-07",
                data_dir=v2_dir,
                as_of_utc="2026-12-08T08:30:00Z",
                authorize_outbound=True,
                collect_transport=collect_transport,
                llm_transport=llm_transport,
                clock=lambda: v2_collect_daily.instant("2026-12-08T08:15:00Z"),
            )

        self.assertEqual(res["collection"]["market_route"], "sws_current_post_close_l1")
        self.assertEqual(res["collection"]["events_count"], 3)
        dp = res["daily_pipeline"]
        self.assertEqual(dp["stage4_execution_mode"], "dual_llm_adjudicated")
        self.assertEqual(dp["publication"]["status"], "COMMITTED")
        md_text = Path(dp["publication"]["markdown_path"]).read_text(encoding="utf-8")
        self.assertIn("15593.50 亿元", md_text)
        self.assertEqual(llm_calls, 2)

        # Also verify --market-input fallback path skips online market requests
        local_mkt = v2_dir / "inputs" / "market_2026-12-08.json"
        news_only_calls = 0

        def news_only_transport(req: dict):
            nonlocal news_only_calls
            news_only_calls += 1
            self.assertIn(req["host"], ("zhibo.sina.com.cn", "np-weblist.eastmoney.com", "api-one-wscn.awtmt.com"))
            return 200, {}, _news_payload(req["host"], "2026-12-08")

        col_local = v2_collect_daily.collect_daily_inputs(
            trade_date="2026-12-08",
            prev_trade_date="2026-12-07",
            data_dir=v2_dir,
            market_input_path=local_mkt,
            transport=news_only_transport,
            clock=lambda: v2_collect_daily.instant("2026-12-08T08:15:00Z"),
        )
        self.assertEqual(col_local["market_route"], "local_market_input_override")
        self.assertEqual(tuple(col_local["upstream_market_licenses"]), v2_collect_daily.UPSTREAM_MARKET_LICENSES)
        self.assertEqual(news_only_calls, 3)

        # Reusing a collector-generated market JSON via --market-input must STILL respect denied upstream license
        v2_denied_reuse = self.tmp_dir / "v2_denied_reuse"
        v2_collect_daily.ensure_v2_workspace(v2_denied_reuse, authorize_outbound=True)
        pol_reuse = json.loads((v2_denied_reuse / "outbound_policy.json").read_text(encoding="utf-8"))
        pol_reuse["licenses"]["swsresearch_public_web"]["allow_external_model_input"] = False
        (v2_denied_reuse / "outbound_policy.json").write_text(json.dumps(pol_reuse, ensure_ascii=False, indent=2), encoding="utf-8")
        llm_calls_before_reuse = llm_calls
        reuse_res = v2_collect_daily.collect_and_run_daily(
            trade_date="2026-12-08",
            prev_trade_date="2026-12-07",
            data_dir=v2_denied_reuse,
            as_of_utc="2026-12-08T08:30:00Z",
            run_id="reuse-denied-run",
            market_input_path=local_mkt,
            collect_transport=news_only_transport,
            llm_transport=llm_transport,
            clock=lambda: v2_collect_daily.instant("2026-12-08T08:15:00Z"),
        )
        self.assertEqual(reuse_res["daily_pipeline"]["stage4_execution_mode"], "local_observe_only")
        self.assertEqual(llm_calls, llm_calls_before_reuse)

        # Even empty upstream_licenses arg must enforce UPSTREAM_MARKET_LICENSES on bundle license; transient read error must fail-closed
        pol_empty_arg = v2_collect_daily.intersect_bundle_outbound_policy(pol_reuse, ())
        self.assertFalse(pol_empty_arg.licenses[v2_collect_daily.COLLECT_SOURCE_LICENSE].allow_external_model_input)
        orig_read_bytes = Path.read_bytes

        def transient_read_fail(p_self: Path):
            if p_self == local_mkt:
                raise OSError("transient_io_error")
            return orig_read_bytes(p_self)

        with patch.object(Path, "read_bytes", transient_read_fail):
            with self.assertRaisesRegex(Invalid, "market_input_unreadable"):
                v2_collect_daily.collect_daily_inputs(
                    trade_date="2026-12-08",
                    prev_trade_date="2026-12-07",
                    data_dir=v2_denied_reuse,
                    market_input_path=local_mkt,
                    transport=news_only_transport,
                    clock=lambda: v2_collect_daily.instant("2026-12-08T08:15:00Z"),
                )

        # Failure on second replace when persisting (market, events) pair must roll back the first file cleanly
        v2_rollback_dir = self.tmp_dir / "v2_pair_rollback"
        v2_collect_daily.ensure_v2_workspace(v2_rollback_dir, authorize_outbound=True)
        real_replace = os.replace

        def fail_on_events_replace(src, dst):
            if Path(dst).name == "events_2026-12-08.json":
                raise OSError("simulated_second_replace_failure")
            return real_replace(src, dst)

        with patch.dict(os.environ, {"DATA369_API_KEY": "offline-key-369"}, clear=False):
            with patch("market_intelligence.v2_collect_daily.os.replace", side_effect=fail_on_events_replace):
                with self.assertRaisesRegex(OSError, "simulated_second_replace_failure"):
                    v2_collect_daily.collect_daily_inputs(
                        trade_date="2026-12-08",
                        prev_trade_date="2026-12-07",
                        data_dir=v2_rollback_dir,
                        transport=collect_transport,
                        clock=lambda: v2_collect_daily.instant("2026-12-08T08:15:00Z"),
                    )
        self.assertFalse((v2_rollback_dir / "inputs" / "market_2026-12-08.json").exists())
        self.assertFalse((v2_rollback_dir / "inputs" / "events_2026-12-08.json").exists())

        # V1 research.safe_text regression remains untouched
        with self.assertRaises(Invalid):
            research.safe_text("建议买入", "note")

        # Role 1 & Role 2 system prompts explicitly specify frozen schema constraints
        self.assertIn("SW_*", v2_review._ROLE1_SYSTEM_PROMPT)
        self.assertIn("纯字符串数组", v2_review._ROLE2_SYSTEM_PROMPT)
        self.assertIn("[]", v2_review._ROLE2_SYSTEM_PROMPT)

        # Role 1 & Role 2 validators verify SW_* codes and string-only event_audit_notes
        tax = v2_contracts.load_v2_taxonomy()
        con = v2_contracts.load_v2_contract()
        valid_r1 = v2_review._validate_role1_payload(
            {
                "today_events": [
                    {
                        "event_id": "ev-1",
                        "headline": "半导体设备需求升温",
                        "impact_summary": "催化板块关注度回升",
                        "affected_sectors": ["SW_ELECTRONICS"],
                    }
                ],
                "sector_candidates": [
                    {
                        "sector_code": "SW_ELECTRONICS",
                        "proposed_level": "L2",
                        "thesis": "量价动量领先",
                        "trigger_condition": "成交额维持高位",
                        "invalidation_condition": "量能显著萎缩",
                        "supporting_event_ids": ["ev-1"],
                        "risk_note": "高位波动风险",
                    }
                ],
            },
            taxonomy=tax,
            valid_event_ids={"ev-1"},
            contract=con,
        )
        self.assertEqual(valid_r1["sector_candidates"][0]["sector_code"], "SW_ELECTRONICS")

        valid_r2 = v2_review._validate_role2_payload(
            {
                "verdicts": [
                    {
                        "sector_code": "SW_ELECTRONICS",
                        "decision": "APPROVE",
                        "counterargument": "需警惕短线兑现回撤",
                        "risk_reason": "无硬性否决项",
                    }
                ],
                "event_audit_notes": ["ev-1 事件时间窗合规"],
            },
            expected_sector_codes=["SW_ELECTRONICS"],
            contract=con,
        )
        self.assertEqual(valid_r2["event_audit_notes"], ["ev-1 事件时间窗合规"])
        with self.assertRaisesRegex(Invalid, "role2_invalid_event_audit_notes"):
            v2_review._validate_role2_payload(
                {"verdicts": [], "event_audit_notes": [{"event_id": "ev-1", "note": "dict"}]},
                expected_sector_codes=[],
                contract=con,
            )


if __name__ == "__main__":
    unittest.main()
