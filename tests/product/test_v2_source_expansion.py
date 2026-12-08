"""Offline tests for V2 PR 3 source adapters, bounded probe journal, and stop-loss gates."""

from contextlib import redirect_stdout
from decimal import Decimal
import io
import json
import os
from pathlib import Path
import tempfile
import unittest

from market_intelligence import research, v2_contracts, v2_source_adapters, v2_source_probe
from market_intelligence.models import Invalid
from market_intelligence.v2_event_store import V2EventStore
from market_intelligence.v2_market_store import V2MarketStore

ROOT = Path(__file__).resolve().parents[2]


def _make_sws_payload(*, include_unit: bool = True, include_date: bool = True, count: int = 31) -> bytes:
    tax = v2_contracts.load_v2_taxonomy()
    rows = []
    for idx, entry in enumerate(tax.sectors[:count]):
        row: dict = {
            "swindexname": entry.name_zh,
            "l8": str(Decimal("2500.50") + Decimal(idx)),
            "l7": str(Decimal("1.80") - Decimal(idx) * Decimal("0.05")),
            "l5": str(Decimal("180.25") + Decimal(idx)),
        }
        if include_unit:
            row["amount_unit"] = "亿元"
        if include_date:
            row["bargaindate"] = "2026-12-08T00:00:00"
        rows.append(row)
    return json.dumps({"data": {"results": rows}}).encode("utf-8")


def _make_eastmoney_bench_payload() -> bytes:
    return json.dumps({
        "data": {
            "diff": [
                {"f12": "000001", "f14": "上证指数", "f2": 3210.5, "f3": 0.64, "f5": 1000, "f6": 720000000000.0, "f18": 3190.0},
                {"f12": "399001", "f14": "深证成指", "f2": 10450.2, "f3": 0.68, "f5": 1200, "f6": 850000000000.0, "f18": 10380.0},
                {"f12": "399006", "f14": "创业板指", "f2": 2150.8, "f3": 1.45, "f5": 800, "f6": 410000000000.0, "f18": 2120.0},
            ]
        }
    }).encode("utf-8")


def _make_eastmoney_board_payload() -> bytes:
    return json.dumps({
        "data": {
            "diff": [
                {"f12": "BK0420", "f14": "酿酒行业", "f2": 1000.0, "f3": 2.1, "f5": 500, "f6": 30000000000.0},
                {"f12": "BK1036", "f14": "半导体", "f2": 1200.0, "f3": 3.4, "f5": 600, "f6": 45000000000.0},
                {"f12": "BK1037", "f14": "消费电子", "f2": 900.0, "f3": 1.9, "f5": 400, "f6": 22000000000.0},
            ]
        }
    }).encode("utf-8")


def _make_sina_payload() -> bytes:
    return json.dumps({
        "result": {
            "data": {
                "feed": {
                    "list": [
                        {
                            "id": 9001,
                            "create_time": "2026-12-07 18:10:00",
                            "rich_text": "<script>alert(1)</script><p>某商业航天企业宣布2026年12月20日执行发射任务</p>",
                            "docurl": "https://finance.sina.com.cn/7x24/2026-12-07/doc-9001.shtml",
                        },
                        {
                            "id": 9002,
                            "create_time": "2026-12-07 18:20:00",
                            "rich_text": "光伏产能调整会议将于本月中下旬召开",
                            "docurl": "javascript:alert(2)",
                        },
                    ]
                }
            }
        }
    }).encode("utf-8")


def _make_em_news_payload() -> bytes:
    return json.dumps({
        "data": {
            "fastNewsList": [
                {
                    "code": "20261207001",
                    "showTime": "2026-12-07 19:00:00",
                    "title": "电网设备改造规划预计年底前印发",
                    "summary": "<b>国家能源局</b>：电网设备改造规划预计年底前印发",
                    "url": "https://finance.eastmoney.com/a/20261207001.html",
                }
            ]
        }
    }).encode("utf-8")


def _make_wscn_payload() -> bytes:
    return json.dumps({
        "data": {
            "items": [
                {
                    "id": 771122,
                    "display_time": 1796644800,  # 2026-12-07T12:00:00Z
                    "title": "新能源汽车大会定档2026年12月22日",
                    "content_text": "产业催化观察",
                    "uri": "https://wallstreetcn.com/live/global/771122",
                }
            ]
        }
    }).encode("utf-8")


class V2SourceExpansionTest(unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.temp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self.temp.name).resolve()
        self.journal_path = self.tmp_dir / "probe_journal.sqlite3"
        self.market_db = self.tmp_dir / "v2_market.sqlite3"
        self.event_db = self.tmp_dir / "v2_events.sqlite3"

    def tearDown(self):
        self.temp.cleanup()
        super().tearDown()

    def test_adapters_positive_and_storage_integration(self):
        # 1. Qualified SWS L1 parses into ParsedMarketBatch and stores cleanly
        sws_res = v2_source_adapters.parse_swsresearch_sw_l1(
            _make_sws_payload(),
            received_at="2026-12-08T08:00:00Z",
            requested_date="2026-12-08",
            run_id="r-sws-ok",
        )
        self.assertTrue(sws_res.qualified_for_v2)
        self.assertEqual(sws_res.status, "QUALIFIED_SW_L1")
        assert sws_res.batch is not None
        self.assertEqual(sws_res.batch.valid_sector_count, 31)
        with V2MarketStore(self.market_db) as m_store:
            self.assertEqual(m_store.ingest_batch(sws_res.batch)["status"], "ACCEPTED")

        # 2. Eastmoney benchmarks ok + proprietary board mismatch stays quarantined
        em_res = v2_source_adapters.parse_eastmoney_market_board(
            _make_eastmoney_bench_payload(),
            _make_eastmoney_board_payload(),
        )
        self.assertFalse(em_res.qualified_for_v2)
        self.assertTrue(em_res.has_benchmark_closes)
        self.assertEqual(em_res.status, "TAXONOMY_MISMATCH")
        self.assertIsNone(em_res.batch)

        # 3-5. All 3 Chinese news sources strip XSS, extract dates, and persist into V2EventStore
        rec = "2026-12-08T00:00:00Z"
        sina = v2_source_adapters.parse_sina_7x24_finance(_make_sina_payload(), received_at=rec, run_id="r-sina")
        em_n = v2_source_adapters.parse_eastmoney_fast_news(_make_em_news_payload(), received_at=rec, run_id="r-em")
        wscn = v2_source_adapters.parse_wallstreetcn_lives(_make_wscn_payload(), received_at=rec, run_id="r-wscn")
        self.assertEqual(sina.accepted_count, 2)
        self.assertNotIn("<script>", sina.candidates[0].title)
        self.assertEqual(sina.candidates[0].date_precision, "exact_day")
        self.assertEqual(sina.candidates[1].date_precision, "date_range")
        self.assertEqual(em_n.candidates[0].date_precision, "deadline")
        self.assertEqual(wscn.candidates[0].date_precision, "exact_day")

        with V2EventStore(self.event_db) as e_store:
            res = e_store.ingest_candidates((*sina.candidates, *em_n.candidates, *wscn.candidates))
            self.assertEqual(res["created_events"], 4)

    def test_security_and_parse_negative_guards(self):
        # Network refused without --allow-network
        with self.assertRaises(Invalid):
            v2_source_probe.run_source_probe(journal_path=self.journal_path, allow_network=False)

        # Network refused in CI environment even when allow_network=True
        old_ci = os.environ.get("CI")
        try:
            os.environ["CI"] = "true"
            with self.assertRaises(Invalid):
                v2_source_probe.run_source_probe(
                    journal_path=self.journal_path,
                    allow_network=True,
                    transport=lambda req: (200, {}, b"{}"),
                )
        finally:
            if old_ci is None:
                os.environ.pop("CI", None)
            else:
                os.environ["CI"] = old_ci

        # Disallowed host, oversize response, redirect, duplicate JSON key, NaN
        with self.assertRaises(Invalid):
            v2_source_adapters.build_endpoint_request("unknown_endpoint", 1)
        with self.assertRaises(Invalid):
            v2_source_probe._extract_http_body((302, {"Location": "https://evil.invalid"}, b""))
        with self.assertRaises(Invalid):
            v2_source_adapters.parse_sina_7x24_finance(
                b'{"a":1,"a":2}', received_at="2026-12-08T00:00:00Z", run_id="r1"
            )
        with self.assertRaises(Invalid):
            v2_source_adapters.parse_wallstreetcn_lives(
                b'{"x":NaN}', received_at="2026-12-08T00:00:00Z", run_id="r1"
            )
        oversize = b"x" * (v2_source_adapters.MAX_BODY_BYTES + 1)
        with self.assertRaises(Invalid):
            v2_source_adapters.parse_eastmoney_fast_news(
                oversize, received_at="2026-12-08T00:00:00Z", run_id="r1"
            )

        # Budget caps enforced in journal (max 2 per endpoint, max 10 global)
        cap_journal = self.tmp_dir / "cap_journal.sqlite3"
        with v2_source_probe.V2ProbeJournal(cap_journal) as j:
            j.reserve_attempt(operation_id="op1", source_id="s1", endpoint_id="ep1", attempt_num=1)
            j.reserve_attempt(operation_id="op1", source_id="s1", endpoint_id="ep1", attempt_num=2)
            with self.assertRaises(Invalid):
                j.reserve_attempt(operation_id="op1", source_id="s1", endpoint_id="ep1", attempt_num=3)
            for idx in range(2, 6):
                j.reserve_attempt(operation_id="op1", source_id="s2", endpoint_id=f"ep{idx}", attempt_num=1)
                j.reserve_attempt(operation_id="op1", source_id="s2", endpoint_id=f"ep{idx}", attempt_num=2)
            self.assertEqual(j.total_attempts(), 10)
            with self.assertRaises(Invalid):
                j.reserve_attempt(operation_id="op1", source_id="s3", endpoint_id="ep99", attempt_num=1)

    def test_probe_stop_loss_and_sanitized_receipt_leak_protection(self):
        # Mock transport returning SWS without turnover/unit -> triggers §5.7 stop-loss cleanly
        responses = {
            "swsresearch_sw_l1": _make_sws_payload(include_unit=False, include_date=True),
            "eastmoney_benchmarks": _make_eastmoney_bench_payload(),
            "eastmoney_boards": _make_eastmoney_board_payload(),
            "sina_7x24_finance": _make_sina_payload(),
            "eastmoney_fast_news": _make_em_news_payload(),
            "wallstreetcn_lives": _make_wscn_payload(),
        }

        def fake_transport(req: dict) -> tuple[int, dict[str, str], bytes]:
            return 200, {"Content-Encoding": "identity"}, responses[req["endpoint_id"]]

        # Temporarily clear CI vars if running under CI to verify injected transport receipt pipeline
        saved_env = {k: os.environ.pop(k) for k in v2_source_probe._CI_ENV_VARS if k in os.environ}
        try:
            receipt = v2_source_probe.run_source_probe(
                journal_path=self.journal_path,
                allow_network=True,
                requested_date="2026-12-08",
                market_db_path=self.market_db,
                event_db_path=self.event_db,
                transport=fake_transport,
            )
        finally:
            os.environ.update(saved_env)

        self.assertEqual(receipt["total_requests_used"], 6)
        self.assertLessEqual(receipt["total_requests_used"], 10)
        self.assertFalse(receipt["stop_loss_evaluation"]["market_online_qualified"])
        self.assertTrue(receipt["stop_loss_evaluation"]["market_stop_loss_triggered"])
        self.assertEqual(receipt["stop_loss_evaluation"]["market_fallback_route"], "local_daily_table_import")
        self.assertEqual(receipt["verified_new_news_count"], 3)
        self.assertEqual(receipt["llm_calls_executed"], 0)

        # Receipt must contain ZERO raw headlines, prices, script tags, or raw URLs
        dumped = json.dumps(receipt, ensure_ascii=False)
        for forbidden in ("2500.50", "3210.5", "某商业航天企业", "https://", "http://", "<script>"):
            self.assertNotIn(forbidden, dumped)

        # Receipt sanitizer catches accidental leak
        bad = {"leaked": "https://example.invalid/raw"}
        with self.assertRaises(Invalid):
            v2_source_probe.assert_receipt_sanitized(bad)

        # CLI plan runs offline with 0 requests
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = v2_source_probe.main(["plan"])
        self.assertEqual(rc, 0)
        self.assertEqual(json.loads(buf.getvalue())["requests_executed"], 0)

        # V1 research.safe_text remains untouched
        with self.assertRaises(Invalid):
            research.safe_text("\u4e70\u5165 100", "claim")


if __name__ == "__main__":
    unittest.main()
