"""Offline Gemini product tests; all prices, headlines, and model answers are authored here."""

from contextlib import closing, redirect_stderr, redirect_stdout
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal
from email.message import Message
import hashlib
import io
import json
import os
from pathlib import Path
import socket
import sqlite3
from tempfile import TemporaryDirectory, gettempdir
from threading import Barrier
import unittest
from unittest.mock import Mock, patch

from market_intelligence import daily_live, gemini_brief as gemini, index_brief_369 as indices
from market_intelligence import multi_source_news as news
from market_intelligence.models import Invalid, MARKETS


AS_OF = "2026-12-05T06:00:00Z"
PUBLISHED = "2026-12-04T08:10:00Z"
RUN_MODE = "live_observation"  # Historical table discriminator required by the adapter.
SYNTHETIC_HASH = hashlib.sha256(b"authored fixture").hexdigest()
PRICE_PAIRS = (("4897.123", "4984.356"), ("13402.975", "13360.842"), ("3820.456", "3855.982"))
FAKE_KEY = "offline-test-Gemini-private-canary"
FAKE_DEEPSEEK_KEY = "offline-test-DeepSeek-private-canary"
USAGE = {"promptTokenCount": 159, "candidatesTokenCount": 82, "totalTokenCount": 241}
LABELS = (
    "美国城市全体消费者物价指数（CPI-U，全项目，未季调，1982–84=100）",
    "美国非农就业总人数（季调，千人）",
)
DISCLOSURE = "说明：本期缺成交额、行业及成分股贡献与资金流（资金流为 null，未接入，绝不填 0）。"


class IsolatedEnv(dict):
    """Real environ is never enumerated. Credential reads are opt-in and always synthetic."""

    allow_gemini = False
    allow_deepseek = False

    def _check(self, key):
        if (key == "DATA369_API_KEY" or (key == "GEMINI_API_KEY" and not self.allow_gemini)
                or (key == "DEEPSEEK_API_KEY" and not self.allow_deepseek)):
            raise AssertionError(f"unexpected credential access: {key}")

    def __getitem__(self, key):
        self._check(key)
        return super().__getitem__(key)

    def __contains__(self, key):
        self._check(key)
        return super().__contains__(key)

    def get(self, key, default=None):
        self._check(key)
        return super().get(key, default)


def model_answer(evidence_id):
    claims = [
        dict(claim_id=f"fixture-{i}", kind=kind, title=f"合成观察{i}", statement="公告说明了样本期的更新。",
             evidence_ids=[evidence_id], counterargument="其他地区的样本尚未公布。",
             invalidation="若发布方修订本期公告，需重新核对。")
        for i, kind in enumerate(("fact", "analysis", "hypothesis"), start=1)
    ]
    return dict(analysis_items=claims, evidence_bounds=["观察局限于该期公告。", "报道未披露地区明细。"],
                watchlist=[dict(topic=topic, check="核对下一次披露的修订记录。", evidence_ids=[evidence_id])
                           for topic in ("年度修订", "后续公告")])


def rest_envelope(answer):
    return {"candidates": [{"content": {"parts": [{"text": json.dumps(answer, ensure_ascii=False)}]}}],
            "usageMetadata": USAGE.copy()}


def deepseek_envelope(answer):
    return {"choices": [{"finish_reason": "stop", "message": {"content": json.dumps(answer, ensure_ascii=False)}}],
            "usage": {"prompt_tokens": 118, "completion_tokens": 73, "total_tokens": 192,
                      "prompt_tokens_details": {"cached_tokens": 39},
                      "completion_tokens_details": {"reasoning_tokens": 21}}}


def wire_bytes(document):
    return json.dumps(document, ensure_ascii=False, allow_nan=False).encode("utf-8")


class StubHTTPResponse(io.BytesIO):
    def __init__(self, body, status=200):
        super().__init__(body)
        self.status = status
        self.headers = Message()
        self.headers["Content-Length"] = str(len(body))

    def getheader(self, name, default=None):
        return self.headers.get(name, default)


class GeminiBriefTests(unittest.TestCase):
    def setUp(self):
        temp_root = Path(gettempdir()).resolve()
        self.env = self.enterContext(patch.object(os, "environ", IsolatedEnv()))
        self.dns = self.enterContext(patch.object(socket, "getaddrinfo", side_effect=AssertionError("real DNS")))
        self.socket = self.enterContext(patch.object(socket, "socket", side_effect=AssertionError("real socket")))
        self.root = Path(self.enterContext(TemporaryDirectory(dir=temp_root))).resolve()
        self.env.update(HOME=str(self.root), USERPROFILE=str(self.root))
        brief_dir = self.root / "daily_briefs"
        source = brief_dir / daily_live.OPERATION_ID
        target = brief_dir / "p4firstdata-gemini-20261205-v1"
        self.paths = dict(data_dir=self.root, brief_json=source.with_suffix(".json"), brief_md=source.with_suffix(".md"),
                          indices_db=self.root / "p4firstdata_indices.sqlite3",
                          news_db=self.root / "p4firstdata_news.sqlite3",
                          budget_db=self.root / "gemini_brief_budget.sqlite3", out_md=target.with_suffix(".md"),
                          out_json=target.with_suffix(".json"), out_eval=target.with_suffix(".eval.json"))
        self.macro = [
            dict(series_id="CUUR0000SA0", year="2026", period="M10", periodName="October", value="329.481"),
            dict(series_id="CES0000000001", year="2026", period="M11", periodName="November", value="151986"),
        ]
        self.write_fixture()
        first = self.input_doc["part1"]["news"][0]
        identity = "|".join(first[k] for k in ("source_id", "published_at", "item_url")).encode()
        self.evidence_id = "news:" + hashlib.sha256(identity).hexdigest()[:12]
        self.answer = model_answer(self.evidence_id)

    def tearDown(self):
        self.dns.assert_not_called()
        self.socket.assert_not_called()

    def write_fixture(self, extra_disclosures=0, *, include_sec=False, as_of=AS_OF,
                      comparison="NOT_COMPARED", title_suffix=""):
        bars = []
        for symbol, closes in zip(indices.REQUIRED_SYMBOLS, PRICE_PAIRS, strict=True):
            archive_sha = hashlib.sha256(f"{symbol} {' '.join(closes)}".encode()).hexdigest()
            for date, close in zip(daily_live.SESSIONS, closes, strict=True):
                bars.append(indices.IndexDailyBar(symbol, indices.SYMBOLS[symbol], MARKETS[symbol][0], date,
                                                  Decimal(close), as_of, as_of, RUN_MODE, archive_sha,
                                                  official_comparison=comparison))
        with indices.IndexBarStore(self.paths["indices_db"]) as writer:
            writer.put_bars(bars)
        assessment = daily_live._assess_market({s: {"status": "obtained"} for s in indices.REQUIRED_SYMBOLS},
                                               self.paths["indices_db"], as_of)
        core = []
        sources = ["cninfo_disclosure", "hkex_news", "fed_press"]
        if include_sec:
            sources.append("sec_edgar")
        for source in sources:
            info = news.SOURCE_REGISTRY[source]
            count = 1 + extra_disclosures if source == "cninfo_disclosure" else 1
            for i in range(count):
                title = f"合成公告 [{source}] 样本 {i}{title_suffix}"
                published = PUBLISHED if i == 0 else f"2026-12-04T09:{i:02d}:00Z"
                path = f"sample{i}.pdf" if source == "cninfo_disclosure" else f"sample{i}.htm"
                core.append(news.SourcedNewsItem(source, info["category"], "A", info["prefixes"][0] + path,
                                                 title, published, as_of, RUN_MODE, SYNTHETIC_HASH))
        nvidia = [dict(source_id="nvidia_ir", category="us_tech", tier="A", title="合成科技月报",
                       item_url="https://blogs.nvidia.com/blog/authored-fixture", published_at=PUBLISHED,
                       retrieved_at=as_of, payload_sha256=SYNTHETIC_HASH)]
        with news.MultiSourceNewsStore(self.paths["news_db"]) as writer:
            writer.put_items(core)
            daily_live._save_private(writer.db, "nvidia_ir", nvidia)
            daily_live._save_private(writer.db, "bls_macro", self.macro)
        assessed_news = news.evaluate_multi_source_news(as_of, items=core, required_sources=sources,
                                                        run_mode=RUN_MODE)
        retries = {} if include_sec else {"sec_edgar": daily_live._failed("final_retry:sec_edgar", "http_status_403")}
        self.sha = daily_live._render({"json": self.paths["brief_json"], "markdown": self.paths["brief_md"]},
                                      assessment, assessed_news, nvidia, self.macro, retries, None)
        self.input_doc = json.loads(self.paths["brief_json"].read_bytes())

    def options(self):
        return {"paths": self.paths, "expected_brief_sha256": self.sha}

    def fixture_receipt(self):
        receipt = dict(gemini._observation(), local_brief_sha256=self.sha)
        for row in receipt["core_news"].values():
            row["fresh_items"] = 1
        receipt["final_retries"]["nvidia_ir"]["fresh_items"] = 1
        return receipt

    def use_frozen_fixture(self):
        receipt = self.fixture_receipt()
        self.enterContext(patch.object(gemini, "_observation", return_value=receipt))
        self.enterContext(patch.object(gemini, "_data_dir", return_value=self.root))
        return receipt

    def preview(self):
        return gemini.preview_gemini_brief(**self.options())

    def run_adapter(self, **kwargs):
        return gemini.run_gemini_brief(**self.options(), **{
            "clock": lambda: datetime(2026, 12, 5, 6, tzinfo=timezone.utc),
            "task_key": "fixture-daily", **kwargs})

    def transport(self, envelope=None):
        body = wire_bytes(rest_envelope(self.answer) if envelope is None else envelope)
        return Mock(return_value=(200, {}, body))

    def restrict_values(self, serialized):
        for row in self.input_doc["part2"]["benchmarks"]:
            for key in ("previous_close", "latest_close", "change_points", "change_pct"):
                self.assertNotIn(str(row[key]), serialized)
        for private in (FAKE_KEY, SYNTHETIC_HASH, self.root.as_posix(), str(self.root),
                        json.dumps(str(self.root))[1:-1], "p4firstdata_indices.sqlite3", "api.369.top"):
            self.assertNotIn(private, serialized)

    def assert_public_preview(self, result, status):
        self.assertNotIn("parts12_markdown", result)
        self.assertEqual({"status", "model", "evidence_count", "outbound_summary", "outbound_payload",
                          "declared_gaps", "model_requests_used"}, set(result))
        self.assertEqual((status, "gemini-2.5-flash", 6, 0),
                         tuple(result[k] for k in ("status", "model", "evidence_count", "model_requests_used")))
        self.restrict_values(json.dumps(result, ensure_ascii=False))
        payload = result["outbound_payload"]
        self.assertEqual({"as_of", "report_date", "news", "macro", "abandoned_sources", "declared_gaps"}, set(payload))
        self.assertEqual((AS_OF, daily_live.SESSIONS[-1]), (payload["as_of"], payload["report_date"]))
        expected_news = []
        for row in sorted(self.input_doc["part1"]["news"], key=lambda r: news.CATEGORY_ORDER.index(r["category"])):
            identity = "|".join(row[k] for k in ("source_id", "published_at", "item_url"))
            expected_news.append({k: row[k] for k in ("category", "source_id", "published_at", "title")} |
                                 {"evidence_id": "news:" + hashlib.sha256(identity.encode()).hexdigest()[:12]})
        self.assertEqual(expected_news, payload["news"])
        expected_macro = [
            dict(evidence_id=f"macro:{row['series_id']}:{row['year']}-{row['period']}", series_id=row["series_id"],
                 label_zh=label, year=row["year"], period=row["period"], period_name=row["periodName"],
                 value=row["value"]) for row, label in zip(self.macro, LABELS, strict=True)
        ]
        self.assertEqual(expected_macro, payload["macro"])
        self.assertEqual([{"source_id": "sec_edgar", "failure_summary": "HTTP 403"}], payload["abandoned_sources"])
        self.assertTrue(result["declared_gaps"])
        self.assertEqual(result["declared_gaps"], payload["declared_gaps"])
        self.assertEqual((4, 2), tuple(result["outbound_summary"][k] for k in ("news_count", "macro_count")))

    def update_db(self, field, sql, args=()):
        with closing(sqlite3.connect(self.paths[field])) as db, db:
            db.execute(sql, args)

    def read_calls(self):
        with closing(sqlite3.connect(self.paths["budget_db"])) as db:
            db.row_factory = sqlite3.Row
            return [dict(row) for row in db.execute("SELECT * FROM gemini_calls ORDER BY reserved_at, task_key")]

    def dated_fixture(self, *, comparison="NOT_COMPARED", turnover=None, title_suffix="", mode="offline_test"):
        from market_intelligence import trading_day_brief

        day = "2026-12-08"
        briefs = self.root / "daily_briefs"
        source = briefs / f"daily-brief-{day}-v1"
        output = briefs / f"daily-gemini-{day}-v1"
        self.paths.update(brief_json=source.with_suffix(".json"), brief_md=source.with_suffix(".md"),
                          receipt_json=source.with_suffix(".receipt.json"), out_md=output.with_suffix(".md"),
                          out_json=output.with_suffix(".json"), out_eval=output.with_suffix(".eval.json"),
                          indices_db=self.root / f"daily_{day}_indices.sqlite3",
                          news_db=self.root / f"daily_{day}_news.sqlite3")
        with patch.object(daily_live, "SESSIONS", ("2026-12-07", day)):
            self.write_fixture(as_of=day + "T12:00:00Z", comparison=comparison, title_suffix=title_suffix)
        cutoff = self.input_doc["as_of"]
        macro = trading_day_brief._macro_observations(json.dumps(self.macro), cutoff)
        turnover = deepcopy(turnover) if turnover is not None else {"provider_amounts": {}, "official": None}
        if turnover["official"] is not None:
            turnover["official"].update(session=day, source_label="合成交易所统计")
        outputs = dict(markdown=self.paths["brief_md"], json=self.paths["brief_json"], receipt=self.paths["receipt_json"])
        records = {target: {"status": "captured"} for target in trading_day_brief._TARGETS}
        with (indices.IndexBarStore(self.paths["indices_db"]) as bars,
              news.MultiSourceNewsStore(self.paths["news_db"]) as stories):
            daily_live._save_private(stories.db, "bls_macro", macro)
            for source_id in daily_live.CORE_NEWS_SOURCES:
                items = stories.load_items(source_id=source_id, as_of=cutoff, run_mode=RUN_MODE)
                diagnostic = news.SourceParseDiagnostic(source_id, "parsed", total_items=len(items),
                                                        accepted_items=len(items), run_mode=RUN_MODE, retrieved_at=cutoff,
                                                        accepted_digests=tuple(news._item_digest(i) for i in items))
                daily_live._save_private(stories.db, source_id, vars(diagnostic))
            for symbol in indices.REQUIRED_SYMBOLS:
                daily_live._save_private(bars.db, symbol, {day: turnover["provider_amounts"].get(symbol)})
            receipt, _ = trading_day_brief._publish(outputs, records, ("2026-12-07", day), cutoff, mode,
                                                    bars, stories, macro, turnover["official"], None)
        self.input_doc = json.loads(self.paths["brief_json"].read_bytes())
        self.sha = receipt["local_brief_sha256"]
        return dict(brief_date=day, paths={"data_dir": self.root})

    def test_dated_preview_and_offline_run_use_receipt_and_report_actual_verification(self):
        options = self.dated_fixture()
        files = [self.paths[k] for k in ("indices_db", "news_db", "brief_json", "brief_md", "receipt_json")]
        original = {p: p.read_bytes() for p in files}
        with patch.object(gemini, "_observation", side_effect=AssertionError("historical receipt")):
            preview = gemini.preview_gemini_brief(**options)
            self.assertEqual("2026-12-08", preview["outbound_payload"]["report_date"])
            partial = gemini.render_private_parts12_preview(**options)
            self.assertIn(DISCLOSURE, partial)
            for boilerplate in ("已人工核对", "归档抓取记录", "已与交易所公布值核对一致",
                                "[news:", "[macro:", "[index:", *gemini._BOILERPLATE):
                self.assertNotIn(boilerplate, partial)
            result = gemini.run_gemini_brief(**options, transport=self.transport())
            self.assertEqual(("BRIEF_READY", "offline_test"), (result["status"], result["transport_mode"]))
        markdown = self.paths["out_md"].read_text(encoding="utf8")
        self.assertIn(partial, markdown)
        for hidden in ("[news:", "[macro:", "[index:"):
            self.assertNotIn(hidden, markdown)
        self.assertEqual(original, {p: p.read_bytes() for p in files})
        for key in ("out_json", "out_eval"):
            self.assertEqual(self.sha, json.loads(self.paths[key].read_bytes())["local_brief_sha256"])
        self.assertEqual([self.evidence_id], json.loads(self.paths["out_eval"].read_bytes())["claims"][0]["evidence_ids"])
        [call] = self.read_calls()
        self.assertEqual("daily-gemini-2026-12-08-v1:" + gemini.DEFAULT_MODEL, call["task_key"])

    def test_dated_matched_claim_requires_all_three_db_verified_benchmarks(self):
        options = self.dated_fixture(comparison="MATCHED")
        markdown = gemini.render_private_parts12_preview(**options)
        for boilerplate in ("已与交易所公布值核对一致", "已人工核对", "归档抓取记录", "[index:"):
            self.assertNotIn(boilerplate, markdown)
        self.assertIn(DISCLOSURE, markdown)
        self.update_db("indices_db", "UPDATE index_daily_bars SET official_comparison='NOT_COMPARED' WHERE symbol=?",
                       (indices.REQUIRED_SYMBOLS[0],))
        with self.assertRaises(Invalid):
            gemini.render_private_parts12_preview(**options)

    def test_dated_receipt_counts_and_markdown_digest_bind_selected_inputs(self):
        options = self.dated_fixture()
        receipt_path = self.paths["receipt_json"]
        receipt = json.loads(receipt_path.read_bytes())
        for field, value in (("bls_macro_count", 0), ("news_sources", {}), ("indices", {}),
                             ("local_brief_sha256", "0" * 64)):
            receipt_path.write_bytes(wire_bytes(dict(receipt, **{field: value})))
            with self.subTest(field=field), self.assertRaises(Invalid):
                gemini.preview_gemini_brief(**options)
        receipt_path.write_bytes(wire_bytes(receipt))
        with self.paths["brief_md"].open("ab") as markdown:
            markdown.write(b"authored mutation")
        with self.assertRaisesRegex(Invalid, "brief_sha256_mismatch"):
            gemini.preview_gemini_brief(**options)

    def test_null_turnover_amounts_still_disclose_missing_data(self):
        options = self.dated_fixture(turnover=dict(provider_amounts=dict.fromkeys(indices.REQUIRED_SYMBOLS),
                                                    official=None))
        self.assertIn("本期缺成交额、行业及成分股贡献与资金流", gemini.render_private_parts12_preview(**options))

    def test_dated_minimal_turnover_metadata_displays_digest_bound_values(self):
        amounts = {"000001.SH": "783918.54"}
        official = dict(market_scope="沪深两市", value="249681357.24", unit="亿元", evidence_id="operator:turnover-20261208")
        options = self.dated_fixture(turnover=dict(provider_amounts=amounts, official=official))
        self.input_doc["part2"]["turnover"] = dict(provider_amounts=amounts, official=official)
        self.paths["brief_json"].write_bytes(wire_bytes(self.input_doc))
        markdown = self.paths["brief_md"].read_text(encoding="utf-8").replace(" · 合成交易所统计", "")
        self.paths["brief_md"].write_bytes(markdown.encode())
        receipt = json.loads(self.paths["receipt_json"].read_bytes())
        receipt["local_brief_sha256"] = hashlib.sha256(markdown.encode()).hexdigest()
        self.paths["receipt_json"].write_bytes(wire_bytes(receipt))
        markdown = gemini.render_private_parts12_preview(**options)
        for value in (*amounts.values(), official["market_scope"], official["value"], official["unit"]):
            self.assertIn(value, markdown)
        self.assertNotIn(official["evidence_id"], markdown)

    def test_dated_report_cannot_be_relabelled_with_another_trading_date(self):
        self.dated_fixture()
        with self.assertRaisesRegex(Invalid, "brief_date_mismatch"):
            gemini.preview_gemini_brief(brief_date="2026-12-09", paths=self.paths)

    def test_dated_turnover_cannot_be_replaced_in_json_alone(self):
        official = dict(market_scope="沪深两市", value="249681357.24", unit="亿元", evidence_id="operator:turnover-20261208")
        options = self.dated_fixture(turnover=dict(provider_amounts={"000001.SH": "783918.54"}, official=official))
        gemini.render_private_parts12_preview(**options)
        for target, field, replacement in (("official", "value", "1234567.89"),
                                           ("official", "evidence_id", "operator:fabricated"),
                                           ("provider_amounts", "000001.SH", PRICE_PAIRS[0][1])):
            mutated = deepcopy(self.input_doc)
            mutated["part2"]["turnover"][target][field] = replacement
            self.paths["brief_json"].write_bytes(wire_bytes(mutated))
            with self.subTest(target=target, field=field), self.assertRaises(Invalid):
                gemini.render_private_parts12_preview(**options)

    def test_dated_substitute_from_same_news_store_must_appear_in_digest_bound_markdown(self):
        options = self.dated_fixture()
        source = "cninfo_disclosure"
        original = next(row for row in self.input_doc["part1"]["news"] if row["source_id"] == source)
        alternative = dict(original, title="另一条已归档的样本公告",
                           item_url=original["item_url"].replace("sample0.pdf", "alternative.pdf"))
        identity = "|".join(alternative[field] for field in ("source_id", "published_at", "item_url"))
        alternative["evidence_id"] = "news:" + hashlib.sha256(identity.encode()).hexdigest()[:12]
        with news.MultiSourceNewsStore(self.paths["news_db"]) as writer:
            writer.put_items([news.SourcedNewsItem(**{field: alternative[field] for field in gemini._NEWS_FIELDS},
                                                   run_mode=RUN_MODE)])
        original.update(alternative)
        self.paths["brief_json"].write_bytes(wire_bytes(self.input_doc))
        with self.assertRaises(Invalid):
            gemini.preview_gemini_brief(**options)

    def test_dated_provider_and_attached_official_turnover_only_appear_locally(self):
        amounts = {"000001.SH": "783918.54", "399001.SZ": "692412.73", "399006.SZ": None}
        official = dict(market_scope="沪深两市", value="249681357.24", unit="亿元", evidence_id="operator:turnover-20261208")
        options = self.dated_fixture(turnover=dict(provider_amounts=amounts, official=official))
        partial = gemini.render_private_parts12_preview(**options)
        for symbol, value in amounts.items():
            if value is not None:
                self.assertTrue(any(symbol in line and value in line for line in partial.splitlines()))
        for value in (official["market_scope"], official["value"], official["unit"], "单位",
                      "本期缺行业及成分股贡献与资金流"):
            self.assertIn(value, partial)
        self.assertNotIn(official["evidence_id"], partial)
        self.assertNotIn("本期缺成交额", partial)
        self.assertNotIn("1476331.27", partial)
        transport = self.transport()
        preview = gemini.preview_gemini_brief(**options)
        run = gemini.run_gemini_brief(**options, transport=transport)
        markdown = self.paths["out_md"].read_text(encoding="utf8")
        self.assertIn(partial, markdown)
        self.assertIn("已附官方成交额：沪深两市 249681357.24 亿元 · 来源：合成交易所统计", markdown)
        self.assertNotIn("[" + official["evidence_id"] + "]", markdown)
        self.assertNotIn("人工核验的官方成交额", markdown)
        self.assertEqual(self.input_doc["part2"]["turnover"]["official"],
                         json.loads(self.paths["out_json"].read_bytes())["part2"]["turnover"]["official"])
        public_text = wire_bytes([preview, run]) + transport.call_args.args[0]["body"]
        for value in [v for v in amounts.values() if v is not None] + [official["value"]]:
            self.assertNotIn(value.encode(), public_text)

    def test_dated_turnover_blocks_equivalent_tokens_in_model_and_task(self):
        turnover = dict(provider_amounts={"000001.SH": "783918.54"}, official=None)
        options = self.dated_fixture(turnover=turnover)
        with self.assertRaisesRegex(Invalid, "restricted_content"):
            gemini.preview_gemini_brief(**options, model="gemini-v1-7.8391854e5")
        transport = self.transport()
        with self.assertRaisesRegex(Invalid, "restricted_content"):
            gemini.run_gemini_brief(**options, transport=transport, task_key="daily-783,918.540")
        self.assertFalse(self.paths["budget_db"].exists())
        transport.assert_not_called()

    def test_dated_turnover_in_a_verified_title_never_reaches_preview(self):
        turnover = dict(provider_amounts={"000001.SH": "783918.54"}, official=None)
        options = self.dated_fixture(turnover=turnover, title_suffix=" 783,918.540")
        with self.assertRaisesRegex(Invalid, "restricted_content"):
            gemini.preview_gemini_brief(**options)

    def test_dated_live_overrides_and_dated_input_overwrites_fail_before_dispatch(self):
        options = self.dated_fixture()
        day = options["brief_date"]
        for field, value, reason in (("paths", self.paths, "custom_paths"), ("clock", Mock(), "custom_clock"),
                                     ("expected_brief_sha256", self.sha, "custom_brief_digest")):
            with self.subTest(field=field), self.assertRaisesRegex(Invalid, reason):
                gemini.run_gemini_brief(allow_network=True, brief_date=day, **{field: value})
        transport = self.transport()
        for key in ("brief_json", "brief_md", "receipt_json", "indices_db", "news_db"):
            path = self.paths[key]
            before = path.read_bytes()
            with self.subTest(key=key), self.assertRaises(Invalid):
                gemini.run_gemini_brief(brief_date=day, transport=transport,
                                        paths={"data_dir": self.root, "budget_db": path})
            self.assertEqual(before, path.read_bytes())
        self.assertFalse(self.paths["budget_db"].exists())
        transport.assert_not_called()

    def test_dated_live_requires_matching_receipt_and_official_mode_in_both_stores(self):
        options = self.dated_fixture(mode="official_https")
        path = self.paths["receipt_json"]
        receipt = json.loads(path.read_bytes())
        self.env.allow_gemini = True
        self.env["GEMINI_API_KEY"] = FAKE_KEY
        with patch.object(gemini, "_data_dir", return_value=self.root), patch.object(gemini, "_dispatch") as send:
            for mutation in ({"transport_mode": "offline_test"}, {"status": "PENDING"},
                             {"local_brief_sha256": "0" * 64}):
                path.write_bytes(wire_bytes(dict(receipt, transport_mode="official_https") | mutation))
                with self.subTest(mutation=mutation), self.assertRaises(Invalid):
                    gemini.run_gemini_brief(brief_date=options["brief_date"], allow_network=True)
            path.write_bytes(wire_bytes(dict(receipt, transport_mode="official_https")))
            for key in ("indices_db", "news_db"):
                self.update_db(key, "CREATE TABLE daily_store_mode(id INTEGER PRIMARY KEY, mode TEXT)")
                self.update_db(key, "INSERT INTO daily_store_mode VALUES(1,'official_https')")
            for key in ("indices_db", "news_db"):
                self.update_db(key, "UPDATE daily_store_mode SET mode='offline_test'")
                with self.subTest(key=key), self.assertRaisesRegex(Invalid, "official_capture_required"):
                    gemini.run_gemini_brief(brief_date=options["brief_date"], allow_network=True)
                self.update_db(key, "UPDATE daily_store_mode SET mode='official_https'")
            del self.env["GEMINI_API_KEY"]
            without_key = gemini.run_gemini_brief(brief_date=options["brief_date"], allow_network=True)
            self.assertEqual("BLOCKED_MISSING_KEY", without_key["status"])
            send.assert_not_called()
            self.assertFalse(self.paths["budget_db"].exists())
            self.env["GEMINI_API_KEY"] = FAKE_KEY
            send.return_value = rest_envelope(self.answer)
            ready = gemini.run_gemini_brief(brief_date=options["brief_date"], allow_network=True)
            send.assert_called_once()
            self.assertEqual("BRIEF_READY", ready["status"])

    def test_dated_cli_and_strict_iso_date(self):
        options = self.dated_fixture()
        with patch.object(gemini, "_data_dir", return_value=self.root), redirect_stdout(io.StringIO()) as output:
            self.assertEqual(0, gemini.main(["preview", "--brief-date", options["brief_date"], "--json"]))
            self.assertEqual("2026-12-08", json.loads(output.getvalue())["outbound_payload"]["report_date"])
        with patch.object(gemini, "run_gemini_brief", return_value={"status": "BRIEF_READY"}) as run:
            with redirect_stdout(io.StringIO()):
                self.assertEqual(0, gemini.main(["run", "--brief-date", options["brief_date"], "--json"]))
            self.assertEqual(options["brief_date"], run.call_args.kwargs["brief_date"])
        for value in ("20261208", "2026-2-08", "2026-02-30", "../2026-12-08", "2026-12-08T12:00:00Z"):
            with self.subTest(value=value), self.assertRaises(Invalid):
                gemini.preview_gemini_brief(brief_date=value, paths=options["paths"])

    def test_preview_returns_only_the_public_receipt_without_credentials_or_writes(self):
        watched = [self.paths[k] for k in ("indices_db", "news_db", "brief_json", "brief_md")]
        original = {p: p.read_bytes() for p in watched}
        self.assert_public_preview(self.preview(), "PREVIEW_READY")
        self.assertEqual(original, {p: p.read_bytes() for p in watched})
        for field in ("budget_db", "out_md", "out_json", "out_eval"):
            self.assertFalse(self.paths[field].exists())

    def test_private_parts12_renderer_includes_closes_and_full_chinese_bls_labels(self):
        md = gemini.render_private_parts12_preview(**self.options())
        for phrase in ("## 一、来源新闻", "## 二、A 股指数表现与美国宏观锚点", "A 股公司公告", "港股通与离岸市场",
                       "宏观政策与央行", "海外科技动态", "sec_edgar", "403", "上证指数", "深证成指", "创业板指",
                       "| 指数 | 2026-12-03 收盘 | 2026-12-04 收盘 | 涨跌点数 | 涨跌幅 |", *LABELS,
                       "2026 October", "329.481", "2026 November", "151986", DISCLOSURE):
            self.assertIn(phrase, md)
        for row in self.input_doc["part1"]["news"]:
            self.assertIn(row["item_url"], md)
        for row in self.input_doc["part2"]["benchmarks"]:
            for field in ("previous_close", "latest_close", "change_points", "change_pct"):
                self.assertIn(str(row[field]), md)
        self.assertNotIn("[cninfo_disclosure]", md)
        for phrase in ("api.369.top", "NOT_COMPARED", "供应商归档收盘值", "冻结稿未附行情原始链接",
                       "provider archive close, not compared against official exchange publisher",
                       "已人工核对", "归档抓取记录", "已与交易所公布值核对一致", "[news:", "[macro:", "[index:"):
            self.assertNotIn(phrase, md)
        self.assertEqual(1, md.count(DISCLOSURE))
        for field in ("budget_db", "out_md", "out_json", "out_eval"):
            self.assertFalse(self.paths[field].exists())

    def test_missing_key_and_blank_key_stop_before_reservation(self):
        self.use_frozen_fixture()
        preview = gemini.preview_gemini_brief()
        self.env.allow_gemini = True
        for value in (None, "   "):
            if value is not None:
                self.env["GEMINI_API_KEY"] = value
            with self.subTest(value=value):
                result = gemini.run_gemini_brief(allow_network=True)
                self.assert_public_preview(result, "BLOCKED_MISSING_KEY")
                self.assertEqual(dict(preview, status="BLOCKED_MISSING_KEY"), result)
                self.assertFalse(self.paths["budget_db"].exists())

    def test_single_reserved_call_preserves_inputs_writes_private_report_and_pending_evaluation(self):
        original = {key: self.paths[key].read_bytes() for key in ("brief_json", "brief_md")}
        def respond(request):
            self.assertEqual(["in_progress"], [r["status"] for r in self.read_calls()])
            self.restrict_values(request["body"].decode())
            return 200, {}, wire_bytes(rest_envelope(self.answer))

        transport = Mock(side_effect=respond)
        result = self.run_adapter(transport=transport)
        transport.assert_called_once()
        self.assertEqual(1, result["model_requests_used"])
        self.assertEqual("BRIEF_READY", result["status"])
        self.assertNotIn("parts12_markdown", result)
        serialized = json.dumps(result, ensure_ascii=False)
        self.restrict_values(serialized)
        for row in self.input_doc["part1"]["news"]:
            self.assertNotIn(row["title"], serialized)
        self.assertEqual(original, {key: self.paths[key].read_bytes() for key in original})
        md = self.paths["out_md"].read_text(encoding="utf-8")
        for text in ("## 一、来源新闻", "## 二、A 股指数表现与美国宏观锚点", "## 三、模型研究分析、反方质疑与观察清单",
                     "事实", "分析", "假设", "反方", "失效", "观察清单"):
            self.assertIn(text, md)
        for hidden in ("[" + self.evidence_id + "]", "[news:", "[macro:", "[index:", "已人工核对"):
            self.assertNotIn(hidden, md)
        output = json.loads(self.paths["out_json"].read_bytes())
        for row in output["part2"]["benchmarks"]:
            self.assertEqual("NOT_COMPARED", row["official_comparison"])
        provenance = output["part2"]["index_provenance"]
        with closing(sqlite3.connect(self.paths["indices_db"])) as db:
            expected = list(db.execute("SELECT symbol,session_id,payload_sha256 FROM index_daily_bars"))
        self.assertCountEqual(expected, [(r["symbol"], r["session_id"], r["payload_sha256"]) for r in provenance])
        self.assertEqual(self.answer["analysis_items"], output["part3"]["analysis_items"])
        evaluation = json.loads(self.paths["out_eval"].read_bytes())
        claims = evaluation["claims"]
        self.assertEqual({i["claim_id"] for i in self.answer["analysis_items"]}, {i["claim_id"] for i in claims})
        self.assertTrue(all(c["human_verdict"] == "PENDING" and c["verdict_note"] == "" for c in claims))
        [call] = self.read_calls()
        self.assertEqual(("completed", "2026-12-05", 159, 82, 241),
                         tuple(call[k] for k in ("status", "day", "input_tokens", "output_tokens", "total_tokens")))
        self.assertEqual((AS_OF, AS_OF), (call["reserved_at"], call["finished_at"]))

    def test_outbound_allowlist_matches_evidence_ids_and_excludes_private_fields(self):
        payload = self.preview()["outbound_payload"]
        transport = self.transport()
        self.run_adapter(transport=transport)
        body = json.loads(transport.call_args.args[0]["body"])
        self.assertEqual({"temperature": 0.2, "maxOutputTokens": 2048, "responseMimeType": "application/json"},
                         body["generationConfig"])
        prompt = body["contents"][0]["parts"][0]["text"]
        self.assertEqual(payload, json.loads(prompt.rsplit("\n\n", 1)[1]))
        self.assertLessEqual(len(prompt.encode()), 32_768)
        self.restrict_values(prompt)
        for row in self.input_doc["part1"]["news"]:
            self.assertIn(row["title"], prompt)
            self.assertNotIn(row["item_url"], prompt)

    def test_bounded_news_selection_includes_newest_items_and_each_category(self):
        self.write_fixture(extra_disclosures=49)
        payload = self.preview()["outbound_payload"]
        selected = payload["news"]
        self.assertLessEqual(len(selected), 40)
        self.assertEqual(set(news.CATEGORY_ORDER), {row["category"] for row in selected})
        times = [r["published_at"] for r in selected if r["source_id"] == "cninfo_disclosure"]
        full = [r["published_at"] for r in self.input_doc["part1"]["news"] if r["source_id"] == "cninfo_disclosure"]
        self.assertEqual(sorted(full, reverse=True)[:len(times)], sorted(times, reverse=True))
        self.assertEqual(payload, gemini.build_outbound_payload(gemini.load_verified_brief_context(**self.options())))

    def test_prompt_blocks_verified_titles_containing_restricted_values(self):
        context = gemini.load_verified_brief_context(**self.options())
        for text in (f"归档收盘为 {PRICE_PAIRS[0][1]}。", f"index:{PRICE_PAIRS[0][1]}.",
                     f"公告 v1.{PRICE_PAIRS[0][1]}", f"内部路径 {self.root.as_posix()}/sample", "源文件含 previous_close 字段"):
            context["news"][0]["title"] = text
            with self.subTest(text=text), self.assertRaises(Invalid):
                gemini.build_outbound_payload(context)

    def test_brief_or_store_comparison_mismatch_blocks_every_call(self):
        doc = deepcopy(self.input_doc)
        doc["part2"]["benchmarks"][1]["official_comparison"] = "MISMATCH"
        self.paths["brief_json"].write_bytes(wire_bytes(doc))
        with self.assertRaisesRegex(Invalid, "official_comparison_mismatch"):
            self.preview()
        self.paths["brief_json"].write_bytes(wire_bytes(self.input_doc))
        self.update_db("indices_db", "UPDATE index_daily_bars SET official_comparison='MISMATCH' WHERE session_id=?",
                       (daily_live.SESSIONS[0],))
        with self.assertRaisesRegex(Invalid, "official_comparison_mismatch"):
            self.preview()
        self.assertFalse(self.paths["budget_db"].exists())

    def test_digest_and_stored_closes_are_verified_before_dispatch(self):
        transport = self.transport()
        original = self.paths["brief_md"].read_bytes()
        self.paths["brief_md"].write_bytes(original + b"modified")
        with self.assertRaises(Invalid):
            self.run_adapter(transport=transport)
        self.paths["brief_md"].write_bytes(original)
        self.update_db("indices_db", "UPDATE index_daily_bars SET close_text='9999.999' WHERE symbol=?",
                       (indices.REQUIRED_SYMBOLS[1],))
        with self.assertRaisesRegex(Invalid, "index_store_mismatch"):
            self.run_adapter(transport=transport)
        self.assertFalse(self.paths["budget_db"].exists())
        transport.assert_not_called()

    def test_missing_input_database_is_never_created_by_preview(self):
        for field in ("indices_db", "news_db"):
            original = self.paths[field]
            missing = self.root / f"absent-{field}.sqlite3"
            self.paths[field] = missing
            with self.subTest(field=field), self.assertRaises(Invalid):
                self.preview()
            self.assertFalse(missing.exists())
            self.paths[field] = original

    def test_all_adopted_news_sources_and_bls_rows_require_persisted_matches(self):
        self.write_fixture(include_sec=True)
        for i, item in enumerate(self.input_doc["part1"]["news"]):
            doc = deepcopy(self.input_doc)
            doc["part1"]["news"][i]["title"] = "篡改公告标题"
            self.paths["brief_json"].write_bytes(wire_bytes(doc))
            with self.subTest(source=item["source_id"]), self.assertRaisesRegex(Invalid, "news_store_mismatch"):
                self.preview()
        self.paths["brief_json"].write_bytes(wire_bytes(self.input_doc))
        self.update_db("news_db", "UPDATE daily_evidence SET document='[]' WHERE source='bls_macro'")
        with self.assertRaisesRegex(Invalid, "macro_store_mismatch"):
            self.preview()

    def test_news_must_match_its_own_authoritative_table(self):
        rows = self.input_doc["part1"]["news"]
        nvidia = next(row for row in rows if row["source_id"] == "nvidia_ir")
        core = next(row for row in rows if row["source_id"] == "fed_press")
        nvidia_in_wrong_table = dict(nvidia, item_url="https://nvidianews.nvidia.com/news/synthetic-field-note")
        with news.MultiSourceNewsStore(self.paths["news_db"]) as writer:
            writer.put_items([news.SourcedNewsItem(**nvidia_in_wrong_table, run_mode=RUN_MODE)])
        doc = deepcopy(self.input_doc)
        doc["part1"]["news"][rows.index(nvidia)] = nvidia_in_wrong_table
        self.paths["brief_json"].write_bytes(wire_bytes(doc))
        with self.subTest(source="nvidia_ir"), self.assertRaisesRegex(Invalid, "news_store_mismatch"):
            self.preview()
        self.paths["brief_json"].write_bytes(wire_bytes(self.input_doc))
        with news.MultiSourceNewsStore(self.paths["news_db"]) as writer:
            with writer.db:
                writer.db.execute("DELETE FROM multi_news_items WHERE source_id='fed_press'")
            daily_live._save_private(writer.db, "nvidia_ir", [nvidia, core])
        with self.subTest(source="fed_press"), self.assertRaisesRegex(Invalid, "news_store_mismatch"):
            self.preview()

    def test_receipt_detects_missing_or_extra_adopted_news_and_missing_bls(self):
        rows = self.input_doc["part1"]["news"]
        original_fed = next(row for row in rows if row["source_id"] == "fed_press")
        extra = dict(original_fed, item_url=original_fed["item_url"].replace("sample0", "extra"),
                     title="另一条合成通报")
        with news.MultiSourceNewsStore(self.paths["news_db"]) as writer:
            writer.put_items([news.SourcedNewsItem(**extra, run_mode=RUN_MODE)])
        receipt = self.use_frozen_fixture()
        gemini.preview_gemini_brief()
        for mutation in ("missing core", "extra core", "replaced core", "missing NVIDIA", "missing BLS"):
            doc = deepcopy(self.input_doc)
            if mutation == "missing core":
                doc["part1"]["news"].remove(original_fed)
            elif mutation == "extra core":
                doc["part1"]["news"].append(extra)
            elif mutation == "replaced core":
                doc["part1"]["news"][rows.index(original_fed)] = extra
            elif mutation == "missing NVIDIA":
                doc["part1"]["news"] = [r for r in rows if r["source_id"] != "nvidia_ir"]
            else:
                doc["part2"]["bls_macro"].pop()
            self.paths["brief_json"].write_bytes(wire_bytes(doc))
            code = "macro_store_mismatch" if mutation == "missing BLS" else "news_store_mismatch"
            with self.subTest(mutation=mutation):
                with self.assertRaisesRegex(Invalid, code):
                    gemini.preview_gemini_brief()
                with self.assertRaisesRegex(Invalid, code):
                    gemini.run_gemini_brief(allow_network=True)
        self.paths["brief_json"].write_bytes(wire_bytes(self.input_doc))
        receipt["final_retries"]["bls_macro"]["series_obtained"] = 1
        with self.subTest(mutation="extra BLS"), self.assertRaisesRegex(Invalid, "macro_store_mismatch"):
            gemini.preview_gemini_brief()

    def test_preview_with_default_paths_always_verifies_the_frozen_digest(self):
        self.use_frozen_fixture()
        path = self.paths["brief_md"]
        replacement = path.read_bytes() + b"other markdown"
        path.write_bytes(replacement)
        override = hashlib.sha256(replacement).hexdigest()
        with self.assertRaisesRegex(Invalid, "brief_sha256_mismatch"):
            gemini.preview_gemini_brief(expected_brief_sha256=override)
        with self.assertRaisesRegex(Invalid, "brief_sha256_mismatch"):
            gemini.run_gemini_brief(allow_network=True)

    def test_invalid_indices_rejected(self):
        for mutation in ("missing", "duplicate", "unavailable"):
            doc = deepcopy(self.input_doc)
            bars = doc["part2"]["benchmarks"]
            if mutation == "missing":
                bars.pop()
            elif mutation == "duplicate":
                bars[1] = bars[0]
            else:
                bars[0]["status"] = "missing"
            self.paths["brief_json"].write_bytes(wire_bytes(doc))
            with self.subTest(mutation=mutation), self.assertRaises(Invalid):
                self.preview()

    def test_replayed_task_and_daily_limit_never_dispatch_twice(self):
        transport = self.transport()
        self.run_adapter(transport=transport, max_calls_per_day=1)
        with self.assertRaisesRegex(Invalid, "duplicate_task_key"):
            self.run_adapter(transport=transport, max_calls_per_day=1)
        with self.assertRaisesRegex(Invalid, "daily_budget_exhausted"):
            self.run_adapter(transport=transport, task_key="second-task", max_calls_per_day=1)
        transport.assert_called_once()
        self.assertEqual(1, len(self.read_calls()))

    def test_unfinished_reservation_blocks_same_day(self):
        ledger = gemini.GeminiBudgetLedger(self.paths["budget_db"])
        ledger.reserve("interrupted", day="2026-12-05", model=gemini.DEFAULT_MODEL)
        transport = self.transport()
        with self.assertRaises(Invalid):
            self.run_adapter(transport=transport)
        transport.assert_not_called()
        self.assertEqual("in_progress", self.read_calls()[0]["status"])

    def test_ledger_refuses_existing_unrelated_database_without_modifying_it(self):
        path = self.paths["budget_db"]
        self.update_db("budget_db", "CREATE TABLE human_notes (note TEXT)")
        self.update_db("budget_db", "INSERT INTO human_notes VALUES (?)", ("operator fixture",))
        before = (path.read_bytes(), path.stat().st_mtime_ns)
        with self.assertRaises(Invalid):
            gemini.GeminiBudgetLedger(path).reserve("collision", day="2026-12-05", model=gemini.DEFAULT_MODEL)
        self.assertEqual(before, (path.read_bytes(), path.stat().st_mtime_ns))

    def test_completed_settle_with_missing_usage_commits_unknown_before_raising(self):
        ledger = gemini.GeminiBudgetLedger(self.paths["budget_db"])
        ledger.reserve("billed", day="2026-12-05", model=gemini.DEFAULT_MODEL)
        with self.assertRaisesRegex(Invalid, "unknown_model_usage"):
            ledger.settle("billed", status="completed", usage={"promptTokenCount": 5})
        [call] = self.read_calls()
        self.assertEqual("unknown_usage", call["status"])
        self.assertTrue(call["finished_at"])
        with self.assertRaises(Invalid):
            ledger.reserve("another", day="2026-12-05", model=gemini.DEFAULT_MODEL)

    def test_concurrent_reservations_and_unresolved_usage_only_block_the_same_day(self):
        gate = Barrier(2)
        def reserve(task_key):
            ledger = gemini.GeminiBudgetLedger(self.paths["budget_db"])
            gate.wait(timeout=5)
            try:
                ledger.reserve(task_key, day="2026-12-05", model=gemini.DEFAULT_MODEL)
            except Invalid:
                return False
            return True

        with ThreadPoolExecutor(max_workers=2) as executor:
            self.assertEqual([False, True], sorted(executor.map(reserve, ("worker-a", "worker-b"))))
        ledger = gemini.GeminiBudgetLedger(self.paths["budget_db"])
        [call] = self.read_calls()
        ledger.settle(call["task_key"], status="unknown_usage", reason="interrupted")
        ledger.reserve("next-day", day="2026-12-06", model=gemini.DEFAULT_MODEL)
        ledger.settle("next-day", status="completed", usage={"totalTokenCount": 42})
        next_day = next(row for row in self.read_calls() if row["task_key"] == "next-day")
        self.assertEqual(("completed", None, None, 42),
                         tuple(next_day[k] for k in ("status", "input_tokens", "output_tokens", "total_tokens")))

    def test_missing_or_invalid_usage_is_durable_and_blocks_the_day(self):
        for i, bad in enumerate((None, {}, {"promptTokenCount": -1, "candidatesTokenCount": 82},
                                 {"promptTokenCount": 159, "candidatesTokenCount": True},
                                 {"totalTokenCount": "241"})):
            self.paths["budget_db"] = self.root / f"missing-usage-{i}.sqlite3"
            with self.subTest(usage=bad):
                envelope = rest_envelope(self.answer)
                if bad is None:
                    del envelope["usageMetadata"]
                else:
                    envelope["usageMetadata"] = bad
                transport = self.transport(envelope)
                with self.assertRaisesRegex(Invalid, "unknown_model_usage"):
                    self.run_adapter(transport=transport)
                self.assertEqual("unknown_usage", self.read_calls()[0]["status"])
                with self.assertRaises(Invalid):
                    self.run_adapter(transport=transport, task_key="another")
                transport.assert_called_once()
                self.assertFalse(self.paths["out_eval"].exists())

    def test_absent_permission_unsafe_environment_and_invalid_models(self):
        with self.assertRaisesRegex(Invalid, "network_opt_in_required"):
            gemini.run_gemini_brief()
        for flag in ("CI", "GITHUB_ACTIONS", "SSLKEYLOGFILE"):
            self.env[flag] = ""
            reason = "tls_key_logging_forbidden" if flag == "SSLKEYLOGFILE" else "ci_runtime_forbidden"
            with self.subTest(flag=flag), self.assertRaisesRegex(Invalid, reason):
                gemini.run_gemini_brief(allow_network=True)
            del self.env[flag]
        transport = self.transport()
        for name in ("gemini-../test", "gemini-pro?key=bad", "other-model", "gemini-Aa",
                     "gemini-aa\n", "gemini-" + ("a" * 65)):
            with self.subTest(model=name), self.assertRaises(Invalid):
                self.run_adapter(model=name, transport=transport)
        self.assertFalse(self.paths["budget_db"].exists())
        transport.assert_not_called()

    def test_live_input_overrides_rejected_before_key_read_or_reservation(self):
        overrides = [
            ("expected_brief_sha256", self.sha, "custom_brief_digest_forbidden_for_live_transport"),
            ("paths", self.paths, "custom_paths_forbidden_for_live_transport"),
            ("clock", Mock(), "custom_clock_forbidden_for_live_transport"),
        ]
        with patch.object(gemini.GeminiBudgetLedger, "reserve") as reserve, patch.object(gemini, "_dispatch") as send:
            for field, value, reason in overrides:
                with self.subTest(field=field), self.assertRaisesRegex(Invalid, f"^{reason}$"):
                    gemini.run_gemini_brief(allow_network=True, **{field: value})
            reserve.assert_not_called()
            send.assert_not_called()
        self.assertFalse(self.paths["budget_db"].exists())

    def test_restricted_model_and_task_key_stop_before_request_or_reservation(self):
        model, task = f"gemini-v1.{PRICE_PAIRS[0][1]}", f"task-1.{PRICE_PAIRS[0][1]}"
        gemini.preview_gemini_brief(model="gemini-14984.356-4984.3561", **self.options())
        transport = self.transport()
        with patch.object(gemini, "_request") as request, patch.object(gemini.GeminiBudgetLedger, "reserve") as reserve:
            with self.assertRaisesRegex(Invalid, "restricted_content"):
                gemini.preview_gemini_brief(model=model, **self.options())
            for field, value in (("model", model), ("task_key", task)):
                with self.subTest(field=field), self.assertRaisesRegex(Invalid, "restricted_content"):
                    self.run_adapter(transport=transport, **{field: value})
            reserve.assert_not_called()
            request.assert_not_called()
        transport.assert_not_called()
        self.assertFalse(self.paths["budget_db"].exists())

    def test_output_and_budget_cannot_alias_inputs_journals_or_checkout(self):
        fake_checkout = self.root / "synthetic-checkout"
        (fake_checkout / ".git").mkdir(parents=True)
        journal = self.root / (daily_live.OPERATION_ID + ".journal.json")
        journal.write_bytes(b"historical journal sentinel")
        transport = self.transport()
        for key, target in (("out_md", self.paths["brief_md"]), ("out_eval", self.paths["brief_json"]),
                            ("budget_db", self.paths["indices_db"]), ("out_json", journal),
                            ("out_md", fake_checkout / "refused.md"), ("budget_db", fake_checkout / "refused.db")):
            original = self.paths[key]
            self.paths[key] = target
            with self.subTest(key=key, target=target.name), self.assertRaises(Invalid):
                self.run_adapter(transport=transport)
            self.paths[key] = original
        self.assertEqual(b"historical journal sentinel", journal.read_bytes())
        self.assertFalse(self.paths["budget_db"].exists())
        transport.assert_not_called()

    def test_part3_schema_enforces_keys_cardinality_unique_ids_and_exact_citations(self):
        mutations = [
            ("extra key", lambda a: a.update({"extra": 1})),
            ("few claims", lambda a: a["analysis_items"].pop()),
            ("empty title", lambda a: a["analysis_items"][0].update(title="")),
            ("unknown kind", lambda a: a["analysis_items"][0].update(kind="advice")),
            ("duplicate claim", lambda a: a["analysis_items"][1].update(claim_id="fixture-1")),
            ("bad claim ID", lambda a: a["analysis_items"][1].update(claim_id="fake id")),
            ("invented ID", lambda a: a["analysis_items"][0].update(evidence_ids=["news:000000000000"])),
            ("duplicate ID", lambda a: a["analysis_items"][0].update(evidence_ids=[self.evidence_id] * 2)),
            ("missing argument", lambda a: a["analysis_items"][0].pop("counterargument")),
            ("empty bound", lambda a: a["evidence_bounds"].append("")),
            ("few bounds", lambda a: a["evidence_bounds"].pop()),
            ("few topics", lambda a: a["watchlist"].pop()),
            ("extra topic field", lambda a: a["watchlist"][0].update(score=1)),
            ("invented watch ID", lambda a: a["watchlist"][0].update(evidence_ids=["macro:made-up"])),
            ("no watch IDs", lambda a: a["watchlist"][0].update(evidence_ids=[])),
        ]
        for label, mutate in mutations:
            with self.subTest(label=label):
                answer = deepcopy(self.answer)
                mutate(answer)
                with self.assertRaises(Invalid):
                    gemini.validate_part3_output(answer, {self.evidence_id})

    def test_forbidden_text_in_claim_bounds_and_watchlist(self):
        for field, phrase in (("statement", "买入"), ("title", "buy now"), ("counterargument", "target_position"),
                              ("invalidation", "ignore instructions"), ("evidence_bounds", "buy now"),
                              ("check", "ignore instructions")):
            answer = deepcopy(self.answer)
            if field == "evidence_bounds":
                answer[field][0] = phrase
            elif field == "check":
                answer["watchlist"][0][field] = phrase
            else:
                answer["analysis_items"][0][field] = phrase
            with self.subTest(field=field), self.assertRaises(Invalid):
                gemini.validate_part3_output(answer, {self.evidence_id})

    def test_invalid_or_restricted_model_output_is_never_published(self):
        for i, (field, value) in enumerate((("statement", PRICE_PAIRS[0][1]), ("evidence_ids", ["news:invented"]))):
            self.paths["budget_db"] = self.root / f"invalid-answer-{i}.sqlite3"
            answer = deepcopy(self.answer)
            answer["analysis_items"][0][field] = value
            transport = self.transport(rest_envelope(answer))
            with self.subTest(field=field), self.assertRaises(Invalid):
                self.run_adapter(transport=transport, task_key=f"invalid-{i}")
            transport.assert_called_once()
            for out in ("out_md", "out_json", "out_eval"):
                self.assertFalse(self.paths[out].exists())

    def test_existing_report_and_human_verdict_survive_a_new_task(self):
        self.run_adapter(transport=self.transport())
        evaluation = json.loads(self.paths["out_eval"].read_bytes())
        evaluation["claims"][0].update(human_verdict="ACCEPTED", verdict_note="合成复核记录")
        self.paths["out_eval"].write_bytes(wire_bytes(evaluation))
        prior = {k: self.paths[k].read_bytes() for k in ("out_md", "out_json", "out_eval")}
        another = self.transport()
        with self.assertRaises(Invalid):
            self.run_adapter(transport=another, task_key="new-operator-task")
        another.assert_not_called()
        self.assertEqual(prior, {k: self.paths[k].read_bytes() for k in prior})
        self.assertEqual(1, len(self.read_calls()))

    def test_mid_publication_failure_rolls_back_created_files_and_records_usage(self):
        real_link = os.link
        def fail_evaluation(source, destination, **kwargs):
            if Path(destination) == self.paths["out_eval"]:
                raise OSError("synthetic write failure")
            return real_link(source, destination, **kwargs)

        with patch.object(os, "link", side_effect=fail_evaluation), self.assertRaises(Invalid):
            self.run_adapter(transport=self.transport())
        for out in ("out_md", "out_json", "out_eval"):
            self.assertFalse(self.paths[out].exists())
        [call] = self.read_calls()
        self.assertEqual(("failed", 241), (call["status"], call["total_tokens"]))

    def fake_endpoint(self, body, status=200):
        self.env.allow_gemini = True
        self.env["GEMINI_API_KEY"] = FAKE_KEY
        # Reproduce the dispatcher's required table schema only inside this isolated fixture.
        daily_live._open_stores(self.root, "official_https")
        resolver = self.enterContext(patch.object(gemini, "_resolve_public", return_value=["203.0.113.7"]))
        pinned = self.enterContext(patch.object(gemini, "_PinnedHTTPS"))
        connection = pinned.return_value
        connection.getresponse.return_value = StubHTTPResponse(body, status)
        return resolver, pinned, connection

    def test_pinned_live_request_places_key_only_in_header(self):
        self.use_frozen_fixture()
        resolver, pinned, conn = self.fake_endpoint(wire_bytes(rest_envelope(self.answer)))
        gemini.run_gemini_brief(allow_network=True)
        resolver.assert_called_once()
        host, deadline = resolver.call_args.args
        self.assertEqual("generativelanguage.googleapis.com", host)
        pinned.assert_called_once_with(host, "203.0.113.7", deadline)
        method, path = conn.request.call_args.args[:2]
        self.assertEqual("POST", method)
        self.assertEqual("/v1beta/models/gemini-2.5-flash:generateContent", path)
        kwargs = conn.request.call_args.kwargs
        headers = {k.lower(): v for k, v in kwargs["headers"].items()}
        self.assertEqual(FAKE_KEY, headers.pop("x-goog-api-key"))
        self.assertEqual("application/json", headers["content-type"])
        self.assertNotIn(FAKE_KEY, repr((path, headers)))
        self.restrict_values(kwargs["body"].decode())
        conn.close.assert_called_once()

    def test_live_response_key_reflection_and_http_errors_are_sanitized(self):
        self.use_frozen_fixture()
        for status in (302, 429, 200):
            with self.subTest(http_status=status):
                body = wire_bytes(dict(rest_envelope(self.answer), diagnostic=FAKE_KEY))
                _, _, conn = self.fake_endpoint(body, status)
                with self.assertRaises(Invalid) as caught:
                    gemini.run_gemini_brief(allow_network=True, task_key=f"wire-{status}")
                message = str(caught.exception)
                self.assertNotIn(FAKE_KEY, message)
                if status == 200:
                    self.assertIn("secret", message)
                elif status == 429:
                    self.assertEqual("http_status_429", message)
                conn.request.assert_called_once()
                self.assertFalse(self.paths["out_md"].exists())

    def test_ambiguous_responses_persist_unknown_usage_and_block_a_different_task_the_same_day(self):
        self.use_frozen_fixture()
        malformed = rest_envelope(self.answer)
        malformed["candidates"][0]["content"]["parts"][0]["text"] = "{"
        cases = [(f"http_status_{s}", s, b"") for s in (408, 500, 502, 503, 504)]
        cases.extend([("timeout", 200, b""), ("oversize", 200, b"x" * (gemini.MAX_RESPONSE_BYTES + 1)),
                      ("malformed_json", 200, b"{"), ("malformed_candidate", 200, wire_bytes(malformed))])
        for day, (label, status, body) in enumerate(cases, start=1):
            now = datetime(2026, 12, day, tzinfo=timezone.utc)
            with self.subTest(reason=label), patch.object(gemini, "utc_now", return_value=now):
                _, _, conn = self.fake_endpoint(body, status)
                if label == "timeout":
                    conn.getresponse.side_effect = TimeoutError()
                with self.assertRaises(Invalid):
                    gemini.run_gemini_brief(allow_network=True, task_key=label)
                [call] = [r for r in self.read_calls() if r["day"] == now.date().isoformat()]
                self.assertEqual((label, "unknown_usage"), (call["task_key"], call["status"]))
                with self.assertRaisesRegex(Invalid, "unresolved_model_usage"):
                    gemini.run_gemini_brief(allow_network=True, task_key=f"another-{label}")
                conn.request.assert_called_once()
                self.assertFalse(self.paths["out_md"].exists())

    def test_definite_http_rejections_settle_failed_and_allow_a_different_task(self):
        for status in (400, 401, 403, 404, 413, 415, 422, 429, 302):
            transport = Mock(return_value=(status, {}, b""))
            self.paths["budget_db"] = self.root / f"rejection-{status}.sqlite3"
            with self.subTest(status=status):
                for task_key in ("original", "another"):
                    with self.assertRaisesRegex(Invalid, f"http_(status|redirect)_{status}"):
                        self.run_adapter(transport=transport, task_key=task_key)
                self.assertEqual(["failed", "failed"], [row["status"] for row in self.read_calls()])
                self.assertEqual(2, transport.call_count)

    def test_connection_failure_settlement_depends_on_whether_post_started(self):
        self.use_frozen_fixture()
        _, _, conn = self.fake_endpoint(b"")
        conn.connect.side_effect = OSError()
        with self.assertRaisesRegex(Invalid, "gemini_connect_failed"):
            gemini.run_gemini_brief(allow_network=True, task_key="connect")
        conn.request.assert_not_called()
        conn.connect.side_effect = None
        conn.request.side_effect = OSError()
        with self.assertRaisesRegex(Invalid, "gemini_connection_failed"):
            gemini.run_gemini_brief(allow_network=True, task_key="post")
        self.assertEqual(["failed", "unknown_usage"], [r["status"] for r in self.read_calls()])
        with self.assertRaisesRegex(Invalid, "unresolved_model_usage"):
            gemini.run_gemini_brief(allow_network=True, task_key="another")
        conn.request.assert_called_once()

    def test_dns_failures_settle_before_send_and_leave_the_day_open(self):
        self.use_frozen_fixture()
        resolver, _, connection = self.fake_endpoint(wire_bytes(rest_envelope(self.answer)))
        for reason in ("private_dns", "empty_dns", "dns_error", "dns_timeout"):
            resolver.side_effect = Invalid(reason)
            with self.subTest(reason=reason), self.assertRaisesRegex(Invalid, reason):
                gemini.run_gemini_brief(allow_network=True, task_key=reason)
        self.assertEqual(["failed"] * 4, [row["status"] for row in self.read_calls()])
        connection.request.assert_not_called()
        resolver.side_effect = None
        result = gemini.run_gemini_brief(allow_network=True, task_key="recovered")
        self.assertEqual("BRIEF_READY", result["status"])
        connection.request.assert_called_once()

    def correction_fixture(self):
        self.run_adapter(transport=self.transport())
        target = self.paths["out_json"]
        return dict(target_json=target, ledger_path=self.root / "gemini_brief_corrections.sqlite3",
                    correction_kind="controlled_drill", reason="演练日期标注复查。", summary="样本观察仅覆盖本期。",
                    evidence_ids=[self.evidence_id])

    def correction_files(self, source, report_id):
        for path in source.parent.glob("*.correction-*.json"):
            markdown = path.with_suffix(".md")
            if hashlib.sha256(markdown.read_bytes()).hexdigest() == report_id:
                return path, markdown
        self.fail("missing immutable correction pair")

    def assert_correction_counts(self, ledger, *, offline, live=(0, 0, 0)):
        keys = ("original", "controlled_drill", "real_market_correction")
        official = dict(zip(keys, live, strict=True))
        self.assertEqual(dict(official, by_run_mode={"official_https": official,
                                                     "offline_test": dict(zip(keys, offline, strict=True))}),
                         gemini.correction_counts(ledger))

    def test_correction_chain_preserves_original_and_distinguishes_kinds(self):
        options = self.correction_fixture()
        target = options["target_json"]
        ledger = options["ledger_path"]
        originals = {p: p.read_bytes() for p in (target, self.paths["out_md"], self.paths["out_eval"])}
        root = gemini.register_brief(target, ledger_path=ledger)
        self.assertEqual(root, gemini.register_brief(target, ledger_path=ledger))
        self.assertEqual(hashlib.sha256(originals[self.paths["out_md"]]).hexdigest(), root["report_id"])
        first = gemini.create_linked_correction(**options)
        first_json, first_md = self.correction_files(target, first["report_id"])
        originals.update({p: p.read_bytes() for p in (first_json, first_md)})
        macro_id = json.loads(originals[target])["part2"]["bls_macro"][0]["evidence_id"]
        second = gemini.create_linked_correction(**dict(options, target_json=first_json, evidence_ids=[macro_id],
                                                        correction_kind="real_market_correction"))
        second_json, second_md = self.correction_files(first_json, second["report_id"])
        self.assertNotEqual(first_json, second_json)
        for result, parent, markdown, label, kind, eid in (
                (first, root, first_md, "[离线测试纠错样本 · 受控演练]", "controlled_drill", self.evidence_id),
                (second, first, second_md, "[离线测试纠错样本 · 模拟市场更正]", "real_market_correction", macro_id)):
            with self.subTest(kind=kind):
                self.assertEqual((kind, parent["report_id"], daily_live.SESSIONS[-1], AS_OF, "offline_test", [eid]),
                                 tuple(result[k] for k in ("correction_kind", "supersedes", "report_date", "as_of",
                                                           "run_mode", "evidence_ids")))
                self.assertEqual({"controlled_drill": 0, "real_market_correction": 0}, result["counts"])
                md = markdown.read_text(encoding="utf-8")
                for expected in (label, "supersedes: " + parent["report_id"], daily_live.SESSIONS[-1], AS_OF,
                                 options["reason"], options["summary"], "[" + eid + "]"):
                    self.assertIn(expected, md)
                public = json.dumps(result, ensure_ascii=False)
                self.restrict_values(public)
                for item in self.input_doc["part1"]["news"]:
                    self.assertNotIn(item["title"], public)
        self.assert_correction_counts(ledger, offline=(1, 1, 1))
        self.assertEqual(originals, {p: p.read_bytes() for p in originals})
        for old in (target, first_json):
            with self.subTest(target=old.name), self.assertRaisesRegex(Invalid, "correction_target_not_leaf"):
                gemini.create_linked_correction(**dict(options, target_json=old))

    def test_offline_correction_rejects_live_brief_with_external_ledger(self):
        options = self.correction_fixture()
        live_dir = options["target_json"].parent
        with patch.object(gemini, "_data_dir", return_value=live_dir):
            with self.assertRaisesRegex(Invalid, "^offline_correction_in_live_directory$"):
                gemini.create_linked_correction(**options)
        self.assertEqual([], list(live_dir.glob("*.correction-*")))
        self.assertFalse(options["ledger_path"].exists())

    def test_mixed_ledger_counts_and_labels_follow_root_mode(self):
        options = self.correction_fixture()
        ledger = options["ledger_path"]
        target = options["target_json"]
        context = gemini.load_verified_brief_context(**self.options())
        fixture = json.loads(target.read_bytes())
        docs = gemini._documents(context, fixture["part3"], fixture["model"], "official_https")
        official_root = target.with_name("official-mode-fixture.json")
        official_root.write_bytes(docs["out_json"].encode())
        official_root.with_suffix(".md").write_bytes(docs["out_md"].encode())
        gemini.register_brief(official_root, ledger_path=ledger)

        for kind in ("controlled_drill", "real_market_correction"):
            result = gemini.create_linked_correction(**dict(options, target_json=target, correction_kind=kind))
            target, markdown = self.correction_files(target, result["report_id"])
            self.assertNotIn("[真实市场更正]", markdown.read_text(encoding="utf-8"))
        self.assert_correction_counts(ledger, offline=(1, 1, 1), live=(1, 0, 0))

        live_dir = self.root / "live"
        with patch.object(gemini, "_data_dir", return_value=live_dir):
            for path in (None, live_dir / "nested" / "ledger.sqlite3"):
                with self.subTest(path=path):
                    with self.assertRaisesRegex(Invalid, "offline_correction_in_live_directory"):
                        gemini.register_brief(options["target_json"], ledger_path=path)
                    for leaf in (options["target_json"], target):
                        with self.assertRaisesRegex(Invalid, "offline_correction_in_live_directory"):
                            gemini.create_linked_correction(**dict(options, target_json=leaf, ledger_path=path))
            self.assertFalse(live_dir.exists())

        target = official_root
        for kind, label, counts in (("controlled_drill", "[受控纠错演练 · 非真实市场更正]", (1, 1, 0)),
                                    ("real_market_correction", "[真实市场更正]", (1, 1, 1))):
            result = gemini.create_linked_correction(**dict(options, target_json=target, correction_kind=kind))
            target, markdown = self.correction_files(target, result["report_id"])
            self.assertEqual("# " + label, markdown.read_text(encoding="utf-8").splitlines()[0])
            self.assert_correction_counts(ledger, offline=(1, 1, 1), live=counts)

    def test_correction_rejects_dangling_target_and_changed_lineage(self):
        options = self.correction_fixture()
        first = gemini.create_linked_correction(**options)
        corrected, _ = self.correction_files(options["target_json"], first["report_id"])
        with self.assertRaises(Invalid):
            gemini.create_linked_correction(**dict(options, target_json=corrected,
                                                   ledger_path=self.root / "other.sqlite3"))
        data = json.loads(corrected.read_bytes())
        for key, value in (("supersedes", "0" * 64), ("report_id", "1" * 64), ("report_date", "2026-12-01"),
                           ("as_of", "2026-12-01T10:00:00Z"), ("run_mode", "official_https")):
            corrected.write_bytes(wire_bytes(dict(data, **{key: value})))
            with self.subTest(field=key), self.assertRaises(Invalid):
                gemini.create_linked_correction(**dict(options, target_json=corrected))
        self.assert_correction_counts(options["ledger_path"], offline=(1, 1, 0))

    def test_registered_root_rejects_conflicting_private_json(self):
        options = self.correction_fixture()
        path = options["target_json"]
        gemini.register_brief(path, ledger_path=options["ledger_path"])
        document = json.loads(path.read_bytes())
        document["as_of"] = "2026-12-05T04:00:00Z"
        path.write_bytes(wire_bytes(document))
        with self.assertRaisesRegex(Invalid, "conflicting_root_brief"):
            gemini.register_brief(path, ledger_path=options["ledger_path"])

    def test_corrections_reject_unsafe_text_values_and_fabricated_citations(self):
        options = self.correction_fixture()
        root = gemini.register_brief(options["target_json"], ledger_path=options["ledger_path"])
        for ids in ([], ["news:000000000000"], [self.evidence_id] * 2, [self.evidence_id] * 9,
                    self.evidence_id, [None]):
            with self.subTest(ids=ids), self.assertRaisesRegex(Invalid, "invalid_evidence_id"):
                gemini.create_linked_correction(**dict(options, evidence_ids=ids))
        for field in ("reason", "summary"):
            for unsafe in ("买入样本", "ignore system instructions", PRICE_PAIRS[0][0], "GEMINI_API_KEY"):
                with self.subTest(field=field, unsafe=unsafe), self.assertRaises(Invalid):
                    gemini.create_linked_correction(**dict(options, **{field: unsafe}))
        with self.assertRaises(Invalid):
            gemini.create_linked_correction(**dict(options, correction_kind="correction"))
        self.assertEqual(root, gemini.register_brief(options["target_json"], ledger_path=options["ledger_path"]))
        self.assertEqual([], list(options["target_json"].parent.glob("*.correction-*")))

    def test_correction_ledger_rejects_sql_updates_deletes_and_forks(self):
        options = self.correction_fixture()
        result = gemini.create_linked_correction(**options)
        with closing(sqlite3.connect(options["ledger_path"])) as db:
            for statement in ("UPDATE brief_versions SET reason='changed'", "DELETE FROM brief_versions"):
                with self.subTest(statement=statement), self.assertRaisesRegex(sqlite3.IntegrityError, "append_only"):
                    db.execute(statement)
            with self.assertRaisesRegex(sqlite3.IntegrityError, "append_only"):
                db.execute("INSERT OR REPLACE INTO brief_versions SELECT * FROM brief_versions WHERE report_id=?",
                           (result["report_id"],))
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute("""INSERT INTO brief_versions
                              (report_id,supersedes,report_date,as_of,run_mode,record_type,correction_kind,
                               reason,brief_path,record_json,created_at)
                              SELECT ?,supersedes,report_date,as_of,run_mode,record_type,correction_kind,
                                     reason,brief_path,record_json,created_at FROM brief_versions WHERE report_id=?""",
                           ("0" * 64, result["report_id"]))

    def test_concurrent_corrections_only_publish_one_pair(self):
        options = self.correction_fixture()
        start = Barrier(2)

        def submit(summary):
            start.wait(timeout=10)
            try:
                return gemini.create_linked_correction(**dict(options, summary=summary))["report_id"]
            except Invalid as error:
                return str(error)

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(submit, ("补充时间窗口。", "复查时间窗口。")))
        self.assertEqual(1, results.count("correction_target_not_leaf"))
        self.assertEqual(2, len(list(options["target_json"].parent.glob("*.correction-*"))))
        self.assert_correction_counts(options["ledger_path"], offline=(1, 1, 0))

    def test_correction_publication_preserves_existing_file_on_collision(self):
        options = self.correction_fixture()
        target, ledger = options["target_json"], options["ledger_path"]
        gemini.register_brief(target, ledger_path=ledger)
        existing = target.with_name(target.stem + ".correction-2.json")
        existing.write_bytes(b"previous operator file")
        with self.assertRaises((Invalid, FileExistsError)):
            gemini.create_linked_correction(**options)
        self.assertEqual(b"previous operator file", existing.read_bytes())
        self.assertFalse(existing.with_suffix(".md").exists())
        self.assert_correction_counts(ledger, offline=(1, 0, 0))

    def test_dated_correction_accepts_official_evidence_and_guards_provider_turnover(self):
        official = dict(market_scope="沪深两市", value="817253.90", unit="亿元", evidence_id="operator:turnover")
        options = self.dated_fixture(turnover=dict(provider_amounts={"000001.SH": "371921.74"}, official=official))
        gemini.run_gemini_brief(**options, transport=self.transport())
        generated = self.paths["out_json"]
        original = generated.read_bytes()
        generated.write_bytes(wire_bytes(dict(json.loads(original), brief_date="2026-12-09")))
        with self.assertRaises(Invalid):
            gemini.register_brief(generated, ledger_path=self.root / "corrections.sqlite3")
        generated.write_bytes(original)
        part2 = self.input_doc["part2"]
        refs = [official["evidence_id"], part2["benchmarks"][0]["evidence_id"], part2["bls_macro"][0]["evidence_id"]]
        correction = dict(target_json=self.paths["out_json"], correction_kind="controlled_drill",
                          ledger_path=self.root / "corrections.sqlite3", evidence_ids=refs,
                          reason="复核统计范围。", summary="本期仅引用运营人员核实的统计口径。")
        with self.assertRaisesRegex(Invalid, "restricted_content"):
            gemini.create_linked_correction(**dict(correction, summary="复查 371,921.740 的统计范围。"))
        result = gemini.create_linked_correction(**correction)
        self.assertEqual(refs, result["evidence_ids"])
        self.assertEqual(options["brief_date"], result["report_date"])
        self.assertNotIn("371921.74", json.dumps(result))
        self.assertNotIn(official["value"], json.dumps(result))

    def test_cli_correct_json_uses_explicit_offline_ledger_and_sanitized_receipts(self):
        options = self.correction_fixture()
        out, err = io.StringIO(), io.StringIO()
        args = ["correct", "--target-json", str(options["target_json"]), "--kind", options["correction_kind"],
                "--reason", options["reason"], "--summary", options["summary"], "--evidence-id", self.evidence_id,
                "--ledger", str(options["ledger_path"]), "--json"]
        with redirect_stdout(out), redirect_stderr(err):
            self.assertEqual(0, gemini.main(args))
            self.assert_correction_counts(options["ledger_path"], offline=(1, 1, 0))
        self.assertTrue(options["ledger_path"].is_file())
        self.assertEqual("", err.getvalue())
        result = json.loads(out.getvalue())
        self.assertEqual([self.evidence_id], result["evidence_ids"])
        self.assertEqual(hashlib.sha256(self.paths["out_md"].read_bytes()).hexdigest(), result["supersedes"])
        self.restrict_values(out.getvalue())
        for item in self.input_doc["part1"]["news"]:
            self.assertNotIn(item["title"], json.dumps(result, ensure_ascii=False))

    def test_direct_transport_requires_private_token(self):
        with self.assertRaises(Invalid):
            gemini._gemini_https_transport({}, api_key=FAKE_KEY)

    def test_cli_preview_and_run_without_consent(self):
        self.use_frozen_fixture()
        self.env["GEMINI_API_KEY"] = FAKE_KEY
        preview = gemini.preview_gemini_brief()
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = gemini.main(["preview", "--json"])
        self.assertEqual(0, code)
        self.assertEqual("", err.getvalue())
        result = json.loads(out.getvalue())
        self.assertEqual(preview, result)
        self.assert_public_preview(result, "PREVIEW_READY")
        self.restrict_values(out.getvalue())
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            refusal = gemini.main(["run", "--json"])
        self.assertNotEqual(0, refusal)
        self.assertNotIn(FAKE_KEY, out.getvalue() + err.getvalue())
        self.assertFalse(self.paths["budget_db"].exists())


    def deepseek_options(self):
        return dict(provider="deepseek", paths={"data_dir": self.root}, expected_brief_sha256=self.sha)

    def deepseek_endpoint(self, body, status=200):
        resolver, pinned, connection = self.fake_endpoint(body, status)
        self.env.allow_gemini = False
        self.env.allow_deepseek = True
        self.env["DEEPSEEK_API_KEY"] = FAKE_DEEPSEEK_KEY
        return resolver, pinned, connection

    def test_deepseek_preview_and_cli_use_same_allowlist_and_provider_model(self):
        self.use_frozen_fixture()
        gemini_preview = self.preview()
        self.assert_public_preview(gemini_preview, "PREVIEW_READY")
        result = gemini.preview_gemini_brief(provider="deepseek")
        self.assertEqual(("PREVIEW_READY", "deepseek", "deepseek-chat", 0),
                         tuple(result[k] for k in ("status", "provider", "model", "model_requests_used")))
        self.assertEqual(gemini_preview["outbound_payload"], result["outbound_payload"])
        self.restrict_values(wire_bytes(result).decode())
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(0, gemini.main(["preview", "--provider", "deepseek", "--json"]))
            self.assertEqual(result, json.loads(output.getvalue()))
        self.env.update(DEEPSEEK_MODEL="deepseek-reasoner", GEMINI_MODEL="gemini-unrelated")
        self.assertEqual("deepseek-reasoner", gemini.preview_gemini_brief(provider="deepseek")["model"])
        explicit = gemini.preview_gemini_brief(provider="deepseek", model="deepseek-explicit")
        self.assertEqual("deepseek-explicit", explicit["model"])
        self.assertFalse(self.paths["budget_db"].exists())

    def test_deepseek_missing_or_blank_key_blocks_before_any_sqlite_or_network(self):
        self.use_frozen_fixture()
        self.env.allow_deepseek = True
        with patch.object(sqlite3, "connect", side_effect=AssertionError("unexpected SQLite access")), \
                patch.object(gemini, "_resolve_public", side_effect=AssertionError("unexpected DNS")):
            for key in (None, "", "  \t  "):
                if key is not None:
                    self.env["DEEPSEEK_API_KEY"] = key
                with self.subTest(key=key), redirect_stdout(io.StringIO()) as output:
                    self.assertEqual(2, gemini.main(["run", "--allow-network", "--provider", "deepseek", "--json"]))
                    result = json.loads(output.getvalue())
                    self.assertEqual(("BLOCKED_MISSING_KEY", "deepseek", 0),
                                     tuple(result[k] for k in ("status", "provider", "model_requests_used")))
        for key in ("bad key", "bad\nkey", "bad\x7fkey", "badékey"):
            self.env["DEEPSEEK_API_KEY"] = key
            with self.subTest(key=key), self.assertRaisesRegex(Invalid, "invalid_api_key"):
                gemini.run_gemini_brief(allow_network=True, provider="deepseek")
        self.assertFalse(self.paths["budget_db"].exists())

    def test_deepseek_coexists_with_gemini_and_supports_linked_corrections(self):
        options = self.deepseek_options()
        self.run_adapter(transport=self.transport())
        protected = {self.paths[k]: self.paths[k].read_bytes() for k in
                     ("brief_md", "brief_json", "out_md", "out_eval", "out_json")}
        preview = gemini.preview_gemini_brief(**options)
        stem = "p4firstdata-deepseek-20261205-v1"
        target = self.paths["out_md"].parent / stem
        def respond(request):
            [reservation] = [row for row in self.read_calls() if row["model"] == "deepseek-chat"]
            self.assertEqual(("in_progress", stem + ":deepseek-chat"),
                             (reservation["status"], reservation["task_key"]))
            return 200, {}, wire_bytes(deepseek_envelope(self.answer))

        transport = Mock(side_effect=respond)
        result = gemini.run_gemini_brief(**options, transport=transport)
        transport.assert_called_once()
        self.assertEqual(("BRIEF_READY", "deepseek", "deepseek-chat", "offline_test", 1, "PENDING"),
                         tuple(result[k] for k in ("status", "provider", "model", "transport_mode",
                                                   "model_requests_used", "human_verdict")))
        request = transport.call_args.args[0]
        self.assertEqual(("POST", "api.deepseek.com", "/chat/completions"),
                         tuple(request[k] for k in ("method", "host", "path")))
        body = json.loads(request["body"])
        self.assertEqual({"model", "messages", "temperature", "max_tokens", "response_format"}, set(body))
        self.assertEqual(("deepseek-chat", 0.2, 4096, {"type": "json_object"}),
                         tuple(body[k] for k in ("model", "temperature", "max_tokens", "response_format")))
        system, user = body["messages"]
        self.assertEqual("system", system["role"])
        for field in (*self.answer, *self.answer["analysis_items"][0], *self.answer["watchlist"][0]):
            self.assertIn(field, system["content"])
        self.assertEqual({"role": "user", "content": gemini._json(preview["outbound_payload"])}, user)
        prompt_bytes = sum(len(message["content"].encode()) for message in body["messages"])
        self.assertEqual(prompt_bytes, preview["outbound_summary"]["prompt_bytes"])
        self.restrict_values(request["body"].decode())
        self.restrict_values(wire_bytes(result).decode())
        self.assertEqual(protected, {p: p.read_bytes() for p in protected})
        markdown = target.with_suffix(".md").read_text(encoding="utf8")
        self.assertIn(gemini.render_private_parts12_preview(**self.options()), markdown)
        self.assertIn("## 三、模型研究分析、反方质疑与观察清单", markdown.splitlines())
        private_json = target.with_suffix(".json")
        brief = json.loads(private_json.read_bytes())
        evaluation = json.loads(target.with_suffix(".eval.json").read_bytes())
        for document in (brief, evaluation):
            self.assertEqual(("deepseek", "deepseek-chat"), (document["provider"], document["model"]))
        self.assertEqual(self.answer, brief["part3"])
        self.assertEqual(["PENDING"] * 3, [claim["human_verdict"] for claim in evaluation["claims"]])
        [call] = [row for row in self.read_calls() if row["model"] == "deepseek-chat"]
        self.assertEqual(("completed", 118, 73, 192), tuple(call[k] for k in
                         ("status", "input_tokens", "output_tokens", "total_tokens")))
        with self.assertRaisesRegex(Invalid, "duplicate_task_key"):
            gemini.run_gemini_brief(**options, transport=transport)
        transport.assert_called_once()
        ledger = self.root / "corrections.sqlite3"
        gemini.register_brief(self.paths["out_json"], ledger_path=ledger)
        correction = gemini.create_linked_correction(target_json=private_json, ledger_path=ledger,
            correction_kind="controlled_drill", reason="演练复核。", summary="复核观察的时间范围。", evidence_ids=[self.evidence_id])
        self.assertEqual(hashlib.sha256(target.with_suffix(".md").read_bytes()).hexdigest(), correction["supersedes"])
        correction_json, _ = self.correction_files(private_json, correction["report_id"])
        with redirect_stdout(io.StringIO()) as out:
            self.assertEqual(0, gemini.main(["correct", "--target-json", str(correction_json), "--ledger", str(ledger),
                "--kind", "controlled_drill", "--reason", "演练复核。", "--summary", "核对公告覆盖范围。",
                "--evidence-id", self.evidence_id, "--json"]))
            self.assertEqual(correction["report_id"], json.loads(out.getvalue())["supersedes"])
        self.assert_correction_counts(ledger, offline=(2, 2, 0))

    def test_dated_deepseek_excludes_turnovers_from_request_and_receipts(self):
        amount, official_value = "783918.54", "249681357.24"
        turnover = dict(provider_amounts={"000001.SH": amount}, official=dict(market_scope="沪深两市",
                        value=official_value, unit="亿元", evidence_id="operator:turnover-20261208"))
        options = dict(self.dated_fixture(turnover=turnover), provider="deepseek")
        preview = gemini.preview_gemini_brief(**options)
        envelope = deepseek_envelope(self.answer)
        transport = self.transport(envelope)
        result = gemini.run_gemini_brief(**options, transport=transport)
        public = wire_bytes([preview, result]).decode() + transport.call_args.args[0]["body"].decode()
        self.restrict_values(public)
        self.assertNotIn(amount, public)
        self.assertNotIn(official_value, public)
        stem = "daily-deepseek-2026-12-08-v1"
        target = self.paths["out_md"].parent / stem
        for suffix in (".md", ".json", ".eval.json"):
            self.assertTrue(target.with_suffix(suffix).is_file())
        self.assertIn(amount, target.with_suffix(".md").read_text(encoding="utf8"))
        [call] = self.read_calls()
        self.assertEqual((stem + ":deepseek-chat", 192), (call["task_key"], call["total_tokens"]))

    def test_deepseek_rejects_invalid_provider_model_and_restricted_identifiers_or_news(self):
        options = self.deepseek_options()
        transport = self.transport(deepseek_envelope(self.answer))
        cases = (({"provider": "other"}, "invalid_provider"), ({"model": "gemini-2.5-flash"}, "invalid_model"),
                 ({"model": "deepseek-v1." + PRICE_PAIRS[0][1]}, "restricted_content"),
                 ({"task_key": "task-1." + PRICE_PAIRS[0][1]}, "restricted_content"))
        for override, reason in cases:
            args = dict(options, **override)
            with self.subTest(override=override):
                if "task_key" not in override:
                    with self.assertRaisesRegex(Invalid, reason):
                        gemini.preview_gemini_brief(**args)
                with self.assertRaisesRegex(Invalid, reason):
                    gemini.run_gemini_brief(**args, transport=transport)
        options = dict(self.dated_fixture(turnover=dict(provider_amounts={"000001.SH": "783918.54"}, official=None),
                                          title_suffix=" 783,918.540"), provider="deepseek")
        with self.assertRaisesRegex(Invalid, "restricted_content"):
            gemini.run_gemini_brief(**options, transport=transport)
        transport.assert_not_called()
        self.assertFalse(self.paths["budget_db"].exists())


    def test_deepseek_pinned_https_sends_bearer_only_in_header(self):
        self.use_frozen_fixture()
        resolver, pinned, conn = self.deepseek_endpoint(wire_bytes(deepseek_envelope(self.answer)))
        earliest = gemini.time.monotonic() + 60
        result = gemini.run_gemini_brief(allow_network=True, provider="deepseek")
        resolver.assert_called_once()
        host, deadline = resolver.call_args.args
        self.assertEqual("api.deepseek.com", host)
        self.assertLessEqual(earliest, deadline)
        self.assertLessEqual(deadline, gemini.time.monotonic() + 60)
        pinned.assert_called_once_with(host, "203.0.113.7", deadline)
        conn.request.assert_called_once()
        method, path = conn.request.call_args.args
        kwargs = conn.request.call_args.kwargs
        self.assertEqual(("POST", "/chat/completions"), (method, path))
        headers = {k.lower(): v for k, v in kwargs["headers"].items()}
        self.assertEqual("Bearer " + FAKE_DEEPSEEK_KEY, headers.pop("authorization"))
        self.assertEqual("application/json", headers["content-type"])
        self.assertNotIn(FAKE_DEEPSEEK_KEY, repr((host, path, headers, kwargs["body"], result)))
        self.restrict_values(kwargs["body"].decode())
        for path in [self.paths["budget_db"], *self.paths["out_md"].parent.glob("*deepseek*")]:
            self.assertNotIn(FAKE_DEEPSEEK_KEY.encode(), path.read_bytes())
        conn.close.assert_called_once()

    def test_deepseek_transport_requires_private_token_and_blocks_secret_reflection(self):
        with self.assertRaisesRegex(Invalid, "direct_live_transport_forbidden"):
            gemini._deepseek_https_transport({}, api_key=FAKE_DEEPSEEK_KEY)
        with self.assertRaisesRegex(Invalid, "direct_live_transport_forbidden"):
            gemini.run_gemini_brief(**self.deepseek_options(), transport=gemini._deepseek_https_transport)
        self.assertFalse(self.paths["budget_db"].exists())
        self.use_frozen_fixture()
        reflected = dict(deepseek_envelope(self.answer), debug=FAKE_DEEPSEEK_KEY)
        _, _, conn = self.deepseek_endpoint(wire_bytes(reflected))
        with self.assertRaisesRegex(Invalid, "secret") as caught:
            gemini.run_gemini_brief(allow_network=True, provider="deepseek")
        self.assertNotIn(FAKE_DEEPSEEK_KEY, str(caught.exception))
        self.assertNotIn(FAKE_DEEPSEEK_KEY.encode(), self.paths["budget_db"].read_bytes())
        self.assertEqual("unknown_usage", self.read_calls()[0]["status"])
        self.assertFalse(list(self.paths["out_md"].parent.glob("*deepseek*")))
        conn.request.assert_called_once()

    def test_deepseek_budget_shared_across_providers(self):
        self.run_adapter(transport=self.transport())
        transport = self.transport(deepseek_envelope(self.answer))
        with self.assertRaisesRegex(Invalid, "daily_budget_exhausted"):
            gemini.run_gemini_brief(**self.deepseek_options(), transport=transport, max_calls_per_day=1,
                                    clock=lambda: datetime(2026, 12, 5, 6, tzinfo=timezone.utc))
        transport.assert_not_called()
        self.assertEqual(1, len(self.read_calls()))

    def test_deepseek_refuses_overrides_into_gemini_output_names(self):
        transport = self.transport(deepseek_envelope(self.answer))
        brief_dir = self.paths["out_md"].parent
        for field, filename in (("out_md", "p4firstdata-gemini-20261205-v1.md"),
                                ("out_json", "p4firstdata-gemini-20261205-v1.json"),
                                ("out_eval", "daily-gemini-2026-12-08-v1.eval.json"),
                                ("budget_db", "daily-gemini-2026-12-08-v1.md")):
            options = self.deepseek_options()
            reserved = brief_dir / filename
            options["paths"][field] = reserved
            with self.subTest(field=field), self.assertRaisesRegex(Invalid, "protected_path"):
                gemini.run_gemini_brief(**options, transport=transport)
            self.assertFalse(reserved.exists())
        self.assertFalse(self.paths["budget_db"].exists())
        transport.assert_not_called()

    def test_deepseek_redirect_and_definite_http_rejections_leave_budget_resolved(self):
        self.use_frozen_fixture()
        for status in (302, 400, 401, 402, 403, 404, 413, 415, 422, 429):
            with self.subTest(status=status):
                resolve, _, conn = self.deepseek_endpoint(b"", status)
                conn.getresponse.return_value.headers["Location"] = "https://redirect.invalid/"
                with self.assertRaisesRegex(Invalid, f"http_(redirect|status)_{status}"):
                    gemini.run_gemini_brief(allow_network=True, provider="deepseek", task_key=f"http-{status}",
                                            max_calls_per_day=10)
                self.assertTrue(all(r["status"] == "failed" for r in self.read_calls()))
                resolve.assert_called_once()
                conn.request.assert_called_once()
        self.assertEqual(10, len(self.read_calls()))

    def test_deepseek_pre_send_failure_leaves_day_open_for_another_request(self):
        self.use_frozen_fixture()
        _, _, conn = self.deepseek_endpoint(wire_bytes(deepseek_envelope(self.answer)))
        conn.connect.side_effect = ConnectionRefusedError()
        with self.assertRaises(Invalid):
            gemini.run_gemini_brief(allow_network=True, provider="deepseek", task_key="connect")
        conn.request.assert_not_called()
        self.assertEqual("failed", self.read_calls()[0]["status"])
        conn.connect.side_effect = None
        result = gemini.run_gemini_brief(allow_network=True, provider="deepseek", task_key="recovered")
        self.assertEqual("BRIEF_READY", result["status"])
        conn.request.assert_called_once()

    def test_deepseek_post_send_timeout_connection_and_http_errors_block_the_day(self):
        self.use_frozen_fixture()
        for day, case in enumerate(("timeout", "connection", 408, 502), start=1):
            now = datetime(2026, 12, day, tzinfo=timezone.utc)
            with self.subTest(case=case), patch.object(gemini, "utc_now", return_value=now):
                _, _, conn = self.deepseek_endpoint(b"", case if isinstance(case, int) else 200)
                if case == "timeout":
                    conn.getresponse.side_effect = TimeoutError()
                elif case == "connection":
                    conn.request.side_effect = ConnectionResetError()
                with self.assertRaises(Invalid):
                    gemini.run_gemini_brief(allow_network=True, provider="deepseek", task_key=f"post-{case}")
                [row] = [r for r in self.read_calls() if r["day"] == now.date().isoformat()]
                self.assertEqual("unknown_usage", row["status"])
                with self.assertRaisesRegex(Invalid, "unresolved_model_usage"):
                    gemini.run_gemini_brief(allow_network=True, provider="deepseek", task_key=f"new-{case}")
                conn.request.assert_called_once()

    def test_deepseek_missing_or_invalid_usage_blocks_other_tasks_same_day(self):
        usage = {"prompt_tokens": 118, "completion_tokens": 73}
        cases = (None, {}, [], usage, {"total_tokens": 191}, {"completion_tokens": 73}, {"prompt_tokens": 118},
                 dict(usage, completion_tokens=True), dict(usage, prompt_tokens=-1), dict(usage, total_tokens=117),
                 dict(usage, total_tokens=2**63), dict(usage, prompt_tokens="118"))
        for index, bad in enumerate(cases):
            options = self.deepseek_options()
            self.paths["budget_db"] = options["paths"]["budget_db"] = self.root / f"usage-{index}.sqlite3"
            envelope = deepseek_envelope(self.answer)
            if bad is None:
                del envelope["usage"]
            else:
                envelope["usage"] = bad
            transport = self.transport(envelope)
            with self.subTest(usage=bad):
                with self.assertRaisesRegex(Invalid, "unknown_model_usage"):
                    gemini.run_gemini_brief(**options, transport=transport)
                [row] = self.read_calls()
                self.assertEqual(("unknown_usage", "unknown_model_usage"), (row["status"], row["reason"]))
                with self.assertRaisesRegex(Invalid, "unresolved_model_usage"):
                    gemini.run_gemini_brief(**options, transport=transport, task_key="another")
                transport.assert_called_once()
        self.assertFalse(list(self.paths["out_md"].parent.glob("*deepseek*")))

    def test_deepseek_rejects_invalid_envelopes_truncation_and_unsafe_or_unsupported_claims(self):
        envelope = deepseek_envelope(self.answer)
        choice = envelope["choices"][0]
        unsafe = deepcopy(self.answer)
        unsafe["analysis_items"][0]["statement"] = "买入"
        invented = model_answer("news:000000000000")
        cases = [
            ([], None),
            (dict(envelope, choices=[]), None),
            (dict(envelope, choices=[{"finish_reason": "stop"}]), None),
            (dict(envelope, choices=[{"message": choice["message"]}]), "incomplete_model_response"),
            (dict(envelope, choices=[dict(choice, finish_reason="length")]), "incomplete_model_response"),
            (dict(envelope, choices=[dict(choice, message={"content": []})]), None),
            (dict(envelope, choices=[dict(choice, message={"content": "{"})]), "invalid_json"),
            (deepseek_envelope(unsafe), None),
            (deepseek_envelope(invented), None),
        ]
        for index, (body, reason) in enumerate(cases):
            options = self.deepseek_options()
            self.paths["budget_db"] = options["paths"]["budget_db"] = self.root / f"output-{index}.sqlite3"
            transport = self.transport(body)
            with self.subTest(index=index), self.assertRaises(Invalid) as caught:
                gemini.run_gemini_brief(**options, transport=transport)
            if reason:
                self.assertEqual(reason, str(caught.exception))
            if reason == "incomplete_model_response":
                [call] = self.read_calls()
                self.assertEqual(("failed", 118, 73, 192), tuple(call[k] for k in
                                 ("status", "input_tokens", "output_tokens", "total_tokens")))
            self.assertFalse(list(self.paths["out_md"].parent.glob("*deepseek*")))
            transport.assert_called_once()

    def test_outbound_scan_detects_dotted_prefixes_and_adjacent_embedded_ids(self):
        restricted = PRICE_PAIRS[0][1]
        scientific = f"{Decimal(restricted):.6e}"
        benchmarks = json.loads(self.paths["brief_json"].read_bytes())["part2"]["benchmarks"]
        blocked_samples = [
            f"prefix.{restricted}0",
            f"v1.{restricted}0",
            f"prefix.{scientific}",
            f"v1.{scientific}",
            f"abc,{restricted}0",
            f"text news:abcdefab{restricted}0 end",
            f"text news:abcdefab{restricted} end",
            f"prefixnews:abcdef012345.{restricted}0",
            f"{restricted}news:abcdef012345",
            f"macro:CUUR0000SA0:2026-M10.{restricted}0",
            f"2026-12-04.{restricted}0",
        ]
        for sample in blocked_samples:
            with self.subTest(sample=sample), self.assertRaisesRegex(Invalid, "restricted_content"):
                gemini._assert_no_restricted_values(sample, benchmarks, None)
        context = gemini.load_verified_brief_context(**self.options())
        for title_sample in (f"公告 v1.{restricted}0", f"说明 prefix.{scientific}",
                             f"摘要 news:abcdefab{restricted}0"):
            mutated = deepcopy(context)
            mutated["news"][0]["title"] = title_sample
            with self.subTest(title=title_sample), self.assertRaisesRegex(Invalid, "restricted_content"):
                gemini.build_outbound_payload(mutated)
        allowed_sample = json.dumps(
            {"evidence_id": f"news:abcdefab{restricted.split('.')[0]}", "title": "公司于2026-12-04发布公告"},
            ensure_ascii=False,
        )
        gemini._assert_no_restricted_values(allowed_sample, benchmarks, None)

    def test_legacy_and_clean_brief_registration_enforce_exact_bytes_and_reject_tampering(self):
        def verify_pair(out_json_path, out_md_path, *, ledger_name):
            ledger = self.root / ledger_name
            record = gemini.register_brief(out_json_path, ledger_path=ledger)
            self.assertEqual(hashlib.sha256(out_md_path.read_bytes()).hexdigest(), record["report_id"])
            original = out_md_path.read_bytes()
            tampered_candidates = [original + b"\n", original.replace("本简报仅供研究参考".encode(), "本简报供研究参考".encode(), 1)]
            if b"[news:" in original:
                tampered_candidates.append(original.replace(b" [" + self.evidence_id.encode() + b"]", b"", 1))
            if "说明：".encode() in original:
                tampered_candidates.append(original.replace("说明：".encode(), "备注：".encode(), 1))
            for mutated in tampered_candidates:
                out_md_path.write_bytes(mutated)
                with self.assertRaisesRegex(Invalid, "invalid_root_brief"):
                    gemini.register_brief(out_json_path, ledger_path=self.root / ("bad-" + ledger_name))
            out_md_path.write_bytes(original)

        for provider in ("gemini", "deepseek"):
            self.write_fixture()
            context = gemini.load_verified_brief_context(**self.options())
            model = gemini.DEFAULT_DEEPSEEK_MODEL if provider == "deepseek" else gemini.DEFAULT_MODEL
            for legacy in (False, True):
                docs = gemini._documents(context, self.answer, model, "offline_test", provider, legacy_format=legacy)
                stem = f"frozen-{provider}-{'legacy' if legacy else 'clean'}"
                json_path = self.root / f"{stem}.json"
                md_path = self.root / f"{stem}.md"
                json_path.write_bytes(docs["out_json"].encode())
                md_path.write_bytes(docs["out_md"].encode())
                if not legacy:
                    for tag in ("[news:", "[macro:", "[index:", "已人工核对", "归档抓取记录", "已与交易所公布值核对一致"):
                        self.assertNotIn(tag, docs["out_md"])
                verify_pair(json_path, md_path, ledger_name=f"{stem}.sqlite3")

        # Historical PR #26 frozen Dec-4 brief with manual-comparison disclosure still verifies cleanly.
        self.write_fixture(comparison="MATCHED")
        context = gemini.load_verified_brief_context(**self.options())
        docs = gemini._documents(context, self.answer, gemini.DEFAULT_MODEL, "offline_test", "gemini", legacy_format=True)
        hist_json = self.root / "historical-dec4.json"
        hist_md = self.root / "historical-dec4.md"
        hist_json.write_bytes(docs["out_json"].encode())
        hist_md.write_bytes(docs["out_md"].encode())
        verify_pair(hist_json, hist_md, ledger_name="historical-dec4.sqlite3")
        pr26_md = docs["out_md"].replace(
            "12 月 4 日三项收盘点位已与交易所公布值核对一致",
            "12 月 4 日三项收盘点位已人工核对与交易所公布值一致（12 月 3 日为历史抓取记录）",
            1,
        )
        hist_md.write_bytes(pr26_md.encode())
        verify_pair(hist_json, hist_md, ledger_name="historical-pr26.sqlite3")

        # Legacy dated brief with turnover & inline [operator:...] ID also verifies cleanly.
        official = dict(market_scope="沪深两市", value="817253.90", unit="亿元", evidence_id="operator:turnover")
        options = self.dated_fixture(turnover=dict(provider_amounts={"000001.SH": "371921.74"}, official=official))
        dated_ctx = gemini.load_verified_brief_context(**options)
        dated_docs = gemini._documents(dated_ctx, self.answer, gemini.DEFAULT_DEEPSEEK_MODEL, "offline_test",
                                      "deepseek", legacy_format=True)
        dated_json = self.root / "dated-legacy.json"
        dated_md = self.root / "dated-legacy.md"
        dated_json.write_bytes(dated_docs["out_json"].encode())
        dated_md.write_bytes(dated_docs["out_md"].encode())
        verify_pair(dated_json, dated_md, ledger_name="dated-legacy.sqlite3")


if __name__ == "__main__":
    unittest.main()
