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
USAGE = {"promptTokenCount": 159, "candidatesTokenCount": 82, "totalTokenCount": 241}
LABELS = (
    "美国城市全体消费者物价指数（CPI-U，全项目，未季调，1982–84=100）",
    "美国非农就业总人数（季调，千人）",
)
DISCLOSURE = ("说明：12 月 4 日三项收盘点位已人工核对与交易所公布值一致（12 月 3 日为历史抓取记录）；"
              "本期缺成交额、行业及成分股贡献与资金流（资金流为 null，未接入，绝不填 0）。")


class IsolatedEnv(dict):
    """Real environ is never enumerated. Credential reads are opt-in and always synthetic."""

    allow_gemini = False

    def _check(self, key):
        if key == "DATA369_API_KEY" or (key == "GEMINI_API_KEY" and not self.allow_gemini):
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

    def write_fixture(self, extra_disclosures=0, *, include_sec=False):
        bars = []
        for symbol, closes in zip(indices.REQUIRED_SYMBOLS, PRICE_PAIRS, strict=True):
            archive_sha = hashlib.sha256(f"{symbol} {' '.join(closes)}".encode()).hexdigest()
            for date, close in zip(daily_live.SESSIONS, closes, strict=True):
                bars.append(indices.IndexDailyBar(symbol, indices.SYMBOLS[symbol], MARKETS[symbol][0], date,
                                                  Decimal(close), AS_OF, AS_OF, RUN_MODE, archive_sha))
        with indices.IndexBarStore(self.paths["indices_db"]) as writer:
            writer.put_bars(bars)
        assessment = daily_live._assess_market({s: {"status": "obtained"} for s in indices.REQUIRED_SYMBOLS},
                                               self.paths["indices_db"], AS_OF)
        core = []
        sources = ["cninfo_disclosure", "hkex_news", "fed_press"]
        if include_sec:
            sources.append("sec_edgar")
        for source in sources:
            info = news.SOURCE_REGISTRY[source]
            count = 1 + extra_disclosures if source == "cninfo_disclosure" else 1
            for i in range(count):
                title = f"合成公告 [{source}] 样本 {i}"
                published = PUBLISHED if i == 0 else f"2026-12-04T09:{i:02d}:00Z"
                path = f"sample{i}.pdf" if source == "cninfo_disclosure" else f"sample{i}.htm"
                core.append(news.SourcedNewsItem(source, info["category"], "A", info["prefixes"][0] + path,
                                                 title, published, AS_OF, RUN_MODE, SYNTHETIC_HASH))
        nvidia = [dict(source_id="nvidia_ir", category="us_tech", tier="A", title="合成科技月报",
                       item_url="https://blogs.nvidia.com/blog/authored-fixture", published_at=PUBLISHED,
                       retrieved_at=AS_OF, payload_sha256=SYNTHETIC_HASH)]
        with news.MultiSourceNewsStore(self.paths["news_db"]) as writer:
            writer.put_items(core)
            daily_live._save_private(writer.db, "nvidia_ir", nvidia)
            daily_live._save_private(writer.db, "bls_macro", self.macro)
        assessed_news = news.evaluate_multi_source_news(AS_OF, items=core, required_sources=sources,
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
                       "provider archive close, not compared against official exchange publisher"):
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
                     "事实", "分析", "假设", "反方", "失效", "观察清单", "[" + self.evidence_id + "]"):
            self.assertIn(text, md)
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


if __name__ == "__main__":
    unittest.main()
