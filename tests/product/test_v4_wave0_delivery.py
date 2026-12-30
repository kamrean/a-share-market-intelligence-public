"""Comprehensive offline tests for V4 Wave 0-Part 2 (W0-D review/brief/guard, W0-F blind benchmark & full N01-N10 matrix)."""

from __future__ import annotations

from contextlib import redirect_stdout
import hashlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from market_intelligence import (
    v4_blind,
    v4_brief,
    v4_brief_guard,
    v4_daily,
    v4_ledger,
    v4_review,
    v4_snapshot,
)
from market_intelligence.models import Invalid
from market_intelligence.v2_contracts import load_v2_taxonomy
from market_intelligence.v3_calendar import build_builtin_v3_calendar
from market_intelligence.v3_event_store import V3EventStore
from market_intelligence.v3_market_store import V3MarketStore
from tests.product.test_v4_wave0_core import _ingest_market_day, _make_event_candidate


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _make_deepseek_envelope(content_obj: dict, *, prompt_tokens: int = 1200, completion_tokens: int = 400, finish_reason: str = "stop") -> bytes:
    env = {
        "id": "chatcmpl-v4-test",
        "choices": [
            {
                "index": 0,
                "finish_reason": finish_reason,
                "message": {
                    "role": "assistant",
                    "content": json.dumps(content_obj, ensure_ascii=False),
                },
            }
        ],
        "usage": {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": prompt_tokens + completion_tokens,
        },
    }
    return json.dumps(env, ensure_ascii=False).encode("utf-8")


class V4Wave0DeliveryTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="v4_w0p2_test_")
        self.root = Path(self._tmp.name)
        self.v3_dir = self.root / "v3_ro"
        self.v4_dir = self.root / "v4_work"
        self.v3_dir.mkdir(parents=True, exist_ok=True)
        self.tax = load_v2_taxonomy()
        self.cal = build_builtin_v3_calendar()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _seed_v3_market_and_events(
        self,
        *,
        trade_date: str = "2026-12-23",
        elec_pct: str = "3.20",
        bench_pct: str = "0.50",
        event_title: str = "[688012 中微] 关于签署重大半导体采购合同的公告",
        event_pub: str = "2026-12-23T06:00:00Z",
        event_rec: str = "2026-12-23T06:05:00Z",
        event_license: str = "cninfo_public_disclosure",
        event_date: str = "2026-12-23",
        has_occ: bool = True,
        extra_events: list[dict] | None = None,
    ) -> None:
        with V3MarketStore(self.v3_dir / "v3_market.sqlite3", taxonomy=self.tax) as ms:
            _ingest_market_day(
                ms,
                trade_date=trade_date,
                received_at=f"{trade_date}T08:00:00Z",
                run_id=f"seed_{trade_date}",
                bench_pct=bench_pct,
                sector_overrides={"SW_ELECTRONICS": {"pct_change": elec_pct}},
                origin_kind="live_capture",
                record_kind="formal",
            )
        cands = [
            _make_event_candidate(
                source_id="cninfo_disclosure",
                source_tier="tier_a_official",
                source_license=event_license,
                locator=f"https://example.invalid/cninfo/{trade_date}_1",
                title=event_title,
                summary="重大半导体设备采购合同签署",
                published_at=event_pub,
                received_at=event_rec,
                run_id=f"ev_seed_{trade_date}",
                event_date=event_date,
                impact_sectors=["SW_ELECTRONICS"],
                has_occurrence_cue=has_occ,
                record_kind="formal",
            )
        ]
        if extra_events:
            cands.extend(extra_events)
        with V3EventStore(self.v3_dir / "v3_events.sqlite3", taxonomy=self.tax) as es:
            es.ingest_normalized_events(cands)

    # 1. Dynamic 0/1/2 orchestration, budget enforcement (<=2 POST, failed attempts count, unknown_usage fuse, shadow 0-POST)
    def test_w0d_dynamic_0_1_2_orchestration_budget_fuse_and_degradation(self):
        # Quiet day: small move (R1=0.2%), no catalyst, no radar, no anomaly -> 0 POST even when allow_llm=True!
        with V3MarketStore(self.v3_dir / "v3_market.sqlite3", taxonomy=self.tax) as ms:
            _ingest_market_day(
                ms,
                trade_date="2026-12-23",
                received_at="2026-12-23T08:00:00Z",
                run_id="quiet_day",
                bench_pct="0.50",
                sector_overrides={"SW_ELECTRONICS": {"pct_change": "0.70"}},
                origin_kind="live_capture",
                record_kind="formal",
            )
        quiet_replay = v4_daily.replay_v4_day(
            trade_date="2026-12-23",
            as_of_utc="2026-12-23T09:00:00Z",
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            record_kind="formal",
            persist=False,
        )
        # Clear delta count to simulate zero-delta quiet day (prior snapshot identical)
        quiet_snap = dict(quiet_replay["snapshot"])
        quiet_snap["deltas"] = []
        called_count = 0

        def _should_not_be_called(_req):
            nonlocal called_count
            called_count += 1
            return 200, {}, b"{}"

        res_0 = v4_review.run_v4_dynamic_review(
            quiet_snap,
            run_id="run_quiet_0",
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            allow_llm=True,
            transport=_should_not_be_called,
            clock=lambda: "2026-12-23T09:05:00Z",
        )
        self.assertEqual(res_0["llm_posts_used"], 0)
        self.assertEqual(called_count, 0)
        self.assertEqual(res_0["review_mode"], "zero_post_quiet_day_deterministic")

        # Shadow defaults to 0 POST even on high-risk day!
        self._seed_v3_market_and_events(trade_date="2026-12-24", elec_pct="3.50", bench_pct="0.50", event_date="2026-12-24", event_pub="2026-12-24T06:00:00Z", event_rec="2026-12-24T06:05:00Z")
        shadow_replay = v4_daily.replay_v4_day(
            trade_date="2026-12-24",
            as_of_utc="2026-12-24T09:00:00Z",
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            record_kind="shadow",
            input_record_kind="formal",
            persist=False,
        )
        res_shadow = v4_review.run_v4_dynamic_review(
            shadow_replay["snapshot"],
            run_id="run_shadow_0",
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            allow_llm=True,
            transport=_should_not_be_called,
            clock=lambda: "2026-12-24T09:05:00Z",
        )
        self.assertEqual(res_shadow["llm_posts_used"], 0)
        self.assertEqual(res_shadow["review_mode"], "zero_post_shadow_deterministic")

        # High-risk formal day (|R1|=3.0% >= 2%): forces 2-POST Analyst + Independent Reviewer!
        # Also verify Reviewer gets ZERO analyst reasoning chain, and DOWNGRADE / DROP are enforced (cannot upgrade!).
        high_replay = v4_daily.replay_v4_day(
            trade_date="2026-12-24",
            as_of_utc="2026-12-24T09:00:00Z",
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            record_kind="formal",
            persist=False,
        )
        high_snap = high_replay["snapshot"]
        mkt_ref = high_snap["market_analysis"]["market_evidence_ref"]
        ev_refs = [r for r in high_snap["evidence_registry"] if r.startswith("ev:")]
        self.assertTrue(ev_refs)
        seen_payloads: list[dict] = []

        def _dual_mock_transport(req: dict):
            body = json.loads(req["body"].decode("utf-8"))
            user_obj = json.loads(body["messages"][1]["content"])
            seen_payloads.append(user_obj)
            if len(seen_payloads) == 1:
                # Call 1 Analyst
                return 200, {}, _make_deepseek_envelope(
                    {
                        "summary_bullets": [
                            "电子方向单日相对基准明显走强，呈现结构领涨特征。",
                            "盘前半导体重大采购披露提供阶段性催化，但持续性待验证。",
                            "明日重点观察行业广度是否向其他科技方向扩散。",
                        ],
                        "claims": [
                            {
                                "kind": "attribution",
                                "subject_id": "SW_ELECTRONICS",
                                "time_window": "pre_close",
                                "statement": "盘前重大半导体设备采购公告推动电子板块日内相对走强。",
                                "evidence_refs": [mkt_ref, ev_refs[0]],
                                "grade": "strong_evidence",
                                "invalidation": "若后续五个交易日相对超额回吐至零以下则本归因失效。",
                            },
                            {
                                "kind": "scenario",
                                "subject_id": "SW_ELECTRONICS",
                                "time_window": "future",
                                "statement": "若订单节奏持续验证，板块相对强势可能延续。",
                                "evidence_refs": [ev_refs[0]],
                                "grade": "verifiable_hypothesis",
                                "invalidation": "若合同延期或取消则推演失效。",
                            },
                        ],
                        "catalyst_notes": [],
                        "high_risk_flag": True,
                    }
                )
            # Call 2 Reviewer: verify N<15 hit-rate guardrail & zero analyst commentary leaked!
            self.assertEqual(user_obj["mature_hit_rates"]["SW_ELECTRONICS"], "insufficient_sample(8)")
            self.assertNotIn("summary_bullets", user_obj)
            cids = [c["claim_id"] for c in user_obj["claims_to_review"]]
            return 200, {}, _make_deepseek_envelope(
                {
                    "verdicts": [
                        {
                            "claim_id": cids[0],
                            "verdict": "DOWNGRADE",
                            "counterargument": "单日异动亦可能受短线资金交易驱动，单一公告证据不足以确立强因果。",
                            "reason": "按反方核查将强证据降级为合理推测。",
                        },
                        {
                            "claim_id": cids[1],
                            "verdict": "DROP",
                            "counterargument": "缺乏订单交付排期量化数据。",
                            "reason": "证据覆盖不足，删除该推演命题。",
                        },
                    ]
                }
            )

        res_2 = v4_review.run_v4_dynamic_review(
            high_snap,
            run_id="run_dual_2",
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            allow_llm=True,
            transport=_dual_mock_transport,
            mature_hit_rates={"SW_ELECTRONICS": {"sample_count": 8, "hit_rate": 0.75}},
            clock=lambda: "2026-12-24T09:10:00Z",
        )
        self.assertEqual(res_2["llm_posts_used"], 2)
        self.assertTrue(res_2["dual_review_completed"])
        self.assertFalse(res_2["degraded"])
        self.assertEqual(len(res_2["dropped_claims"]), 1)
        downgraded_c = next(c for c in res_2["approved_claims"] if c.get("review_verdict") == "DOWNGRADE")
        self.assertEqual(downgraded_c["grade"], "reasonable_inference")

        # Budget splitting / failed-attempt / unknown_usage fuse test:
        # Call 1 succeeds, Call 2 throws transport error -> posts_used=2 counted AND unknown_usage fuse trips for the day!
        call_idx = 0

        def _fail_reviewer_transport(req: dict):
            nonlocal call_idx
            call_idx += 1
            if call_idx == 1:
                return 200, {}, _make_deepseek_envelope(
                    {
                        "summary_bullets": ["一句话测试。"],
                        "claims": [
                            {
                                "kind": "attribution",
                                "subject_id": "SW_ELECTRONICS",
                                "time_window": "pre_close",
                                "statement": "盘前公告解释异动。",
                                "evidence_refs": [mkt_ref, ev_refs[0]],
                                "grade": "strong_evidence",
                                "invalidation": "超额回吐失效。",
                            }
                        ],
                        "catalyst_notes": [],
                        "high_risk_flag": True,
                    }
                )
            raise RuntimeError("simulated_socket_timeout")

        res_deg = v4_review.run_v4_dynamic_review(
            high_snap,
            run_id="run_fail_rev",
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            allow_llm=True,
            max_calls_per_day=6,
            transport=_fail_reviewer_transport,
            clock=lambda: "2026-12-24T09:15:00Z",
        )
        self.assertEqual(res_deg["llm_posts_used"], 2)
        self.assertTrue(res_deg["degraded"])
        self.assertFalse(res_deg["dual_review_completed"])
        self.assertEqual(res_deg["summary_bullets"], [])
        self.assertTrue(res_deg["budget_summary"]["unknown_usage_tripped"])

        # Attempting a NEW run_id on the SAME trade_date MUST be blocked by daily unknown_usage fuse (0 POST)!
        res_fused = v4_review.run_v4_dynamic_review(
            high_snap,
            run_id="run_split_bypass_attempt",
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            allow_llm=True,
            max_calls_per_day=6,
            transport=_should_not_be_called,
            clock=lambda: "2026-12-24T09:20:00Z",
        )
        self.assertEqual(res_fused["llm_posts_used"], 0)
        self.assertTrue(res_fused["degraded"])
        self.assertIn("unknown_usage_fuse_tripped", res_fused["degraded_reason"])

    # 2. Full N01-N08 negative guard, three-layer rendering, entity vs attribution, controlled slot, 4D permission, Layer-2 isolation & immutable publish
    def test_n01_to_n08_five_defense_guard_three_layer_publish_and_layer2_decoupling(self):
        # Seed with a real company named "东方财富" (entity subject allowed!) + a post-close event + a storage_only_local event
        extra_evs = [
            _make_event_candidate(
                source_id="cninfo_disclosure",
                source_tier="tier_a_official",
                source_license="cninfo_public_disclosure",
                locator="https://example.invalid/cninfo/postclose_1",
                title="[300059 东方财富] 关于签署重大算力合作战略合同的公告",
                summary="盘后披露重大合作协议",
                published_at="2026-12-23T10:00:00Z",  # 18:00 CST = POST-CLOSE (> 15:00 CST = 07:00Z)!
                received_at="2026-12-23T10:05:00Z",
                run_id="ev_postclose",
                event_date="2026-12-24",
                impact_sectors=["SW_COMPUTER"],
                has_occurrence_cue=False,
                record_kind="formal",
            ),
            _make_event_candidate(
                source_id="cninfo_disclosure",
                source_tier="tier_a_official",
                source_license="storage_only_local",
                locator="https://example.invalid/cninfo/secret_storage_only",
                title="[688012 中微] 仅供本地留存禁止展示的内部敏感合同标题",
                summary="仅允许 local_storage，禁止展示或外发",
                published_at="2026-12-23T06:10:00Z",
                received_at="2026-12-23T06:15:00Z",
                run_id="ev_storage_only",
                event_date="2026-12-24",
                impact_sectors=["SW_ELECTRONICS"],
                has_occurrence_cue=False,
                record_kind="formal",
            ),
        ]
        self._seed_v3_market_and_events(
            trade_date="2026-12-23",
            elec_pct="3.20",
            event_title="[300059 东方财富] 关于发布年度业绩预告的公告",
            event_pub="2026-12-23T05:30:00Z",  # 13:30 CST = PRE-CLOSE
            event_rec="2026-12-23T05:35:00Z",
            extra_events=extra_evs,
        )

        # N06: Layer 2 decoupling — running with personal_extension_enabled=False vs True produces IDENTICAL 3-layer bytes!
        sec_master = {"300059": "东方财富"}
        run_off = v4_daily.run_v4_daily(
            trade_date="2026-12-23",
            run_id="n06_check_off",
            as_of_utc="2026-12-23T11:00:00Z",
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            record_kind="formal",
            allow_llm=False,
            persist=True,
            publish=True,
            controlled_watchlist_slot=[{"stock_code": "300059", "company_name": "东方财富", "note": "仅作研究观察参考"}],
            verified_security_master=sec_master,
            personal_extension_enabled=False,
        )
        run_on = v4_daily.run_v4_daily(
            trade_date="2026-12-23",
            run_id="n06_check_on",
            as_of_utc="2026-12-23T11:00:00Z",
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            record_kind="formal",
            allow_llm=False,
            persist=True,
            publish=True,
            controlled_watchlist_slot=[{"stock_code": "300059", "company_name": "东方财富", "note": "仅作研究观察参考"}],
            verified_security_master=sec_master,
            personal_extension_enabled=True,
        )
        self.assertEqual(run_off["snapshot_digest"], run_on["snapshot_digest"])
        self.assertEqual(run_off["brief_result"]["quick_summary"], run_on["brief_result"]["quick_summary"])
        self.assertEqual(run_off["brief_result"]["standard_brief"], run_on["brief_result"]["standard_brief"])
        self.assertEqual(run_off["brief_result"]["verification_appendix"], run_on["brief_result"]["verification_appendix"])

        # N04 positive entity verification: "东方财富" as verified company subject & "300059" inside controlled slot PASSED guard!
        brief_txt = run_off["brief_result"]["standard_brief"]
        app_txt = run_off["brief_result"]["verification_appendix"]
        self.assertIn("东方财富", brief_txt)
        self.assertIn("300059", brief_txt)
        # N05: storage_only_local event MUST NOT appear in Brief or Appendix!
        self.assertNotIn("仅供本地留存禁止展示", brief_txt)
        self.assertNotIn("仅供本地留存禁止展示", app_txt)

        snap = run_off["snapshot"]
        rev = run_off["review_result"]
        br = run_off["brief_result"]

        # N01 (Time travel): Post-close event explaining pre_close intraday attribution MUST fail Defense 3!
        post_close_ref = next(
            ref
            for ref, meta in snap["evidence_registry"].items()
            if meta.get("evidence_kind") == "event" and meta["published_at_utc"] > "2026-12-23T07:00:00Z"
        )
        bad_rev_n01 = dict(rev)
        bad_rev_n01["approved_claims"] = [
            {
                "claim_id": "clm_n01",
                "kind": "attribution",
                "subject_id": "SW_COMPUTER",
                "time_window": "pre_close",
                "statement": "盘后公告被错误用于解释盘中走势",
                "evidence_refs": [post_close_ref],
                "grade": "strong_evidence",
                "invalidation": "失效条件",
            }
        ]
        with self.assertRaises(Invalid):
            v4_brief_guard.guard_v4_brief_bundle(
                snapshot=snap,
                review_result=bad_rev_n01,
                quick_summary=br["quick_summary"],
                standard_brief=br["standard_brief"],
                verification_appendix=br["verification_appendix"],
                citation_map=br["citation_map"],
                displayed_evidence_refs=br["displayed_evidence_refs"],
                allowed_slot_stock_codes=["300059"],
                verified_security_master=sec_master,
            )

        # N02 (Fabricated citation): [E99] in Standard Brief or [M1] in Quick Summary MUST fail Defense 1!
        with self.assertRaises(Invalid):
            v4_brief_guard.guard_v4_brief_bundle(
                snapshot=snap,
                review_result=rev,
                quick_summary=br["quick_summary"],
                standard_brief=br["standard_brief"] + "\n虚构引用 [E99]\n",
                verification_appendix=br["verification_appendix"],
                citation_map=br["citation_map"],
                displayed_evidence_refs=br["displayed_evidence_refs"],
                allowed_slot_stock_codes=["300059"],
                verified_security_master=sec_master,
            )
        with self.assertRaises(Invalid):
            v4_brief_guard.guard_v4_brief_bundle(
                snapshot=snap,
                review_result=rev,
                quick_summary=br["quick_summary"] + "\n[M1]\n",
                standard_brief=br["standard_brief"],
                verification_appendix=br["verification_appendix"],
                citation_map=br["citation_map"],
                displayed_evidence_refs=br["displayed_evidence_refs"],
                allowed_slot_stock_codes=["300059"],
                verified_security_master=sec_master,
            )

        # N03 (Citation mismatch): Sector SW_COAL claim citing SW_ELECTRONICS event or claiming "超一致预期" without benchmark MUST fail Defense 2!
        pre_close_ev_ref = next(
            ref
            for ref, meta in snap["evidence_registry"].items()
            if meta.get("evidence_kind") == "event" and meta["published_at_utc"] <= "2026-12-23T07:00:00Z" and meta["permissions"]["personal_display"]
        )
        bad_rev_n03 = dict(rev)
        bad_rev_n03["approved_claims"] = [
            {
                "claim_id": "clm_n03_subj",
                "kind": "fact",
                "subject_id": "SW_COAL",
                "time_window": "post_close",
                "statement": "错误挂接电子行业公告到煤炭行业",
                "evidence_refs": [pre_close_ev_ref],
                "grade": "reasonable_inference",
                "invalidation": "失效条件",
            }
        ]
        with self.assertRaises(Invalid):
            v4_brief_guard.guard_v4_brief_bundle(
                snapshot=snap,
                review_result=bad_rev_n03,
                quick_summary=br["quick_summary"],
                standard_brief=br["standard_brief"],
                verification_appendix=br["verification_appendix"],
                citation_map=br["citation_map"],
                displayed_evidence_refs=br["displayed_evidence_refs"],
                allowed_slot_stock_codes=["300059"],
                verified_security_master=sec_master,
            )
        with self.assertRaises(Invalid):
            v4_brief_guard.guard_v4_brief_bundle(
                snapshot=snap,
                review_result=rev,
                quick_summary=br["quick_summary"],
                standard_brief=br["standard_brief"] + "\n业绩大超一致预期。\n",
                verification_appendix=br["verification_appendix"],
                citation_map=br["citation_map"],
                displayed_evidence_refs=br["displayed_evidence_refs"],
                allowed_slot_stock_codes=["300059"],
                verified_security_master=sec_master,
            )

        # N04 (Entity vs attribution & stock code leak):
        # "据东方财富报道" MUST fail; unslotted "600519" in free prose MUST fail; raw ranking table MUST fail; L2 rating MUST fail!
        for bad_line in (
            "\n据东方财富报道，板块成交活跃。\n",
            "\nAccording to Eastmoney, market rose.\n",
            "\n自由文本泄漏股票代码 600519。\n",
            "\n## 板块涨跌榜\n| 指数名称 | 收盘点位 |\n",
            "\n给出 L2 买入参考并设目标价 50 元。\n",
        ):
            with self.assertRaises(Invalid):
                v4_brief_guard.guard_v4_brief_bundle(
                    snapshot=snap,
                    review_result=rev,
                    quick_summary=br["quick_summary"],
                    standard_brief=br["standard_brief"] + bad_line,
                    verification_appendix=br["verification_appendix"],
                    citation_map=br["citation_map"],
                    displayed_evidence_refs=br["displayed_evidence_refs"],
                    allowed_slot_stock_codes=["300059"],
                    verified_security_master=sec_master,
                )

        # N05 (Permissions, secrets & CI network fail-closed):
        storage_only_ref = next(
            ref
            for ref, meta in snap["evidence_registry"].items()
            if meta.get("permissions", {}).get("personal_display") is False
        )
        with self.assertRaises(Invalid):
            v4_brief_guard.guard_v4_brief_bundle(
                snapshot=snap,
                review_result=rev,
                quick_summary=br["quick_summary"],
                standard_brief=br["standard_brief"],
                verification_appendix=br["verification_appendix"],
                citation_map=br["citation_map"],
                displayed_evidence_refs=list(br["displayed_evidence_refs"]) + [storage_only_ref],
                allowed_slot_stock_codes=["300059"],
                verified_security_master=sec_master,
            )
        with self.assertRaises(Invalid):
            v4_brief_guard.guard_v4_brief_bundle(
                snapshot=snap,
                review_result=rev,
                quick_summary=br["quick_summary"] + "\nsecret=MY_TOP_SECRET_KEY_12345\n",
                standard_brief=br["standard_brief"],
                verification_appendix=br["verification_appendix"],
                citation_map=br["citation_map"],
                displayed_evidence_refs=br["displayed_evidence_refs"],
                active_secrets=["MY_TOP_SECRET_KEY_12345"],
                allowed_slot_stock_codes=["300059"],
                verified_security_master=sec_master,
            )
        with mock.patch.dict(os.environ, {"CI": "true", "GITHUB_ACTIONS": "true"}):
            with self.assertRaises(Invalid):
                v4_daily.run_v4_daily(
                    trade_date="2026-12-23",
                    run_id="ci_net_block",
                    v4_data_dir=self.v4_dir,
                    v3_data_dir=self.v3_dir,
                    allow_network=True,
                )

        # N08 (Immutable brief publish, idempotent manifest recovery, conflict refusal & M3 correction addendum):
        run_dir = Path(run_off["run_dir"])
        self.assertTrue((run_dir / "publish_manifest.json").is_file())
        orig_brief_sha = _sha256_file(run_dir / "standard_brief.md")
        # Idempotent retry with identical content returns ALREADY_COMMITTED_IDENTICAL
        retry_same = v4_brief.render_and_publish_v4_brief(
            snapshot=snap,
            review_result=rev,
            run_id="n06_check_off",
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            publish=True,
            controlled_watchlist_slot=[{"stock_code": "300059", "company_name": "东方财富", "note": "仅作研究观察参考"}],
            verified_security_master=sec_master,
        )
        self.assertEqual(retry_same["status"], "ALREADY_COMMITTED_IDENTICAL")
        # Crash recovery: remove manifest, re-run identical -> RECOVERED_COMMITTED without overwriting files
        (run_dir / "publish_manifest.json").unlink()
        recovered = v4_brief.render_and_publish_v4_brief(
            snapshot=snap,
            review_result=rev,
            run_id="n06_check_off",
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            publish=True,
            controlled_watchlist_slot=[{"stock_code": "300059", "company_name": "东方财富", "note": "仅作研究观察参考"}],
            verified_security_master=sec_master,
        )
        self.assertEqual(recovered["status"], "RECOVERED_COMMITTED")
        self.assertEqual(_sha256_file(run_dir / "standard_brief.md"), orig_brief_sha)
        # Conflicting overwrite into same run_id MUST fail!
        with self.assertRaises(Invalid):
            v4_brief.render_and_publish_v4_brief(
                snapshot=snap,
                review_result=rev,
                run_id="n06_check_off",
                v4_data_dir=self.v4_dir,
                v3_data_dir=self.v3_dir,
                publish=True,
                controlled_watchlist_slot=[],  # Different content -> conflict!
            )

        # Separate M3 correction addendum leaves original run_dir byte-identical!
        with v4_ledger.V4ResearchLedger(self.v4_dir, v3_data_dir=self.v3_dir) as led:
            corr = led.record_m3_correction(
                record_kind="formal",
                target_kind="snapshot",
                root_id=snap["snapshot_id"],
                supersedes_id=snap["snapshot_id"],
                created_at_utc="2026-12-23T12:00:00Z",
                error_reason="核验补充公告口径差异",
                affected_objects=[snap["snapshot_id"]],
                evidence_changes=[pre_close_ev_ref],
                corrected_summary="已于独立附页说明统计口径差异，原稿保持不变。",
            )
        add_res = v4_brief.publish_v4_correction_addendum(
            correction_record=corr,
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
        )
        self.assertEqual(add_res["status"], "COMMITTED")
        self.assertTrue(add_res["skip_reminder_ack"])
        self.assertTrue(add_res["original_eval_preserved"])
        self.assertNotEqual(Path(add_res["correction_dir"]).resolve(), run_dir.resolve())
        self.assertEqual(_sha256_file(run_dir / "standard_brief.md"), orig_brief_sha)

    # 3. W0-F & N10: Paired blind benchmark kit, symmetric N/A renormalization, anti-tamper, 8-day hard stop & 20-day indeterminate/pass
    def test_w0f_and_n10_blind_benchmark_antitamper_stage1_hard_stop_and_stage2_acceptance(self):
        dates_20 = sorted(d for d in self.cal.trading_days if d >= "2026-12-01")[:20]
        self.assertEqual(len(dates_20), 20)
        comp_cfg = {
            "model": "gpt-5-scheduled-strongest",
            "prompt_version": "v1_frozen",
            "cutoff_rule": "16:30 Asia/Shanghai",
            "web_search_enabled": True,
            "memory_enabled": True,
        }

        with v4_blind.V4BlindBenchmarkStore(self.v4_dir, v3_data_dir=self.v3_dir) as bstore:
            # N10 anti-tamper: wrong weights, weakened competitor (web_search=False), wrong competitor name MUST fail!
            with self.assertRaises(Invalid):
                bstore.create_window(
                    window_id="bad_w",
                    formal_v4_version="v4.0-w0",
                    scheduled_trade_dates=dates_20,
                    competitor_config=comp_cfg,
                    weights={**v4_blind.CANONICAL_WEIGHTS, "info_delta_unique": 30, "efficiency_relevance": 5},
                    created_at_utc="2026-12-01T01:00:00Z",
                )
            with self.assertRaises(Invalid):
                bstore.create_window(
                    window_id="bad_comp",
                    formal_v4_version="v4.0-w0",
                    scheduled_trade_dates=dates_20,
                    competitor_config={**comp_cfg, "web_search_enabled": False},
                    created_at_utc="2026-12-01T01:00:00Z",
                )

            # Symmetric N/A exact Fraction renormalization vs Asymmetric N/A forbidden
            na_calc = v4_blind.compute_blind_pair_utility(
                scores_a={
                    "info_delta_unique": 5,
                    "fact_accuracy_coverage": 4,
                    "expectation_chain": "N/A",
                    "falsification_continuity": 5,
                    "verifiable_scenarios": 4,
                    "efficiency_relevance": 5,
                },
                scores_b={
                    "info_delta_unique": 3,
                    "fact_accuracy_coverage": 3,
                    "expectation_chain": "N/A",
                    "falsification_continuity": 3,
                    "verifiable_scenarios": 3,
                    "efficiency_relevance": 3,
                },
                v4_slot="A",
                v4_missing=False,
                comp_missing=False,
            )
            # Applicable weight = 85; B has uniform 3/5 -> exact 60.0; A = (25 + 16 + 15 + 12 + 10)/85 * 100 = 7800/85 = 1560/17
            self.assertEqual(na_calc["comp_utility_exact"], "60")
            self.assertEqual(na_calc["v4_utility_exact"], "1560/17")
            self.assertTrue(na_calc["v4_won"])
            self.assertEqual(na_calc["shared_na_dimensions"], ["expectation_chain"])

            # Asymmetric N/A MUST fail!
            with self.assertRaises(Invalid):
                v4_blind.compute_blind_pair_utility(
                    scores_a={k: 3 for k in v4_blind.CANONICAL_WEIGHTS},
                    scores_b={**{k: 3 for k in v4_blind.CANONICAL_WEIGHTS}, "expectation_chain": "N/A"},
                    v4_slot="A",
                    v4_missing=False,
                    comp_missing=False,
                )
            # Tie NEVER counts as win!
            tie_calc = v4_blind.compute_blind_pair_utility(
                scores_a={k: 4 for k in v4_blind.CANONICAL_WEIGHTS},
                scores_b={k: 4 for k in v4_blind.CANONICAL_WEIGHTS},
                v4_slot="A",
                v4_missing=False,
                comp_missing=False,
            )
            self.assertFalse(tie_calc["v4_won"])

            # Window 1: Stage 1 HARD_STOP (<=3 wins out of 8 days)
            bstore.create_window(
                window_id="win_hard_stop",
                formal_v4_version="v4.0-frozen",
                scheduled_trade_dates=dates_20,
                competitor_config=comp_cfg,
                created_at_utc="2026-12-01T01:00:00Z",
            )
            for idx in range(8):
                td = dates_20[idx]
                bstore.register_day_prerequisites(
                    window_id="win_hard_stop",
                    trade_date=td,
                    user_known_items=["已知事项"],
                    reference_events=[{"event_key": f"ref_{idx}", "title": f"重大事件{idx}", "source_basis": "官方发布"}],
                    locked_at_utc=f"{td}T07:30:00Z",
                )
                pkt = bstore.seal_pair_and_blind(
                    window_id="win_hard_stop",
                    trade_date=td,
                    cutoff_utc=f"{td}T08:30:00Z",
                    v4_version="v4.0-frozen",
                    v4_raw_text=f"V4 盘后研究情报 摘要 {td}",
                    comp_raw_text=f"ChatGPT Scheduled Tasks 摘要 {td}",
                    sealed_at_utc=f"{td}T08:35:00Z",
                    rng_bit=lambda: 0,  # A = V4, B = Competitor
                )
                self.assertNotIn("v4_slot", pkt)
                self.assertNotIn("ChatGPT", pkt["option_B"])
                v4_s = 4 if idx < 3 else 2
                comp_s = 3
                bstore.record_blind_scores(
                    window_id="win_hard_stop",
                    trade_date=td,
                    scores_a={k: v4_s for k in v4_blind.CANONICAL_WEIGHTS},
                    scores_b={k: comp_s for k in v4_blind.CANONICAL_WEIGHTS},
                    summary_seconds_a=35.0,
                    brief_minutes_a=3.5,
                    summary_seconds_b=40.0,
                    brief_minutes_b=4.0,
                    scored_at_utc=f"{td}T09:00:00Z",
                )
                # Subjective score MUST be immutable!
                if idx == 0:
                    with self.assertRaises(Invalid):
                        bstore.record_blind_scores(
                            window_id="win_hard_stop",
                            trade_date=td,
                            scores_a={k: 5 for k in v4_blind.CANONICAL_WEIGHTS},
                            scores_b={k: 1 for k in v4_blind.CANONICAL_WEIGHTS},
                            summary_seconds_a=30.0,
                            brief_minutes_a=3.0,
                            summary_seconds_b=40.0,
                            brief_minutes_b=4.0,
                            scored_at_utc=f"{td}T09:05:00Z",
                        )
                bstore.record_objective_audit(
                    window_id="win_hard_stop",
                    trade_date=td,
                    v4_unique_delta_keys=[f"u_{idx}"] if idx < 3 else [],
                    v4_major_fact_errors=0,
                    v4_duplicate_items=0,
                    v4_total_delivered_items=5,
                    v4_covered_ref_events=1,
                    ref_events_total=1,
                    v4_traceable_facts=5,
                    v4_total_important_facts=5,
                    v4_invalidation_covered_judgments=2,
                    v4_total_verifiable_judgments=2,
                    audited_at_utc=f"{td}T09:30:00Z",
                )
            ev_hs = bstore.evaluate_window("win_hard_stop")
            self.assertEqual(ev_hs["stage1"]["status"], "HARD_STOP")
            self.assertEqual(ev_hs["stage1"]["win_days"], 3)

            # Window 2: Full 20-day STAGE1_PASS + STAGE2_PASS (exact Fraction cumulative thresholds)
            bstore.create_window(
                window_id="win_pass_20",
                formal_v4_version="v4.0-frozen",
                scheduled_trade_dates=dates_20,
                competitor_config=comp_cfg,
                created_at_utc="2026-12-01T01:00:00Z",
            )
            for idx, td in enumerate(dates_20):
                bstore.register_day_prerequisites(
                    window_id="win_pass_20",
                    trade_date=td,
                    user_known_items=[],
                    reference_events=[{"event_key": f"r20_{idx}", "title": f"事件{idx}", "source_basis": "官方"}],
                    locked_at_utc=f"{td}T07:30:00Z",
                )
                bstore.seal_pair_and_blind(
                    window_id="win_pass_20",
                    trade_date=td,
                    cutoff_utc=f"{td}T08:30:00Z",
                    v4_version="v4.0-frozen",
                    v4_raw_text=f"正文 {td}",
                    comp_raw_text=f"对照 {td}",
                    sealed_at_utc=f"{td}T08:35:00Z",
                    rng_bit=lambda i=idx: i % 2,  # Alternates A/B blindly!
                )
                v4_is_a = (idx % 2 == 0)
                s_v4 = {k: 4 for k in v4_blind.CANONICAL_WEIGHTS}  # 80.0
                s_cp = {k: 3 for k in v4_blind.CANONICAL_WEIGHTS}  # 60.0 -> lift = +33.33% >= 15%
                bstore.record_blind_scores(
                    window_id="win_pass_20",
                    trade_date=td,
                    scores_a=s_v4 if v4_is_a else s_cp,
                    scores_b=s_cp if v4_is_a else s_v4,
                    summary_seconds_a=45.0,
                    brief_minutes_a=4.0,
                    summary_seconds_b=50.0,
                    brief_minutes_b=4.5,
                    scored_at_utc=f"{td}T09:00:00Z",
                )
                bstore.record_objective_audit(
                    window_id="win_pass_20",
                    trade_date=td,
                    v4_unique_delta_keys=[f"ud_{idx}"] if idx < 5 else [],
                    v4_major_fact_errors=0,
                    v4_duplicate_items=0 if idx % 2 == 0 else 1,  # 10 / 200 = 5% <= 10%
                    v4_total_delivered_items=10,
                    v4_covered_ref_events=1 if idx < 18 else 0,  # 18 / 20 = 90% >= 85%
                    ref_events_total=1,
                    v4_traceable_facts=6,
                    v4_total_important_facts=6,
                    v4_invalidation_covered_judgments=2,
                    v4_total_verifiable_judgments=2,
                    audited_at_utc=f"{td}T09:30:00Z",
                )
            ev_p20 = bstore.evaluate_window("win_pass_20")
            self.assertEqual(ev_p20["stage1"]["status"], "STAGE1_PASS")
            self.assertEqual(ev_p20["stage2"]["status"], "STAGE2_PASS")
            self.assertEqual(ev_p20["stage2"]["relative_lift_exact"], "1/3")

            # Window 3 (N10 anti-tamper): Version swap mid-window OR empty denominator OR zero competitor score -> INDETERMINATE (NEVER PASS!)
            bstore.create_window(
                window_id="win_indeterminate",
                formal_v4_version="v4.0-frozen",
                scheduled_trade_dates=dates_20,
                competitor_config=comp_cfg,
                created_at_utc="2026-12-01T01:00:00Z",
            )
            for idx, td in enumerate(dates_20):
                bstore.register_day_prerequisites(
                    window_id="win_indeterminate",
                    trade_date=td,
                    user_known_items=[],
                    reference_events=[],  # Empty denominator for event_recall!
                    locked_at_utc=f"{td}T07:30:00Z",
                )
                bstore.seal_pair_and_blind(
                    window_id="win_indeterminate",
                    trade_date=td,
                    cutoff_utc=f"{td}T08:30:00Z",
                    v4_version="v4.0-swapped" if idx == 10 else "v4.0-frozen",  # Mid-window version swap!
                    v4_raw_text=f"正文 {td}",
                    comp_raw_text=f"对照 {td}",
                    sealed_at_utc=f"{td}T08:35:00Z",
                    rng_bit=lambda: 0,
                )
                bstore.record_blind_scores(
                    window_id="win_indeterminate",
                    trade_date=td,
                    scores_a={k: 5 for k in v4_blind.CANONICAL_WEIGHTS},
                    scores_b={k: 0 for k in v4_blind.CANONICAL_WEIGHTS},  # Zero competitor baseline sum!
                    summary_seconds_a=30.0,
                    brief_minutes_a=3.0,
                    summary_seconds_b=30.0,
                    brief_minutes_b=3.0,
                    scored_at_utc=f"{td}T09:00:00Z",
                )
                bstore.record_objective_audit(
                    window_id="win_indeterminate",
                    trade_date=td,
                    v4_unique_delta_keys=[f"ind_{idx}"],
                    v4_major_fact_errors=0,
                    v4_duplicate_items=0,
                    v4_total_delivered_items=5,
                    v4_covered_ref_events=0,
                    ref_events_total=0,
                    v4_traceable_facts=5,
                    v4_total_important_facts=5,
                    v4_invalidation_covered_judgments=2,
                    v4_total_verifiable_judgments=2,
                    audited_at_utc=f"{td}T09:30:00Z",
                )
            ev_ind = bstore.evaluate_window("win_indeterminate")
            self.assertEqual(ev_ind["stage2"]["status"], "INDETERMINATE")
            self.assertTrue(any("zero_baseline" in r for r in ev_ind["stage2"]["indeterminate_reasons"]))
            self.assertTrue(any("invalid_or_incomplete_pairs" in r for r in ev_ind["stage2"]["indeterminate_reasons"]))
            self.assertTrue(any("empty_denominator:event_recall" in r for r in ev_ind["stage2"]["indeterminate_reasons"]))

    # 4. N07 & N09 plus CLI smoke for `v4_daily run` & `v4_daily benchmark`
    def test_n07_n09_and_v4_daily_run_and_benchmark_cli(self):
        self._seed_v3_market_and_events(trade_date="2026-12-23", elec_pct="2.80")
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = v4_daily.main(
                [
                    "run",
                    "--trade-date",
                    "2026-12-23",
                    "--run-id",
                    "cli_run_01",
                    "--as-of-utc",
                    "2026-12-23T09:00:00Z",
                    "--v4-data-dir",
                    str(self.v4_dir),
                    "--v3-data-dir",
                    str(self.v3_dir),
                    "--record-kind",
                    "formal",
                    "--json",
                ]
            )
        self.assertEqual(rc, 0)
        cli_out = json.loads(buf.getvalue())
        self.assertEqual(cli_out["status"], "OK")
        self.assertEqual(cli_out["llm_posts_used"], 0)
        self.assertTrue(cli_out["guard_passed"])
        self.assertTrue(Path(cli_out["run_dir"]).is_dir())

        # N09: Verify eval.json preserves full candidate denominator (all_candidates never dropped)
        eval_json = json.loads((Path(cli_out["run_dir"]) / "eval.json").read_text(encoding="utf-8"))
        self.assertGreaterEqual(eval_json["total_evaluated_candidates"], 1)

        # CLI benchmark init + evaluate roundtrip
        dates_20 = sorted(d for d in self.cal.trading_days if d >= "2026-12-01")[:20]
        init_payload = {
            "formal_v4_version": "v4.0-cli",
            "scheduled_trade_dates": dates_20,
            "competitor_config": {
                "model": "gpt-5-strongest",
                "prompt_version": "v1",
                "cutoff_rule": "16:30 CST",
                "web_search_enabled": True,
                "memory_enabled": True,
            },
            "created_at_utc": "2026-12-01T01:00:00Z",
        }
        buf2 = io.StringIO()
        with redirect_stdout(buf2):
            rc2 = v4_daily.main(
                [
                    "benchmark",
                    "init",
                    "--v4-data-dir",
                    str(self.v4_dir),
                    "--window-id",
                    "cli_bm_win",
                    "--payload-json",
                    json.dumps(init_payload),
                    "--json",
                ]
            )
        self.assertEqual(rc2, 0)
        self.assertEqual(json.loads(buf2.getvalue())["status"], "OK")

        buf3 = io.StringIO()
        with redirect_stdout(buf3):
            rc3 = v4_daily.main(
                [
                    "benchmark",
                    "evaluate",
                    "--v4-data-dir",
                    str(self.v4_dir),
                    "--window-id",
                    "cli_bm_win",
                    "--json",
                ]
            )
        self.assertEqual(rc3, 0)
        self.assertEqual(json.loads(buf3.getvalue())["evaluation"]["stage1"]["status"], "IN_PROGRESS")

    # 5. Codex R1 Adversarial Regressions (ALL 2 P0s + 14 P1s + P2-01 + P2-02)
    def test_codex_r1_adversarial_regressions_all_p0_p1_p2(self):
        import copy
        import sqlite3

        # --- P0-01 & P1-04: Mixed-source denied short title ("降准落地") & tracked_changes leak prevention ---
        self._seed_v3_market_and_events(
            trade_date="2026-12-23",
            elec_pct="3.20",
            bench_pct="0.50",
            event_title="[688012 中微] 半导体设备量产交付进展公告",
            event_pub="2026-12-23T06:00:00Z",
            event_rec="2026-12-23T06:05:00Z",
            extra_events=[
                _make_event_candidate(
                    source_id="cninfo_disclosure",
                    source_tier="tier_a_official",
                    source_license="storage_only_local",
                    locator="https://example.invalid/cninfo/short_denied_p0",
                    title="降准落地",
                    summary="短标题禁止外发与展示",
                    published_at="2026-12-23T06:10:00Z",
                    received_at="2026-12-23T06:15:00Z",
                    run_id="ev_short_denied",
                    event_date="2026-12-23",
                    impact_sectors=["SW_ELECTRONICS"],
                    has_occurrence_cue=True,
                    record_kind="formal",
                ),
            ],
        )
        base_rep = v4_daily.replay_v4_day(
            trade_date="2026-12-23",
            as_of_utc="2026-12-23T09:00:00Z",
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            record_kind="formal",
            persist=False,
        )
        snap = copy.deepcopy(base_rep["snapshot"])
        allowed_ev_ref = next(
            r for r, m in snap["evidence_registry"].items()
            if r.startswith("ev:") and m["permissions"]["model_outbound"]
        )
        denied_ev_ref = next(
            r for r, m in snap["evidence_registry"].items()
            if r.startswith("ev:") and not m["permissions"]["model_outbound"]
        )
        mkt_ref = snap["market_analysis"]["market_evidence_ref"]

        # Synthesize mixed-source event & denied tracked_change using valid registered refs
        mixed_snap = copy.deepcopy(snap)
        mixed_snap["events_analysis"]["today_catalysts"] = [
            {
                "event_id": "ev_mixed_1",
                "title": "降准落地",
                "summary": "降准落地内部摘要",
                "impact_sectors": ["SW_ELECTRONICS"],
                "bucket_score": 88,
                "evidence_refs": [denied_ev_ref, allowed_ev_ref],
                "has_verified_expectation_benchmark": False,
            }
        ]
        mixed_snap["tracked_changes"] = [
            {
                "target_id": "t_denied",
                "delta_type": "added",
                "title": "降准落地",
                "summary": "包含禁出证据",
                "evidence_refs": [denied_ev_ref],
            }
        ]
        # Recompute snapshot identity so mixed_snap is cryptographically consistent
        sid_m, dig_m = v4_snapshot.recompute_snapshot_identity(mixed_snap)
        mixed_snap["snapshot_id"] = sid_m
        mixed_snap["snapshot_digest"] = dig_m

        proj = v4_review.build_outbound_projection(mixed_snap)
        proj_blob = json.dumps(proj["analyst_payload"], ensure_ascii=False)
        self.assertNotIn("降准落地", proj_blob)
        self.assertEqual(proj["analyst_payload"]["tracked_changes"], [])
        self.assertIn("半导体设备量产交付进展公告", proj_blob)

        # P1-04: Display reconstruction also strips denied title & shell-stripped forbidden snippet check works
        det_rev = v4_review.run_v4_dynamic_review(
            mixed_snap,
            run_id="r1_p104_det",
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            allow_llm=False,
        )
        rendered_m = v4_brief.render_v4_three_layers(snapshot=mixed_snap, review_result=det_rev)
        self.assertNotIn("降准落地", rendered_m["standard_brief"])
        self.assertNotIn("降准落地", rendered_m["verification_appendix"])
        self.assertIn("半导体设备量产交付进展公告", rendered_m["standard_brief"])

        # Shell-stripped forbidden snippet leak check
        shell_snap = copy.deepcopy(snap)
        shell_snap["evidence_registry"][denied_ev_ref]["title"] = "[688012 中微] 保密内参独家标题"
        sid_s, dig_s = v4_snapshot.recompute_snapshot_identity(shell_snap)
        shell_snap["snapshot_id"] = sid_s
        shell_snap["snapshot_digest"] = dig_s
        shell_rev = v4_review.run_v4_dynamic_review(
            shell_snap, run_id="r1_shell", v4_data_dir=self.v4_dir, v3_data_dir=self.v3_dir, allow_llm=False
        )
        shell_rend = v4_brief.render_v4_three_layers(snapshot=shell_snap, review_result=shell_rev)
        with self.assertRaises(Invalid):
            v4_brief_guard.guard_v4_brief_bundle(
                snapshot=shell_snap,
                review_result=shell_rev,
                quick_summary=shell_rend["quick_summary"],
                standard_brief=shell_rend["standard_brief"] + "\n保密内参独家标题\n",
                verification_appendix=shell_rend["verification_appendix"],
                citation_map=shell_rend["citation_map"],
                displayed_evidence_refs=shell_rend["displayed_evidence_refs"],
            )

        # --- P0-02: Shadow LLM budget dir MUST stay strictly inside canonical v4/budget/shadow_isolated ---
        with self.assertRaises(v4_review.V4BudgetDenied):
            v4_review.resolve_v4_budget_db_path(
                v4_data_dir=self.v4_dir,
                v3_data_dir=self.v3_dir,
                record_kind="shadow",
                shadow_with_llm=True,
                shadow_budget_dir=self.v3_dir / "escape_dir",
            )
        with self.assertRaises(v4_review.V4BudgetDenied):
            v4_review.resolve_v4_budget_db_path(
                v4_data_dir=self.v4_dir,
                v3_data_dir=self.v3_dir,
                record_kind="shadow",
                shadow_with_llm=True,
                shadow_budget_dir=self.root / "arbitrary_empty_bypass",
            )
        ok_shadow_db = v4_review.resolve_v4_budget_db_path(
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            record_kind="shadow",
            shadow_with_llm=True,
        )
        self.assertEqual(ok_shadow_db.parent.name, "shadow_isolated")

        # --- P1-01, P1-02, P1-03: Dynamic trigger #6 on low-volatility day, reviewer sectors payload, DROP clearing bullets, timeout degrading all model claims ---
        with V3MarketStore(self.v3_dir / "v3_market.sqlite3", taxonomy=self.tax) as ms:
            _ingest_market_day(
                ms,
                trade_date="2026-12-24",
                received_at="2026-12-24T08:00:00Z",
                run_id="r1_lowvol_24",
                bench_pct="0.50",
                sector_overrides={"SW_ELECTRONICS": {"pct_change": "0.80"}},  # |R1|=0.3% < 2%
                origin_kind="live_capture",
                record_kind="formal",
            )
        low_rep = v4_daily.replay_v4_day(
            trade_date="2026-12-24",
            as_of_utc="2026-12-24T09:00:00Z",
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            record_kind="formal",
            persist=False,
        )
        low_snap = low_rep["snapshot"]
        low_mkt_ref = low_snap["market_analysis"]["market_evidence_ref"]
        reviewer_payloads_seen: list[dict] = []

        def _p1_01_02_03_transport(req: dict):
            body = json.loads(req["body"].decode("utf-8"))
            uobj = json.loads(body["messages"][1]["content"])
            if "claims_to_review" not in uobj:
                # Call 1: high_risk_flag=False, kind=scenario, grade=strong_evidence + policy/earnings cue -> MUST trigger Call 2!
                return 200, {}, _make_deepseek_envelope(
                    {
                        "summary_bullets": ["盘后公告导致今日午盘大幅拉升。", "31个行业中有30个上涨。"],
                        "claims": [
                            {
                                "kind": "scenario",
                                "subject_id": "SW_ELECTRONICS",
                                "time_window": "future",
                                "statement": "国务院产业新政与龙头财报共同表明行业趋势将反转。",
                                "evidence_refs": [low_mkt_ref],
                                "grade": "strong_evidence",
                                "invalidation": "若政策未落地则失效。",
                            }
                        ],
                        "catalyst_notes": [],
                        "high_risk_flag": False,
                    }
                )
            reviewer_payloads_seen.append(uobj)
            cid0 = uobj["claims_to_review"][0]["claim_id"]
            return 200, {}, _make_deepseek_envelope(
                {
                    "verdicts": [
                        {
                            "claim_id": cid0,
                            "verdict": "DROP",
                            "counterargument": "缺乏对应一手政策或财报原文支撑。",
                            "reason": "删除无源高风险推演。",
                        }
                    ]
                }
            )

        res_p1 = v4_review.run_v4_dynamic_review(
            low_snap,
            run_id="r1_p101_02_03",
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            allow_llm=True,
            max_calls_per_day=10,
            transport=_p1_01_02_03_transport,
            clock=lambda: "2026-12-24T09:10:00Z",
        )
        # P1-01: Forced Call 2 triggered dynamically!
        self.assertEqual(res_p1["llm_posts_used"], 2)
        self.assertTrue(res_p1["dual_review_completed"])
        # P1-03: Reviewer received full sector stats & breadth count!
        self.assertEqual(len(reviewer_payloads_seen), 1)
        self.assertIn("sectors", reviewer_payloads_seen[0])
        self.assertIn("up_sector_count", reviewer_payloads_seen[0])
        self.assertGreaterEqual(len(reviewer_payloads_seen[0]["sectors"]), 31)
        # P1-02: DROP cleared untrusted summary_bullets & catalyst_notes!
        self.assertEqual(res_p1["summary_bullets"], [])
        self.assertEqual(res_p1["catalyst_notes"], [])

        # P1-01 timeout degradation: when Call 2 times out, model claim degrades to pending_verification + DEGRADED_UNREVIEWED
        t_idx = 0

        def _p1_01_timeout_transport(req: dict):
            nonlocal t_idx
            t_idx += 1
            if t_idx == 1:
                return 200, {}, _make_deepseek_envelope(
                    {
                        "summary_bullets": ["一句话测试"],
                        "claims": [
                            {
                                "kind": "scenario",
                                "subject_id": "SW_ELECTRONICS",
                                "time_window": "future",
                                "statement": "国务院产业政策推动电子景气度上行。",
                                "evidence_refs": [low_mkt_ref],
                                "grade": "strong_evidence",
                                "invalidation": "若订单不及预期则失效。",
                            }
                        ],
                        "catalyst_notes": [],
                        "high_risk_flag": False,
                    }
                )
            raise TimeoutError("simulated_reviewer_timeout")

        res_to = v4_review.run_v4_dynamic_review(
            low_snap,
            run_id="r1_p101_timeout",
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            allow_llm=True,
            max_calls_per_day=10,
            transport=_p1_01_timeout_transport,
            clock=lambda: "2026-12-24T09:15:00Z",
        )
        self.assertTrue(res_to["degraded"])
        m_claim = next(c for c in res_to["approved_claims"] if c.get("review_verdict") == "DEGRADED_UNREVIEWED")
        self.assertEqual(m_claim["grade"], "pending_verification")

        # --- P1-02 & P1-03 Guard numeric/breadth/post-close prose checks ---
        base_rev = v4_review.run_v4_dynamic_review(
            snap, run_id="r1_base_det", v4_data_dir=self.v4_dir, v3_data_dir=self.v3_dir, allow_llm=False
        )
        base_rend = v4_brief.render_v4_three_layers(snapshot=snap, review_result=base_rev)
        # Wrong breadth count (actual is 31/31 up or similar, claim 15/31 up)
        actual_up = int(snap["market_analysis"]["up_sector_count"])
        wrong_up = 15 if actual_up != 15 else 16
        with self.assertRaises(Invalid):
            v4_brief_guard.guard_v4_brief_bundle(
                snapshot=snap,
                review_result=base_rev,
                quick_summary=base_rend["quick_summary"] + f"\n31个行业中有{wrong_up}个上涨。\n",
                standard_brief=base_rend["standard_brief"],
                verification_appendix=base_rend["verification_appendix"],
                citation_map=base_rend["citation_map"],
                displayed_evidence_refs=base_rend["displayed_evidence_refs"],
            )
        # Post-close intraday prose
        with self.assertRaises(Invalid):
            v4_brief_guard.guard_v4_brief_bundle(
                snapshot=snap,
                review_result=base_rev,
                quick_summary=base_rend["quick_summary"],
                standard_brief=base_rend["standard_brief"] + "\n盘后公告导致今日午盘上涨。\n",
                verification_appendix=base_rend["verification_appendix"],
                citation_map=base_rend["citation_map"],
                displayed_evidence_refs=base_rend["displayed_evidence_refs"],
            )
        # Wrong sector percentage in claim (actual SW_ELECTRONICS pct=3.20, r1=2.70; claim 7.15%)
        bad_num_rev = copy.deepcopy(base_rev)
        bad_num_rev["approved_claims"].append(
            {
                "claim_id": "clm_bad_pct",
                "kind": "fact",
                "subject_id": "SW_ELECTRONICS",
                "time_window": "post_close",
                "statement": "电子板块今日超额收益为7.15%。",
                "evidence_refs": [mkt_ref],
                "grade": "reasonable_inference",
                "invalidation": "口径修正失效",
            }
        )
        with self.assertRaises(Invalid):
            v4_brief_guard.guard_v4_brief_bundle(
                snapshot=snap,
                review_result=bad_num_rev,
                quick_summary=base_rend["quick_summary"],
                standard_brief=base_rend["standard_brief"],
                verification_appendix=base_rend["verification_appendix"],
                citation_map=base_rend["citation_map"],
                displayed_evidence_refs=base_rend["displayed_evidence_refs"],
            )

        # --- P1-05: Silent snapshot field mutation & future M3 correction PIT filter ---
        tampered_snap = copy.deepcopy(snap)
        tampered_snap["market_analysis"]["up_sector_count"] = wrong_up
        with self.assertRaises(Invalid):
            v4_brief.render_v4_three_layers(snapshot=tampered_snap, review_result=base_rev)
        with self.assertRaises(Invalid):
            v4_brief_guard.guard_v4_brief_bundle(
                snapshot=tampered_snap,
                review_result=base_rev,
                quick_summary=base_rend["quick_summary"],
                standard_brief=base_rend["standard_brief"],
                verification_appendix=base_rend["verification_appendix"],
                citation_map=base_rend["citation_map"],
                displayed_evidence_refs=base_rend["displayed_evidence_refs"],
            )
        future_corr = [
            {
                "created_at_utc": "2026-12-24T12:00:00Z",
                "corrected_summary": "未来更正绝不能穿越到23日日报",
                "error_reason": "未来测试",
            }
        ]
        pit_rend = v4_brief.render_v4_three_layers(
            snapshot=snap, review_result=base_rev, correction_summaries=future_corr
        )
        self.assertNotIn("未来更正绝不能穿越", pit_rend["standard_brief"])

        # --- P1-06: Appendix fabricated [E999], unverified URL, L5 & stock code inside reviewer counterargument ---
        for bad_app_tail in (
            "\n- [E999] 伪造附录引用\n",
            "\n- 未注册外链 https://evil.invalid/leak\n",
            "\n- 给出 L5 卖出评级\n",
        ):
            with self.assertRaises(Invalid):
                v4_brief_guard.guard_v4_brief_bundle(
                    snapshot=snap,
                    review_result=base_rev,
                    quick_summary=base_rend["quick_summary"],
                    standard_brief=base_rend["standard_brief"],
                    verification_appendix=base_rend["verification_appendix"] + bad_app_tail,
                    citation_map=base_rend["citation_map"],
                    displayed_evidence_refs=base_rend["displayed_evidence_refs"],
                )
        bad_verdict_rev = copy.deepcopy(base_rev)
        bad_verdict_rev["reviewer_verdicts"] = [{"claim_id": "c1", "verdict": "KEEP", "counterargument": "关注600519走势", "reason": "ok"}]
        with self.assertRaises(Invalid):
            v4_brief_guard.guard_v4_brief_bundle(
                snapshot=snap,
                review_result=bad_verdict_rev,
                quick_summary=base_rend["quick_summary"],
                standard_brief=base_rend["standard_brief"],
                verification_appendix=base_rend["verification_appendix"],
                citation_map=base_rend["citation_map"],
                displayed_evidence_refs=base_rend["displayed_evidence_refs"],
            )

        # --- P1-07: Mismatched entity-code slot, L3 in prose, SH600519/600519.SH in prose ---
        with self.assertRaises(Invalid):
            v4_brief.render_v4_three_layers(
                snapshot=snap,
                review_result=base_rev,
                controlled_watchlist_slot=[{"stock_code": "600519", "company_name": "东方财富", "note": "错配"}],
                verified_security_master={"300059": "东方财富", "600519": "贵州茅台"},
            )
        for bad_p107 in ("\n给出 L3 观望评级。\n", "\n观察 SH600519 走势。\n", "\n跟踪 600519.SH 成交。\n"):
            with self.assertRaises(Invalid):
                v4_brief_guard.guard_v4_brief_bundle(
                    snapshot=snap,
                    review_result=base_rev,
                    quick_summary=base_rend["quick_summary"],
                    standard_brief=base_rend["standard_brief"] + bad_p107,
                    verification_appendix=base_rend["verification_appendix"],
                    citation_map=base_rend["citation_map"],
                    displayed_evidence_refs=base_rend["displayed_evidence_refs"],
                )

        # --- P1-08: Mid-POST SystemExit leaves orphaned CLAIMED row -> trips unknown_usage fuse on same trade_date ---
        p108_dir = self.root / "v4_p108"
        def _sysexit_transport(_req: dict):
            raise SystemExit("simulated_hard_kill_mid_post")

        with self.assertRaises(SystemExit):
            v4_review.run_v4_dynamic_review(
                snap,
                run_id="r1_p108_crash",
                v4_data_dir=p108_dir,
                v3_data_dir=self.v3_dir,
                allow_llm=True,
                transport=_sysexit_transport,
                clock=lambda: "2026-12-23T09:10:00Z",
            )
        res_after_kill = v4_review.run_v4_dynamic_review(
            snap,
            run_id="r1_p108_next",
            v4_data_dir=p108_dir,
            v3_data_dir=self.v3_dir,
            allow_llm=True,
            transport=lambda _r: (200, {}, b"{}"),
            clock=lambda: "2026-12-23T09:12:00Z",
        )
        self.assertEqual(res_after_kill["llm_posts_used"], 0)
        self.assertTrue(res_after_kill["degraded"])
        self.assertIn("unknown_usage_fuse_tripped", res_after_kill["degraded_reason"])

        # --- P1-09: Manifest-missing crash after 2-POST dual review recovers via review_audit.json (0 extra POSTs) & conflict fails BEFORE writing ---
        p109_dir = self.root / "v4_p109"
        posts_109 = 0

        def _dual_109_transport(req: dict):
            nonlocal posts_109
            posts_109 += 1
            body = json.loads(req["body"].decode("utf-8"))
            uobj = json.loads(body["messages"][1]["content"])
            if "claims_to_review" not in uobj:
                return 200, {}, _make_deepseek_envelope(
                    {
                        "summary_bullets": ["电子方向日内显著走强。"],
                        "claims": [
                            {
                                "kind": "attribution",
                                "subject_id": "SW_ELECTRONICS",
                                "time_window": "pre_close",
                                "statement": "盘前设备进展公告支撑电子板块表现。",
                                "evidence_refs": [mkt_ref, allowed_ev_ref],
                                "grade": "reasonable_inference",
                                "invalidation": "超额回吐失效。",
                            }
                        ],
                        "catalyst_notes": [],
                        "high_risk_flag": False,
                    }
                )
            cid0 = uobj["claims_to_review"][0]["claim_id"]
            return 200, {}, _make_deepseek_envelope(
                {"verdicts": [{"claim_id": cid0, "verdict": "KEEP", "counterargument": "需观察持续性。", "reason": "事实有据。"}]}
            )

        run_109 = v4_daily.run_v4_daily(
            trade_date="2026-12-23",
            run_id="r1_p109_rec",
            as_of_utc="2026-12-23T09:00:00Z",
            v4_data_dir=p109_dir,
            v3_data_dir=self.v3_dir,
            record_kind="formal",
            allow_llm=True,
            persist=True,
            publish=True,
            llm_transport=_dual_109_transport,
            clock=lambda: "2026-12-23T09:05:00Z",
        )
        self.assertEqual(posts_109, 2)
        r109_dir = Path(run_109["run_dir"])
        # Simulate crash right before manifest commit
        (r109_dir / "publish_manifest.json").unlink()
        rec_109 = v4_daily.run_v4_daily(
            trade_date="2026-12-23",
            run_id="r1_p109_rec",
            as_of_utc="2026-12-23T09:00:00Z",
            v4_data_dir=p109_dir,
            v3_data_dir=self.v3_dir,
            record_kind="formal",
            allow_llm=True,
            persist=True,
            publish=True,
            llm_transport=_dual_109_transport,
            clock=lambda: "2026-12-23T09:06:00Z",
        )
        self.assertEqual(posts_109, 2)  # Zero extra POSTs!
        self.assertEqual(rec_109["brief_result"]["status"], "RECOVERED_COMMITTED")

        # Conflicting retry when one file is missing in committed dir MUST fail BEFORE recreating the missing file!
        (r109_dir / "quick_summary.md").unlink()
        with self.assertRaises(Invalid):
            v4_brief.render_and_publish_v4_brief(
                snapshot=run_109["snapshot"],
                review_result=run_109["review_result"],
                run_id="r1_p109_rec",
                v4_data_dir=p109_dir,
                v3_data_dir=self.v3_dir,
                publish=True,
                controlled_watchlist_slot=[{"stock_code": "300059", "company_name": "东方财富", "note": "冲突内容"}],
                verified_security_master={"300059": "东方财富"},
            )
        self.assertFalse((r109_dir / "quick_summary.md").exists())

        # --- P2-01 & P2-02: Quick summary <= 320 chars deterministic clip (3 long LLM bullets hitting model-bullet branch!) & normal daily cap (4/4) exhaustion ---
        long_rev = copy.deepcopy(base_rev)
        long_rev["summary_bullets"] = [
            "第一条超长模型研判核心句：半导体设备景气周期与本土晶圆厂资本开支节奏同步推进但短期仍需验证下游交付与盈利兑现节奏避免盲目线性外推。" * 2,
            "第二条超长模型研判核心句：市场内部结构分化显著前期高弹性板块成交集中度偏高而防御板块抗跌特征有待更多交易日量价数据进一步确认。" * 2,
            "第三条超长模型研判核心句：下一交易日需持续跟踪行业上涨广度变化以及前期已披露重大合同与订单催化在盘面中的真实反馈和失效边界条件。" * 2,
        ]
        long_rend = v4_brief.render_v4_three_layers(snapshot=snap, review_result=long_rev)
        self.assertIn("第一条超长模型研判核心句", long_rend["quick_summary"])
        qs_body_only = "\n".join(ln for ln in long_rend["quick_summary"].splitlines() if not ln.startswith("#")).strip()
        self.assertLessEqual(len(qs_body_only), v4_brief_guard.MAX_QUICK_SUMMARY_PROSE_CHARS)
        v4_brief_guard.guard_v4_brief_bundle(
            snapshot=snap,
            review_result=long_rev,
            quick_summary=long_rend["quick_summary"],
            standard_brief=long_rend["standard_brief"],
            verification_appendix=long_rend["verification_appendix"],
            citation_map=long_rend["citation_map"],
            displayed_evidence_refs=long_rend["displayed_evidence_refs"],
        )

        # Normal daily cap (4/4) exhaustion (distinct from unknown_usage fuse!)
        cap_dir = self.root / "v4_cap4"
        for i_run in (1, 2):
            r_ok = v4_review.run_v4_dynamic_review(
                snap,
                run_id=f"cap_ok_{i_run}",
                v4_data_dir=cap_dir,
                v3_data_dir=self.v3_dir,
                allow_llm=True,
                max_calls_per_day=4,
                transport=_dual_109_transport,
                clock=lambda: f"2026-12-23T09:2{i_run}:00Z",
            )
            self.assertEqual(r_ok["llm_posts_used"], 2)
        r_cap_hit = v4_review.run_v4_dynamic_review(
            snap,
            run_id="cap_hit_3",
            v4_data_dir=cap_dir,
            v3_data_dir=self.v3_dir,
            allow_llm=True,
            max_calls_per_day=4,
            transport=lambda _r: (200, {}, b"{}"),
            clock=lambda: "2026-12-23T09:25:00Z",
        )
        self.assertEqual(r_cap_hit["llm_posts_used"], 0)
        self.assertTrue(r_cap_hit["degraded"])
        self.assertIn("v4_daily_budget_exhausted", r_cap_hit["degraded_reason"])

        # --- P1-10, P1-11, P1-12, P1-13, P1-14 & P2-02 (Blind Benchmark Hardening & Split N10) ---
        dates_20 = sorted(d for d in self.cal.trading_days if d >= "2026-12-01")[:20]
        comp_cfg = {
            "model": "gpt-5-scheduled-strongest",
            "prompt_version": "v1_frozen",
            "cutoff_rule": "16:30 Asia/Shanghai",
            "web_search_enabled": True,
            "memory_enabled": True,
        }
        # P1-14: Standalone V4 vs ChatGPT identity masking parity
        self.assertEqual(
            v4_blind._mask_submission_text("V4 | 2026-12-01\nDeepSeek 分析", missing=False),
            "[参测系统] | 2026-12-01\n[参测系统] 分析",
        )
        self.assertEqual(
            v4_blind._mask_submission_text("ChatGPT | 2026-12-01\nGPT-5 分析", missing=False),
            "[参测系统] | 2026-12-01\n[参测系统] 分析",
        )

        with v4_blind.V4BlindBenchmarkStore(self.root / "v4_bm_r1", v3_data_dir=self.v3_dir) as bs:
            # P1-11: Non-contiguous 20 trading dates MUST fail!
            non_contig = dates_20[:2] + dates_20[3:] + [sorted(d for d in self.cal.trading_days if d > dates_20[-1])[0]]
            with self.assertRaises(Invalid):
                bs.create_window(
                    window_id="w_non_contig",
                    formal_v4_version="v4.0",
                    scheduled_trade_dates=non_contig,
                    competitor_config=comp_cfg,
                    created_at_utc="2026-12-01T01:00:00Z",
                )

            # P1-10 + P1-11 + P1-12 + P1-13 combined window:
            # Stage 1 gets 3/8 wins -> HARD_STOP; days 9..20 all win -> Stage 2 MUST still FAIL (stage1_not_passed:HARD_STOP)!
            bs.create_window(
                window_id="w_p1_10_to_13",
                formal_v4_version="v4.0",
                scheduled_trade_dates=dates_20,
                competitor_config=comp_cfg,
                created_at_utc="2026-12-01T01:00:00Z",
            )
            # P1-11: cutoff date mismatch & timestamp ordering checks on Day 0
            td0 = dates_20[0]
            bs.register_day_prerequisites(
                window_id="w_p1_10_to_13",
                trade_date=td0,
                user_known_items=["已知项A"],
                reference_events=[
                    {"event_key": "pre_ev", "title": "盘前重大事件", "source_basis": "官方", "known_before_cutoff": True},
                    {"event_key": "post_ev", "title": "截点后事件", "source_basis": "官方", "known_before_cutoff": False},
                ],
                locked_at_utc=f"{td0}T07:30:00Z",
            )
            with self.assertRaises(Invalid):
                bs.seal_pair_and_blind(
                    window_id="w_p1_10_to_13",
                    trade_date=td0,
                    cutoff_utc=f"{dates_20[1]}T08:30:00Z",  # Wrong trade_date!
                    v4_version="v4.0",
                    v4_raw_text="正文",
                    comp_raw_text="对照",
                    sealed_at_utc=f"{dates_20[1]}T08:35:00Z",
                    rng_bit=lambda: 0,
                )
            bs.seal_pair_and_blind(
                window_id="w_p1_10_to_13",
                trade_date=td0,
                cutoff_utc=f"{td0}T08:30:00Z",
                v4_version="v4.0",
                v4_raw_text="正文0",
                comp_raw_text="对照0",
                sealed_at_utc=f"{td0}T08:35:00Z",
                rng_bit=lambda: 0,
            )
            with self.assertRaises(Invalid):
                bs.record_blind_scores(
                    window_id="w_p1_10_to_13",
                    trade_date=td0,
                    scores_a={k: 4 for k in v4_blind.CANONICAL_WEIGHTS},
                    scores_b={k: 3 for k in v4_blind.CANONICAL_WEIGHTS},
                    summary_seconds_a=30.0,
                    brief_minutes_a=3.0,
                    summary_seconds_b=30.0,
                    brief_minutes_b=3.0,
                    scored_at_utc=f"{td0}T08:30:00Z",  # Before sealed_at_utc!
                )
            bs.record_blind_scores(
                window_id="w_p1_10_to_13",
                trade_date=td0,
                scores_a={k: 4 for k in v4_blind.CANONICAL_WEIGHTS},
                scores_b={k: 3 for k in v4_blind.CANONICAL_WEIGHTS},
                summary_seconds_a=30.0,
                brief_minutes_a=3.0,
                summary_seconds_b=30.0,
                brief_minutes_b=3.0,
                scored_at_utc=f"{td0}T09:00:00Z",
            )
            # P1-12: ref_events_total MUST equal eligible pre-cutoff count (1), NOT total 2!
            with self.assertRaises(Invalid):
                bs.record_objective_audit(
                    window_id="w_p1_10_to_13",
                    trade_date=td0,
                    v4_unique_delta_keys=["已知项A", "post_ev"],
                    v4_major_fact_errors=0,
                    v4_duplicate_items=0,
                    v4_total_delivered_items=5,
                    v4_covered_ref_events=1,
                    ref_events_total=2,  # Wrong: post_ev has known_before_cutoff=False!
                    v4_traceable_facts=5,
                    v4_total_important_facts=5,
                    v4_invalidation_covered_judgments=2,
                    v4_total_verifiable_judgments=2,
                    audited_at_utc=f"{td0}T09:30:00Z",
                )
            # P1-11: audited_at < scored_at fails
            with self.assertRaises(Invalid):
                bs.record_objective_audit(
                    window_id="w_p1_10_to_13",
                    trade_date=td0,
                    v4_unique_delta_keys=["已知项A", "post_ev"],
                    v4_major_fact_errors=0,
                    v4_duplicate_items=0,
                    v4_total_delivered_items=5,
                    v4_covered_ref_events=1,
                    ref_events_total=1,
                    v4_traceable_facts=5,
                    v4_total_important_facts=5,
                    v4_invalidation_covered_judgments=2,
                    v4_total_verifiable_judgments=2,
                    audited_at_utc=f"{td0}T08:50:00Z",
                )
            # Record valid day 0 where delta keys overlap user_known_items & post_ev -> MUST NOT count as unique delta day!
            bs.record_objective_audit(
                window_id="w_p1_10_to_13",
                trade_date=td0,
                v4_unique_delta_keys=["已知项A", "post_ev"],
                v4_major_fact_errors=0,
                v4_duplicate_items=0,
                v4_total_delivered_items=5,
                v4_covered_ref_events=1,
                ref_events_total=1,
                v4_traceable_facts=5,
                v4_total_important_facts=5,
                v4_invalidation_covered_judgments=2,
                v4_total_verifiable_judgments=2,
                audited_at_utc=f"{td0}T09:30:00Z",
            )
            # Fill days 1..19: days 1..2 win (total 3 wins in first 8), days 3..7 lose, days 8..19 all win
            for idx in range(1, 20):
                td = dates_20[idx]
                bs.register_day_prerequisites(
                    window_id="w_p1_10_to_13",
                    trade_date=td,
                    user_known_items=[],
                    reference_events=[{"event_key": f"ev_{idx}", "title": f"事件{idx}", "source_basis": "官方"}],
                    locked_at_utc=f"{td}T07:30:00Z",
                )
                bs.seal_pair_and_blind(
                    window_id="w_p1_10_to_13",
                    trade_date=td,
                    cutoff_utc=f"{td}T08:30:00Z",
                    v4_version="v4.0",
                    v4_raw_text=f"正文{idx}",
                    comp_raw_text=f"对照{idx}",
                    sealed_at_utc=f"{td}T08:35:00Z",
                    rng_bit=lambda: 0,
                )
                v4_s = 2 if (3 <= idx <= 7) else 5
                bs.record_blind_scores(
                    window_id="w_p1_10_to_13",
                    trade_date=td,
                    scores_a={k: v4_s for k in v4_blind.CANONICAL_WEIGHTS},
                    scores_b={k: 3 for k in v4_blind.CANONICAL_WEIGHTS},
                    summary_seconds_a=30.0,
                    brief_minutes_a=3.0,
                    summary_seconds_b=30.0,
                    brief_minutes_b=3.0,
                    scored_at_utc=f"{td}T09:00:00Z",
                )
                bs.record_objective_audit(
                    window_id="w_p1_10_to_13",
                    trade_date=td,
                    v4_unique_delta_keys=[f"u_{idx}"] if idx <= 4 else [],
                    v4_major_fact_errors=0,
                    v4_duplicate_items=0,
                    v4_total_delivered_items=5,
                    v4_covered_ref_events=1,
                    ref_events_total=1,
                    v4_traceable_facts=5,
                    v4_total_important_facts=5,
                    v4_invalidation_covered_judgments=2,
                    v4_total_verifiable_judgments=2,
                    audited_at_utc=f"{td}T09:30:00Z",
                )
            ev10 = bs.evaluate_window("w_p1_10_to_13")
            self.assertEqual(ev10["stage1"]["status"], "HARD_STOP")
            # P1-12: Day 0 overlapped user_known_items & post_ev, so unique_delta_days == 4 (days 1..4 only, NOT 5)!
            self.assertEqual(ev10["stage1"]["unique_delta_days"], 4)
            # P1-10: Stage 2 MUST NOT pass when Stage 1 is HARD_STOP!
            self.assertEqual(ev10["stage2"]["status"], "STAGE2_FAIL")
            self.assertIn("stage1_not_passed:HARD_STOP", ev10["stage2"]["failed_gates"])

            # P1-13: Direct SQLite tampering of option_a_scores_json MUST fail evaluate_window!
            with bs.db:
                bs.db.execute(
                    "UPDATE v4_benchmark_subjective_scores SET option_a_scores_json = ? WHERE window_id = ? AND trade_date = ?",
                    (json.dumps({k: 5 for k in v4_blind.CANONICAL_WEIGHTS}), "w_p1_10_to_13", dates_20[5]),
                )
            with self.assertRaises(Invalid):
                bs.evaluate_window("w_p1_10_to_13")

            # P2-02: Separate isolated N10 INDETERMINATE checks (1: version swap alone; 2: zero baseline alone; 3: empty denominator alone)
            for case_name in ("version_swap_only", "zero_baseline_only", "empty_denom_only"):
                bs.create_window(
                    window_id=f"w_sep_{case_name}",
                    formal_v4_version="v4.0-fixed",
                    scheduled_trade_dates=dates_20,
                    competitor_config=comp_cfg,
                    created_at_utc="2026-12-01T01:00:00Z",
                )
                for idx, td in enumerate(dates_20):
                    refs_here = [] if case_name == "empty_denom_only" else [{"event_key": f"k_{idx}", "title": "事件", "source_basis": "官方"}]
                    bs.register_day_prerequisites(
                        window_id=f"w_sep_{case_name}",
                        trade_date=td,
                        user_known_items=[],
                        reference_events=refs_here,
                        locked_at_utc=f"{td}T07:30:00Z",
                    )
                    bs.seal_pair_and_blind(
                        window_id=f"w_sep_{case_name}",
                        trade_date=td,
                        cutoff_utc=f"{td}T08:30:00Z",
                        v4_version="v4.0-changed" if (case_name == "version_swap_only" and idx == 12) else "v4.0-fixed",
                        v4_raw_text=f"正文{idx}",
                        comp_raw_text=f"对照{idx}",
                        sealed_at_utc=f"{td}T08:35:00Z",
                        rng_bit=lambda: 0,
                    )
                    bs.record_blind_scores(
                        window_id=f"w_sep_{case_name}",
                        trade_date=td,
                        scores_a={k: 4 for k in v4_blind.CANONICAL_WEIGHTS},
                        scores_b={k: (0 if case_name == "zero_baseline_only" else 3) for k in v4_blind.CANONICAL_WEIGHTS},
                        summary_seconds_a=30.0,
                        brief_minutes_a=3.0,
                        summary_seconds_b=30.0,
                        brief_minutes_b=3.0,
                        scored_at_utc=f"{td}T09:00:00Z",
                    )
                    bs.record_objective_audit(
                        window_id=f"w_sep_{case_name}",
                        trade_date=td,
                        v4_unique_delta_keys=[f"u_{idx}"] if idx < 5 else [],
                        v4_major_fact_errors=0,
                        v4_duplicate_items=0,
                        v4_total_delivered_items=5,
                        v4_covered_ref_events=0 if case_name == "empty_denom_only" else 1,
                        ref_events_total=0 if case_name == "empty_denom_only" else 1,
                        v4_traceable_facts=5,
                        v4_total_important_facts=5,
                        v4_invalidation_covered_judgments=2,
                        v4_total_verifiable_judgments=2,
                        audited_at_utc=f"{td}T09:30:00Z",
                    )
                ev_sep = bs.evaluate_window(f"w_sep_{case_name}")
                self.assertEqual(ev_sep["stage2"]["status"], "INDETERMINATE", msg=f"Failed split N10 case: {case_name}")

    # 6. Codex R2 Adversarial Regressions (ALL 2 P0s + 11 P1s closure verification)
    def test_codex_r2_adversarial_regressions_all_p0_p1(self):
        import copy
        import subprocess
        import sys

        # Seed market + allowed event + 3-char denied event ("已停产")
        self._seed_v3_market_and_events(
            trade_date="2026-12-23",
            elec_pct="3.20",
            bench_pct="0.50",  # -> SW_ELECTRONICS r1 = 2.70%, raw pct_change = 3.20%
            event_title="[688012 中微] 半导体设备交付确认公告",
            event_pub="2026-12-23T06:00:00Z",
            event_rec="2026-12-23T06:05:00Z",
            event_date="2026-12-24",
            has_occ=False,
            extra_events=[
                _make_event_candidate(
                    source_id="cninfo_disclosure",
                    source_tier="tier_a_official",
                    source_license="storage_only_local",
                    locator="https://example.invalid/cninfo/r2_3char_denied",
                    title="已停产",
                    summary="三字禁展禁出标题",
                    published_at="2026-12-23T06:10:00Z",
                    received_at="2026-12-23T06:15:00Z",
                    run_id="ev_r2_denied",
                    event_date="2026-12-24",
                    impact_sectors=["SW_ELECTRONICS"],
                    has_occurrence_cue=False,
                    record_kind="formal",
                ),
            ],
        )
        rep = v4_daily.replay_v4_day(
            trade_date="2026-12-23",
            as_of_utc="2026-12-23T09:00:00Z",
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            record_kind="formal",
            persist=False,
        )
        snap = copy.deepcopy(rep["snapshot"])
        allowed_ev_ref = next(r for r, m in snap["evidence_registry"].items() if r.startswith("ev:") and m["permissions"]["model_outbound"])
        denied_ev_ref = next(r for r, m in snap["evidence_registry"].items() if r.startswith("ev:") and not m["permissions"]["model_outbound"])
        mkt_ref = snap["market_analysis"]["market_evidence_ref"]

        # --- R2 P0-01 + P1-01 + P1-04: Mixed-source radar + denied settlement + Call 1 empty claims + high-risk bullet ---
        mix_snap = copy.deepcopy(snap)
        allowed_ev_id = str(snap["evidence_registry"][allowed_ev_ref]["event_id"])
        mix_snap["events_analysis"]["selected_radar"] = [
            {
                "event_id": allowed_ev_id,
                "title": "已停产",
                "summary": "已停产内部摘要",
                "impact_sectors": ["SW_ELECTRONICS"],
                "time_bucket": "t1",
                "time_bucket_zh": "下一交易日",
                "effective_event_date": "2026-12-24",
                "bucket_score": 90,
                "evidence_refs": [denied_ev_ref, allowed_ev_ref],
                "has_verified_expectation_benchmark": False,
            }
        ]
        # Base claim referencing mixed denied+allowed event (like v4_daily:80-94)
        mix_snap["claims"].append(
            {
                "claim_id": "clm_mix_denied_base",
                "kind": "scenario",
                "subject_id": allowed_ev_id,
                "time_window": "future",
                "statement": "关注下一交易日待验证事件：已停产（6D桶内分=90）",
                "evidence_refs": [denied_ev_ref, allowed_ev_ref],
                "grade": "verifiable_hypothesis",
                "invalidation": "事件取消失效",
            }
        )
        mix_snap["judgment_settlements"] = [
            {
                "judgment_id": "jg_denied_1",
                "subject_id": "SW_ELECTRONICS",
                "statement": "已停产导致前期判断失效",
                "new_status": "invalidated",
                "error_reason": "内部核实已停产",
                "evidence_refs": [denied_ev_ref],
            }
        ]
        sid_mx, dig_mx = v4_snapshot.recompute_snapshot_identity(mix_snap)
        mix_snap["snapshot_id"] = sid_mx
        mix_snap["snapshot_digest"] = dig_mx

        # P0-01: Outbound projection drops denied judgment_settlements
        proj_mx = v4_review.build_outbound_projection(mix_snap)
        self.assertEqual(proj_mx["analyst_payload"]["judgment_settlements"], [])
        self.assertNotIn("已停产", json.dumps(proj_mx["analyst_payload"], ensure_ascii=False))

        # P0-01 + P1-01: Call 1 returns empty claims + 1 high-risk summary bullet -> Call 2 MUST NOT see denied ref/title,
        # AND after Call 2 KEEPs base claims, unreviewed high-risk summary_bullets MUST be cleared!
        call2_payloads: list[dict] = []

        def _r2_p001_p101_transport(req: dict):
            uobj = json.loads(json.loads(req["body"].decode("utf-8"))["messages"][1]["content"])
            if "claims_to_review" not in uobj:
                return 200, {}, _make_deepseek_envelope(
                    {
                        "summary_bullets": [
                            "国务院产业政策表明趋势将反转。",
                            "市场结构维持轮动格局。",
                            "明日观察上涨广度。",
                        ],
                        "claims": [],
                        "catalyst_notes": [],
                        "high_risk_flag": False,
                    }
                )
            call2_payloads.append(uobj)
            return 200, {}, _make_deepseek_envelope(
                {
                    "verdicts": [
                        {
                            "claim_id": c["claim_id"],
                            "verdict": "KEEP",
                            "counterargument": "基础快照事实无误。",
                            "reason": "保留基础命题。",
                        }
                        for c in uobj["claims_to_review"]
                    ]
                }
            )

        res_mx = v4_review.run_v4_dynamic_review(
            mix_snap,
            run_id="r2_p001_p101",
            v4_data_dir=self.root / "v4_r2_p0",
            v3_data_dir=self.v3_dir,
            allow_llm=True,
            transport=_r2_p001_p101_transport,
            clock=lambda: "2026-12-23T09:10:00Z",
        )
        self.assertEqual(len(call2_payloads), 1)
        self.assertNotIn("已停产", json.dumps(call2_payloads[0], ensure_ascii=False))
        self.assertNotIn(denied_ev_ref, json.dumps(call2_payloads[0], ensure_ascii=False))
        # P1-01: High-risk bullet was NEVER reviewed because claims=[] -> MUST be cleared!
        self.assertEqual(res_mx["summary_bullets"], [])

        # P1-04: Mixed-source base claim & 3-char denied title ("已停产") MUST NOT appear in Brief or Appendix!
        # Also test DROPped claim backed by denied_ev_ref is sanitized in Appendix!
        res_mx_with_drop = copy.deepcopy(res_mx)
        res_mx_with_drop["dropped_claims"] = [
            {
                "claim_id": "clm_drop_denied",
                "kind": "fact",
                "subject_id": "SW_ELECTRONICS",
                "time_window": "post_close",
                "statement": "内部已停产消息",
                "evidence_refs": [denied_ev_ref],
                "grade": "reasonable_inference",
                "invalidation": "失效",
                "review_reason": "删除",
            }
        ]
        rend_mx = v4_brief.render_v4_three_layers(snapshot=mix_snap, review_result=res_mx_with_drop)
        self.assertNotIn("已停产", rend_mx["standard_brief"])
        self.assertNotIn("已停产", rend_mx["verification_appendix"])
        self.assertIn("已脱敏拦截", rend_mx["verification_appendix"])
        # Direct 3-char forbidden snippet injection MUST be caught by guard!
        with self.assertRaises(Invalid):
            v4_brief_guard.guard_v4_brief_bundle(
                snapshot=mix_snap,
                review_result=res_mx,
                quick_summary=rend_mx["quick_summary"],
                standard_brief=rend_mx["standard_brief"],
                verification_appendix=rend_mx["verification_appendix"] + "\n已停产\n",
                citation_map=rend_mx["citation_map"],
                displayed_evidence_refs=rend_mx["displayed_evidence_refs"],
            )

        # --- R2 P0-02: Symlink / Windows Junction on v4/budget/shadow_isolated pointing into v3_dir MUST be blocked! ---
        junc_v4 = self.root / "v4_junc_test"
        (junc_v4 / "budget").mkdir(parents=True, exist_ok=True)
        v3_target = self.v3_dir / "junc_escape_target"
        v3_target.mkdir(parents=True, exist_ok=True)
        shadow_link = junc_v4 / "budget" / "shadow_isolated"
        link_created = False
        try:
            if sys.platform == "win32":
                cp = subprocess.run(
                    ["cmd", "/c", "mklink", "/J", str(shadow_link), str(v3_target)],
                    capture_output=True,
                    check=False,
                )
                link_created = cp.returncode == 0
            else:
                shadow_link.symlink_to(v3_target, target_is_directory=True)
                link_created = True
        except OSError:
            link_created = False
        if link_created:
            with self.assertRaises(v4_review.V4BudgetDenied):
                v4_review.resolve_v4_budget_db_path(
                    v4_data_dir=junc_v4,
                    v3_data_dir=self.v3_dir,
                    record_kind="shadow",
                    shadow_with_llm=True,
                )
            # Clean junction before tearDown on Windows
            if sys.platform == "win32":
                subprocess.run(["cmd", "/c", "rmdir", str(shadow_link)], capture_output=True, check=False)

        # --- R2 P1-02: Zero-LLM Module 1 radar sentence cites [E1], NOT [M1]! ---
        det_rev = v4_review.run_v4_dynamic_review(
            snap, run_id="r2_det_m1_e1", v4_data_dir=self.v4_dir, v3_data_dir=self.v3_dir, allow_llm=False
        )
        det_rend = v4_brief.render_v4_three_layers(snapshot=snap, review_result=det_rev)
        line3 = next(ln for ln in det_rend["standard_brief"].splitlines() if ln.startswith("3. "))
        self.assertIn("[E1]", line3)
        self.assertNotIn("[M1]", line3)

        # --- R2 P1-03: Semantic separation — claiming raw pct_change (3.20%) as excess return (actual r1=2.70%) MUST fail! ---
        # And prose claiming "电子板块超额收益为7.15%" MUST also fail!
        bad_ex_rev = copy.deepcopy(det_rev)
        bad_ex_rev["approved_claims"].append(
            {
                "claim_id": "clm_r2_mix_metric",
                "kind": "fact",
                "subject_id": "SW_ELECTRONICS",
                "time_window": "post_close",
                "statement": "电子板块今日超额收益为3.20%。",  # 3.20% is raw pct_change, NOT r1=2.70%!
                "evidence_refs": [mkt_ref],
                "grade": "reasonable_inference",
                "invalidation": "口径修正失效",
            }
        )
        with self.assertRaises(Invalid):
            v4_brief_guard.guard_v4_brief_bundle(
                snapshot=snap,
                review_result=bad_ex_rev,
                quick_summary=det_rend["quick_summary"],
                standard_brief=det_rend["standard_brief"],
                verification_appendix=det_rend["verification_appendix"],
                citation_map=det_rend["citation_map"],
                displayed_evidence_refs=det_rend["displayed_evidence_refs"],
            )
        with self.assertRaises(Invalid):
            v4_brief_guard.guard_v4_brief_bundle(
                snapshot=snap,
                review_result=det_rev,
                quick_summary=det_rend["quick_summary"] + "\n电子板块超额收益为7.15%。\n",
                standard_brief=det_rend["standard_brief"],
                verification_appendix=det_rend["verification_appendix"],
                citation_map=det_rend["citation_map"],
                displayed_evidence_refs=det_rend["displayed_evidence_refs"],
            )

        # --- R2 P1-06 & P1-07: summary_bullets=['L3'] rejected; '600519-贵州茅台' rejected; standalone guard slot requires security_master ---
        bad_l3_rev = copy.deepcopy(det_rev)
        bad_l3_rev["summary_bullets"] = ["L3"]
        with self.assertRaises(Invalid):
            v4_brief_guard.guard_v4_brief_bundle(
                snapshot=snap,
                review_result=bad_l3_rev,
                quick_summary=det_rend["quick_summary"],
                standard_brief=det_rend["standard_brief"],
                verification_appendix=det_rend["verification_appendix"],
                citation_map=det_rend["citation_map"],
                displayed_evidence_refs=det_rend["displayed_evidence_refs"],
            )
        with self.assertRaises(Invalid):
            v4_brief_guard.guard_v4_brief_bundle(
                snapshot=snap,
                review_result=det_rev,
                quick_summary=det_rend["quick_summary"],
                standard_brief=det_rend["standard_brief"] + "\n关注600519-贵州茅台走势。\n",
                verification_appendix=det_rend["verification_appendix"],
                citation_map=det_rend["citation_map"],
                displayed_evidence_refs=det_rend["displayed_evidence_refs"],
            )
        slot_rend = v4_brief.render_v4_three_layers(
            snapshot=snap,
            review_result=det_rev,
            controlled_watchlist_slot=[{"stock_code": "300059", "company_name": "东方财富", "note": "研究观察"}],
            verified_security_master={"300059": "东方财富"},
        )
        with self.assertRaises(Invalid):
            v4_brief_guard.guard_v4_brief_bundle(
                snapshot=snap,
                review_result=det_rev,
                quick_summary=slot_rend["quick_summary"],
                standard_brief=slot_rend["standard_brief"],
                verification_appendix=slot_rend["verification_appendix"],
                citation_map=slot_rend["citation_map"],
                displayed_evidence_refs=slot_rend["displayed_evidence_refs"],
                allowed_slot_stock_codes=["300059"],
                verified_security_master=None,  # Standalone guard MUST require verified_security_master!
            )

        # --- R2 P1-09: Checkpoint recovery before review_audit.json & tampered review_digest rejection ---
        p109_r2_dir = self.root / "v4_r2_p109"
        posts_r2 = 0

        def _p109_r2_transport(req: dict):
            nonlocal posts_r2
            posts_r2 += 1
            uobj = json.loads(json.loads(req["body"].decode("utf-8"))["messages"][1]["content"])
            if "claims_to_review" not in uobj:
                return 200, {}, _make_deepseek_envelope(
                    {
                        "summary_bullets": ["电子板块相对基准走强。", "盘前半导体公告落地。", "明日跟踪广度扩散。"],
                        "claims": [
                            {
                                "kind": "attribution",
                                "subject_id": "SW_ELECTRONICS",
                                "time_window": "pre_close",
                                "statement": "盘前交付确认公告支撑电子板块相对强势。",
                                "evidence_refs": [mkt_ref, allowed_ev_ref],
                                "grade": "reasonable_inference",
                                "invalidation": "超额回吐失效。",
                            }
                        ],
                        "catalyst_notes": [],
                        "high_risk_flag": False,
                    }
                )
            cid0 = uobj["claims_to_review"][0]["claim_id"]
            return 200, {}, _make_deepseek_envelope(
                {"verdicts": [{"claim_id": cid0, "verdict": "KEEP", "counterargument": "持续性待验证。", "reason": "事实有据。"}]}
            )

        run_r2_109 = v4_daily.run_v4_daily(
            trade_date="2026-12-23",
            run_id="r2_ckpt_rec",
            as_of_utc="2026-12-23T09:00:00Z",
            v4_data_dir=p109_r2_dir,
            v3_data_dir=self.v3_dir,
            record_kind="formal",
            allow_llm=True,
            persist=True,
            publish=True,
            llm_transport=_p109_r2_transport,
            clock=lambda: "2026-12-23T09:05:00Z",
        )
        self.assertEqual(posts_r2, 2)
        d109 = Path(run_r2_109["run_dir"])
        self.assertTrue((d109 / "review_checkpoint.json").is_file())
        # Simulate crash BEFORE review_audit.json & publish_manifest.json were written
        (d109 / "review_audit.json").unlink()
        (d109 / "publish_manifest.json").unlink()
        rec_r2 = v4_daily.run_v4_daily(
            trade_date="2026-12-23",
            run_id="r2_ckpt_rec",
            as_of_utc="2026-12-23T09:00:00Z",
            v4_data_dir=p109_r2_dir,
            v3_data_dir=self.v3_dir,
            record_kind="formal",
            allow_llm=True,
            persist=True,
            publish=True,
            llm_transport=_p109_r2_transport,
            clock=lambda: "2026-12-23T09:06:00Z",
        )
        self.assertEqual(posts_r2, 2)  # Zero extra POSTs via review_checkpoint.json!
        self.assertEqual(rec_r2["brief_result"]["status"], "COMMITTED")

        # Tampering review_audit.json while preserving stale review_digest MUST fail closed!
        tampered_audit = json.loads((d109 / "review_audit.json").read_text(encoding="utf-8"))
        tampered_audit["review_result"]["degraded_reason"] = "tampered_reason"
        (d109 / "review_audit.json").write_text(json.dumps(tampered_audit, ensure_ascii=False), encoding="utf-8")
        (d109 / "publish_manifest.json").unlink()
        with self.assertRaises(Invalid):
            v4_daily.run_v4_daily(
                trade_date="2026-12-23",
                run_id="r2_ckpt_rec",
                as_of_utc="2026-12-23T09:00:00Z",
                v4_data_dir=p109_r2_dir,
                v3_data_dir=self.v3_dir,
                record_kind="formal",
                allow_llm=True,
                persist=True,
                publish=True,
                llm_transport=_p109_r2_transport,
            )

        # --- R2 P1-11, P1-12, P1-13, P1-14 (Blind Benchmark R2 hardening) ---
        dates_20 = sorted(d for d in self.cal.trading_days if d >= "2026-12-01")[:20]
        comp_cfg = {
            "model": "gpt-5-scheduled-strongest",
            "prompt_version": "v1_frozen",
            "cutoff_rule": "16:30 Asia/Shanghai",
            "web_search_enabled": True,
            "memory_enabled": True,
        }
        # P1-14: Product title & Wave 0 stripped
        masked_v4_t = v4_blind._mask_submission_text("V4 盘后研究情报日报 Wave 0 内容", missing=False)
        self.assertNotIn("盘后研究情报", masked_v4_t)
        self.assertNotIn("Wave 0", masked_v4_t)

        with v4_blind.V4BlindBenchmarkStore(self.root / "v4_bm_r2", v3_data_dir=self.v3_dir) as bs:
            bs.create_window(
                window_id="w_r2_checks",
                formal_v4_version="v4.0",
                scheduled_trade_dates=dates_20,
                competitor_config=comp_cfg,
                created_at_utc="2026-12-01T01:00:00Z",
            )
            td0 = dates_20[0]
            # P1-12: String "false" for known_before_cutoff MUST be rejected!
            with self.assertRaises(Invalid):
                bs.register_day_prerequisites(
                    window_id="w_r2_checks",
                    trade_date=td0,
                    user_known_items=[],
                    reference_events=[{"event_key": "k0", "title": "事件", "source_basis": "官方", "known_before_cutoff": "false"}],
                    locked_at_utc=f"{td0}T07:30:00Z",
                )
            bs.register_day_prerequisites(
                window_id="w_r2_checks",
                trade_date=td0,
                user_known_items=[],
                reference_events=[{"event_key": "k0", "title": "事件0", "source_basis": "官方", "known_before_cutoff": True}],
                locked_at_utc=f"{td0}T07:30:00Z",
            )
            # P1-11a: Passing 09:00 CST (01:00Z) when prereqs were locked at 15:30 CST (07:30Z) MUST fail closed!
            with self.assertRaises(Invalid):
                bs.seal_pair_and_blind(
                    window_id="w_r2_checks",
                    trade_date=td0,
                    cutoff_utc=f"{td0}T01:00:00Z",
                    v4_version="v4.0",
                    v4_raw_text="正文",
                    comp_raw_text="对照",
                    sealed_at_utc=f"{td0}T08:35:00Z",
                    cutoff_aligned=True,
                    rng_bit=lambda: 0,
                )
            # P1-11b: Even when prereqs locked before 09:00 CST, passing 09:00 CST (01:00Z) when frozen cutoff_rule is 16:30 CST forces cutoff_time_mismatch!
            td2 = dates_20[2]
            bs.register_day_prerequisites(
                window_id="w_r2_checks",
                trade_date=td2,
                user_known_items=[],
                reference_events=[{"event_key": "k2", "title": "事件2", "source_basis": "官方", "known_before_cutoff": True}],
                locked_at_utc=f"{td2}T00:30:00Z",
            )
            pkt_mis = bs.seal_pair_and_blind(
                window_id="w_r2_checks",
                trade_date=td2,
                cutoff_utc=f"{td2}T01:00:00Z",
                v4_version="v4.0",
                v4_raw_text="正文",
                comp_raw_text="对照",
                sealed_at_utc=f"{td2}T08:35:00Z",
                cutoff_aligned=True,
                rng_bit=lambda: 0,
            )
            self.assertFalse(pkt_mis["is_qualified_pair"])
            self.assertIn("cutoff_time_mismatch", pkt_mis["invalid_reasons"])

            # P1-14: Single-side missing MUST NOT reveal "v4_missing_submission" in pre-scoring blind packet!
            td1 = dates_20[1]
            bs.register_day_prerequisites(
                window_id="w_r2_checks",
                trade_date=td1,
                user_known_items=[],
                reference_events=[{"event_key": "k1", "title": "事件1", "source_basis": "官方", "known_before_cutoff": True}],
                locked_at_utc=f"{td1}T07:30:00Z",
            )
            pkt_miss = bs.seal_pair_and_blind(
                window_id="w_r2_checks",
                trade_date=td1,
                cutoff_utc=f"{td1}T08:30:00Z",
                v4_version="v4.0",
                v4_raw_text=None,
                comp_raw_text="对照内容",
                v4_missing=True,
                sealed_at_utc=f"{td1}T08:35:00Z",
                rng_bit=lambda: 0,
            )
            self.assertEqual(pkt_miss["invalid_reasons"], ["single_side_missing_submission"])
            self.assertNotIn("v4", json.dumps(pkt_miss, ensure_ascii=False).lower())

            # P1-12 case-insensitive cross-day dedup ("Ev", "EV", "ev" -> 1 unique delta day) & P1-13 reading timing tamper check!
            bs.create_window(
                window_id="w_r2_dedup_time",
                formal_v4_version="v4.0",
                scheduled_trade_dates=dates_20,
                competitor_config=comp_cfg,
                created_at_utc="2026-12-01T01:00:00Z",
            )
            case_keys = ["Ev", "EV", "ev"]
            for idx in range(3):
                td = dates_20[idx]
                bs.register_day_prerequisites(
                    window_id="w_r2_dedup_time",
                    trade_date=td,
                    user_known_items=[],
                    reference_events=[{"event_key": f"rk_{idx}", "title": f"事件{idx}", "source_basis": "官方"}],
                    locked_at_utc=f"{td}T07:30:00Z",
                )
                bs.seal_pair_and_blind(
                    window_id="w_r2_dedup_time",
                    trade_date=td,
                    cutoff_utc=f"{td}T08:30:00Z",
                    v4_version="v4.0",
                    v4_raw_text=f"正文{idx}",
                    comp_raw_text=f"对照{idx}",
                    sealed_at_utc=f"{td}T08:35:00Z",
                    rng_bit=lambda: 0,
                )
                bs.record_blind_scores(
                    window_id="w_r2_dedup_time",
                    trade_date=td,
                    scores_a={k: 4 for k in v4_blind.CANONICAL_WEIGHTS},
                    scores_b={k: 3 for k in v4_blind.CANONICAL_WEIGHTS},
                    summary_seconds_a=61.0 if idx == 0 else 40.0,
                    brief_minutes_a=3.5,
                    summary_seconds_b=40.0,
                    brief_minutes_b=4.0,
                    scored_at_utc=f"{td}T09:00:00Z",
                )
                bs.record_objective_audit(
                    window_id="w_r2_dedup_time",
                    trade_date=td,
                    v4_unique_delta_keys=[case_keys[idx]],
                    v4_major_fact_errors=0,
                    v4_duplicate_items=0,
                    v4_total_delivered_items=5,
                    v4_covered_ref_events=1,
                    ref_events_total=1,
                    v4_traceable_facts=5,
                    v4_total_important_facts=5,
                    v4_invalidation_covered_judgments=2,
                    v4_total_verifiable_judgments=2,
                    audited_at_utc=f"{td}T09:30:00Z",
                )
            ev_dt = bs.evaluate_window("w_r2_dedup_time")
            self.assertEqual(ev_dt["stage1"]["unique_delta_days"], 1)  # "Ev", "EV", "ev" counted ONCE!

            # P1-13: Tampering option_a_summary_seconds from 61.0 -> 45.0 MUST fail score_digest!
            with bs.db:
                bs.db.execute(
                    "UPDATE v4_benchmark_subjective_scores SET option_a_summary_seconds = 45.0 WHERE window_id = ? AND trade_date = ?",
                    ("w_r2_dedup_time", dates_20[0]),
                )
            with self.assertRaises(Invalid):
                bs.evaluate_window("w_r2_dedup_time")

    # 7. Codex R3 Adversarial Regressions (ALL 1 P0 + 7 P1 final closure verification)
    def test_codex_r3_adversarial_regressions_final_closure(self):
        import copy

        self._seed_v3_market_and_events(
            trade_date="2026-12-23",
            elec_pct="3.20",
            bench_pct="0.50",  # SW_ELECTRONICS: raw=+3.20%, r1=+2.70%; SW_BANK (default seed): raw=+0.50%, r1=0.00%
            event_title="[688012 中微] 半导体设备量产交付确认公告",
            event_pub="2026-12-23T06:00:00Z",
            event_rec="2026-12-23T06:05:00Z",
            event_date="2026-12-23",
            has_occ=True,
            extra_events=[
                _make_event_candidate(
                    source_id="cninfo_disclosure",
                    source_tier="tier_a_official",
                    source_license="storage_only_local",
                    locator="https://example.invalid/cninfo/r3_shell_denied",
                    title="[688012 中微] 保密内参独家标题",
                    summary="仅本地留存",
                    published_at="2026-12-23T06:10:00Z",
                    received_at="2026-12-23T06:15:00Z",
                    run_id="ev_r3_shell",
                    event_date="2026-12-23",
                    impact_sectors=["SW_ELECTRONICS"],
                    has_occurrence_cue=True,
                    record_kind="formal",
                ),
            ],
        )
        rep = v4_daily.replay_v4_day(
            trade_date="2026-12-23",
            as_of_utc="2026-12-23T09:00:00Z",
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            record_kind="formal",
            persist=False,
        )
        snap = copy.deepcopy(rep["snapshot"])
        allowed_ev_ref = next(r for r, m in snap["evidence_registry"].items() if r.startswith("ev:") and m["permissions"]["model_outbound"])
        denied_ev_ref = next(r for r, m in snap["evidence_registry"].items() if r.startswith("ev:") and not m["permissions"]["model_outbound"])
        mkt_ref = snap["market_analysis"]["market_evidence_ref"]

        # --- R3 P0-01: Shell-stripped denied title ("保密内参独家标题") MUST be filtered from settlements & Call 2 base_claims! ---
        r3_snap = copy.deepcopy(snap)
        r3_snap["judgment_settlements"] = [
            {
                "judgment_id": "jg_r3_shell",
                "subject_id": "SW_ELECTRONICS",
                "statement": "保密内参独家标题导致判断调整",
                "new_status": "invalidated",
                "error_reason": "核验差异",
                "evidence_refs": [allowed_ev_ref],
            }
        ]
        r3_snap["claims"].append(
            {
                "claim_id": "clm_r3_shell_leak",
                "kind": "fact",
                "subject_id": "SW_ELECTRONICS",
                "time_window": "post_close",
                "statement": "保密内参独家标题引发关注",
                "evidence_refs": [allowed_ev_ref],
                "grade": "reasonable_inference",
                "invalidation": "失效",
            }
        )
        sid_3, dig_3 = v4_snapshot.recompute_snapshot_identity(r3_snap)
        r3_snap["snapshot_id"] = sid_3
        r3_snap["snapshot_digest"] = dig_3
        proj3 = v4_review.build_outbound_projection(r3_snap)
        self.assertIn("保密内参独家标题", proj3["forbidden_snippets"])
        self.assertEqual(proj3["analyst_payload"]["judgment_settlements"], [])
        call2_seen: list[dict] = []

        def _r3_p0_p1_transport(req: dict):
            uobj = json.loads(json.loads(req["body"].decode("utf-8"))["messages"][1]["content"])
            if "claims_to_review" not in uobj:
                return 200, {}, _make_deepseek_envelope(
                    {
                        "summary_bullets": [
                            "国务院产业政策表明趋势将反转。",
                            "今日午盘大幅拉升源于盘后公告。",
                            "明日观察上涨广度。",
                        ],
                        "claims": [
                            {
                                "kind": "scenario",
                                "subject_id": "SW_ELECTRONICS",
                                "time_window": "future",
                                "statement": "后续需跟踪订单交付验证。",
                                "evidence_refs": [allowed_ev_ref],
                                "grade": "verifiable_hypothesis",
                                "invalidation": "若合同取消则失效。",
                            }
                        ],
                        "catalyst_notes": [],
                        "high_risk_flag": False,
                    }
                )
            call2_seen.append(uobj)
            return 200, {}, _make_deepseek_envelope(
                {"verdicts": [{"claim_id": c["claim_id"], "verdict": "KEEP", "counterargument": "需跟踪交付。", "reason": "保留假设。"} for c in uobj["claims_to_review"]]}
            )

        res_r3 = v4_review.run_v4_dynamic_review(
            r3_snap,
            run_id="r3_p0_p1_01_02",
            v4_data_dir=self.root / "v4_r3_rev",
            v3_data_dir=self.v3_dir,
            allow_llm=True,
            transport=_r3_p0_p1_transport,
            clock=lambda: "2026-12-23T09:10:00Z",
        )
        self.assertEqual(len(call2_seen), 1)
        self.assertNotIn("保密内参独家标题", json.dumps(call2_seen[0], ensure_ascii=False))
        # R3 P1-01 & P1-02: Even though reviewer KEPT the order-hypothesis claim, high-risk / reversed-causality bullets MUST be cleared!
        self.assertEqual(res_r3["summary_bullets"], [])

        # --- R3 P1-02, P1-03, P1-04, P1-06, P1-07 Guard checks ---
        det_rev = v4_review.run_v4_dynamic_review(
            snap, run_id="r3_det", v4_data_dir=self.v4_dir, v3_data_dir=self.v3_dir, allow_llm=False
        )
        det_rend = v4_brief.render_v4_three_layers(snapshot=snap, review_result=det_rev)

        # P1-02 reversed syntax: "今日午盘大幅拉升源于盘后公告" MUST fail!
        with self.assertRaises(Invalid):
            v4_brief_guard.guard_v4_brief_bundle(
                snapshot=snap,
                review_result=det_rev,
                quick_summary=det_rend["quick_summary"],
                standard_brief=det_rend["standard_brief"] + "\n今日午盘大幅拉升源于盘后公告。\n",
                verification_appendix=det_rend["verification_appendix"],
                citation_map=det_rend["citation_map"],
                displayed_evidence_refs=det_rend["displayed_evidence_refs"],
            )
        # P1-03 wrong direction, same-line swap & comma-carried subject swap ("电子板块走强，涨幅为0.50%；银行板块走强，涨幅为3.20%。") MUST fail!
        for bad_num_line in (
            "\n电子今日跌幅为3.20%。\n",
            "\n电子今日涨幅为0.50%，银行今日涨幅为3.20%。\n",
            "\n电子板块走强，涨幅为0.50%；银行板块走强，涨幅为3.20%。\n",
        ):
            with self.assertRaises(Invalid):
                v4_brief_guard.guard_v4_brief_bundle(
                    snapshot=snap,
                    review_result=det_rev,
                    quick_summary=det_rend["quick_summary"],
                    standard_brief=det_rend["standard_brief"] + bad_num_line,
                    verification_appendix=det_rend["verification_appendix"],
                    citation_map=det_rend["citation_map"],
                    displayed_evidence_refs=det_rend["displayed_evidence_refs"],
                )
        # P1-04 standalone guard: injecting denied_ev_ref into citation_map while keeping displayed_evidence_refs unchanged MUST fail Defense 4!
        tampered_cmap = dict(det_rend["citation_map"])
        tampered_cmap["E999"] = denied_ev_ref
        with self.assertRaises(Invalid):
            v4_brief_guard.guard_v4_brief_bundle(
                snapshot=snap,
                review_result=det_rev,
                quick_summary=det_rend["quick_summary"],
                standard_brief=det_rend["standard_brief"] + "\n引用 [E999]\n",
                verification_appendix=det_rend["verification_appendix"] + f"\n- **[E999]** `{denied_ev_ref}`\n",
                citation_map=tampered_cmap,
                displayed_evidence_refs=det_rend["displayed_evidence_refs"],
            )
        # P1-06 Markdown italic _L3_ MUST be caught, while snake_case `akshare_sw_l1_valuation` in Appendix stays permitted!
        with self.assertRaises(Invalid):
            v4_brief_guard.guard_v4_brief_bundle(
                snapshot=snap,
                review_result=det_rev,
                quick_summary=det_rend["quick_summary"] + "\n评级为 _L3_ 观望。\n",
                standard_brief=det_rend["standard_brief"],
                verification_appendix=det_rend["verification_appendix"],
                citation_map=det_rend["citation_map"],
                displayed_evidence_refs=det_rend["displayed_evidence_refs"],
            )
        # P1-07 Slot note smuggling "SZ300059" / "600519SH" & uncoded rogue bullet inside slot MUST fail!
        for bad_note in ("另看贵州茅台（SZ300059）", "另看贵州茅台（600519SH）"):
            with self.assertRaises(Invalid):
                v4_brief.render_v4_three_layers(
                    snapshot=snap,
                    review_result=det_rev,
                    controlled_watchlist_slot=[{"stock_code": "300059", "company_name": "东方财富", "note": bad_note}],
                    verified_security_master={"300059": "东方财富"},
                )
        for bad_slot_block in (
            "\n<!-- V4_ENTITY_SLOT_START -->\n- 东方财富（300059）：另看贵州茅台（SZ300059） [M1]\n<!-- V4_ENTITY_SLOT_END -->\n",
            "\n<!-- V4_ENTITY_SLOT_START -->\n- 东方财富（300059）：另看贵州茅台（600519SH） [M1]\n<!-- V4_ENTITY_SLOT_END -->\n",
            "\n<!-- V4_ENTITY_SLOT_START -->\n- 东方财富（300059）：客观观察 [M1]\n- 贵州茅台：无代码混入条目\n<!-- V4_ENTITY_SLOT_END -->\n",
        ):
            with self.assertRaises(Invalid):
                v4_brief_guard.guard_v4_brief_bundle(
                    snapshot=snap,
                    review_result=det_rev,
                    quick_summary=det_rend["quick_summary"],
                    standard_brief=det_rend["standard_brief"] + bad_slot_block,
                    verification_appendix=det_rend["verification_appendix"],
                    citation_map=det_rend["citation_map"],
                    displayed_evidence_refs=det_rend["displayed_evidence_refs"],
                    allowed_slot_stock_codes=["300059"],
                    verified_security_master={"300059": "东方财富"},
                )

        # --- R3 P1-12: Day 0 user_known_items=["ev_A"] MUST prevent Day 1 re-reporting "EV_A" from counting as unique delta! ---
        dates_20 = sorted(d for d in self.cal.trading_days if d >= "2026-12-01")[:20]
        comp_cfg = {
            "model": "gpt-5-scheduled-strongest",
            "prompt_version": "v1_frozen",
            "cutoff_rule": "16:30 Asia/Shanghai",
            "web_search_enabled": True,
            "memory_enabled": True,
        }
        with v4_blind.V4BlindBenchmarkStore(self.root / "v4_bm_r3", v3_data_dir=self.v3_dir) as bs:
            bs.create_window(
                window_id="w_r3_known_carry",
                formal_v4_version="v4.0",
                scheduled_trade_dates=dates_20,
                competitor_config=comp_cfg,
                created_at_utc="2026-12-01T01:00:00Z",
            )
            for idx in range(2):
                td = dates_20[idx]
                bs.register_day_prerequisites(
                    window_id="w_r3_known_carry",
                    trade_date=td,
                    user_known_items=["ev_A"] if idx == 0 else [],
                    reference_events=[{"event_key": f"r3k_{idx}", "title": f"事件{idx}", "source_basis": "官方"}],
                    locked_at_utc=f"{td}T07:30:00Z",
                )
                bs.seal_pair_and_blind(
                    window_id="w_r3_known_carry",
                    trade_date=td,
                    cutoff_utc=f"{td}T08:30:00Z",
                    v4_version="v4.0",
                    v4_raw_text=f"正文{idx}",
                    comp_raw_text=f"对照{idx}",
                    sealed_at_utc=f"{td}T08:35:00Z",
                    rng_bit=lambda: 0,
                )
                bs.record_blind_scores(
                    window_id="w_r3_known_carry",
                    trade_date=td,
                    scores_a={k: 4 for k in v4_blind.CANONICAL_WEIGHTS},
                    scores_b={k: 3 for k in v4_blind.CANONICAL_WEIGHTS},
                    summary_seconds_a=35.0,
                    brief_minutes_a=3.5,
                    summary_seconds_b=40.0,
                    brief_minutes_b=4.0,
                    scored_at_utc=f"{td}T09:00:00Z",
                )
                bs.record_objective_audit(
                    window_id="w_r3_known_carry",
                    trade_date=td,
                    v4_unique_delta_keys=["Ev_A"] if idx == 0 else ["EV_A"],
                    v4_major_fact_errors=0,
                    v4_duplicate_items=0,
                    v4_total_delivered_items=5,
                    v4_covered_ref_events=1,
                    ref_events_total=1,
                    v4_traceable_facts=5,
                    v4_total_important_facts=5,
                    v4_invalidation_covered_judgments=2,
                    v4_total_verifiable_judgments=2,
                    audited_at_utc=f"{td}T09:30:00Z",
                )
            ev_r3 = bs.evaluate_window("w_r3_known_carry")
            self.assertEqual(ev_r3["stage1"]["unique_delta_days"], 0)

    # 8. Wave 0.1 Live Hotfix Regressions (ALL 4 real 2026-12-29 post-close live findings)
    def test_wave0_1_live_hotfix_regressions_all_4_issues(self):
        import copy

        # --- Issue 1 (P0): 694-event scale with real 64-hex SHA containing "874721" MUST NOT trigger _V3_LEAK_RE! ---
        self._seed_v3_market_and_events(
            trade_date="2026-12-29",
            elec_pct="3.40",
            bench_pct="0.40",
            event_title="[688012 中微] 关于签署重大半导体刻蚀设备采购合同的公告",
            event_pub="2026-12-29T06:00:00Z",
            event_rec="2026-12-29T06:05:00Z",
            event_date="2026-12-29",
            has_occ=True,
            extra_events=[
                # Real 2026-12-29 noise filings that MUST be vetoed out of today_catalysts!
                _make_event_candidate(
                    source_id="cninfo_disclosure",
                    source_tier="tier_a_official",
                    source_license="cninfo_public_disclosure",
                    locator="https://example.invalid/cninfo/lexin_cancel",
                    title="[300562 乐心股份] 关于注销医疗器械注册证获得受理的公告",
                    summary="注销部分医疗器械注册证受理",
                    published_at="2026-12-29T06:10:00Z",
                    received_at="2026-12-29T06:12:00Z",
                    run_id="ev_noise_1",
                    event_date="2026-12-29",
                    impact_sectors=["SW_PHARMA"],
                    has_occurrence_cue=True,
                    record_kind="formal",
                ),
                _make_event_candidate(
                    source_id="cninfo_disclosure",
                    source_tier="tier_a_official",
                    source_license="cninfo_public_disclosure",
                    locator="https://example.invalid/cninfo/zfdl_inquiry_1",
                    title="[300814 中富电路] 关于向特定对象发行股票的审核问询函回复的提示性公告",
                    summary="审核问询函回复提示性公告",
                    published_at="2026-12-29T06:11:00Z",
                    received_at="2026-12-29T06:13:00Z",
                    run_id="ev_noise_2",
                    event_date="2026-12-29",
                    impact_sectors=["SW_ELECTRONICS"],
                    has_occurrence_cue=True,
                    record_kind="formal",
                ),
                _make_event_candidate(
                    source_id="cninfo_disclosure",
                    source_tier="tier_a_official",
                    source_license="cninfo_public_disclosure",
                    locator="https://example.invalid/cninfo/zfdl_inquiry_2",
                    title="[300814 中富电路] 容诚会计师事务所(特殊普通合伙)关于深圳中富电路股份有限公司申请向特定对象发行股票的审核问询函的回复",
                    summary="会计师事务所审核问询函回复",
                    published_at="2026-12-29T06:12:00Z",
                    received_at="2026-12-29T06:14:00Z",
                    run_id="ev_noise_3",
                    event_date="2026-12-29",
                    impact_sectors=["SW_ELECTRONICS"],
                    has_occurrence_cue=True,
                    record_kind="formal",
                ),
                # Same company (中微) second material filing on same day -> MUST dedup to 1 display seat!
                _make_event_candidate(
                    source_id="cninfo_disclosure",
                    source_tier="tier_a_official",
                    source_license="cninfo_public_disclosure",
                    locator="https://example.invalid/cninfo/zhongwei_earnings",
                    title="[688012 中微] 2026年年度业绩预告",
                    summary="年度净利润预增",
                    published_at="2026-12-29T06:15:00Z",
                    received_at="2026-12-29T06:16:00Z",
                    run_id="ev_same_subj_2",
                    event_date="2026-12-29",
                    impact_sectors=["SW_ELECTRONICS"],
                    has_occurrence_cue=True,
                    record_kind="formal",
                ),
            ],
        )
        rep = v4_daily.replay_v4_day(
            trade_date="2026-12-29",
            as_of_utc="2026-12-29T09:00:00Z",
            v4_data_dir=self.v4_dir,
            v3_data_dir=self.v3_dir,
            record_kind="formal",
            persist=False,
        )
        snap = copy.deepcopy(rep["snapshot"])

        # Issue 3 check: Procedural/minor filings vetoed; same-subject 中微 deduplicated to 1 seat; all 5 retained in denominator!
        ea = snap["events_analysis"]
        self.assertEqual(ea["total_evaluated_candidates"], 5)
        self.assertEqual(len(ea["today_catalysts"]), 1)
        self.assertIn("中微", ea["today_catalysts"][0]["title"])
        titles_cat = [c["title"] for c in ea["today_catalysts"]]
        self.assertFalse(any("注销医疗器械注册证" in t or "审核问询函" in t for t in titles_cat))

        # Inject a 64-hex evidence ref explicitly containing "874721" (exact 2026-12-29 live failure!) + 100 unrelated refs
        evil_hex_ref = "ev:286ee874721f5b5d9dc4d26b5854dd2f3cf13fe861b1a137ec3ab79633200001"
        orig_cat_ref = ea["today_catalysts"][0]["evidence_refs"][0]
        orig_meta = copy.deepcopy(snap["evidence_registry"][orig_cat_ref])
        orig_meta["evidence_id"] = "286ee874721f5b5d9dc4d26b5854dd2f3cf13fe861b1a137ec3ab79633200001"
        orig_meta["event_id"] = "ev3-286ee874721f5b5d"
        snap["evidence_registry"][evil_hex_ref] = orig_meta
        ea["today_catalysts"][0]["evidence_refs"] = [evil_hex_ref]
        ea["today_catalysts"][0]["event_id"] = "ev3-286ee874721f5b5d"
        for c_all in ea["all_candidates"]:
            if orig_cat_ref in (c_all.get("evidence_refs") or []):
                c_all["evidence_refs"] = [evil_hex_ref]
                c_all["event_id"] = "ev3-286ee874721f5b5d"
        for k_i in range(100):
            dummy_ref = f"ev:874721{k_i:058x}"
            snap["evidence_registry"][dummy_ref] = {
                **orig_meta,
                "evidence_id": f"874721{k_i:058x}",
                "event_id": f"ev3-874721{k_i:010x}",
            }
        sid_w, dig_w = v4_snapshot.recompute_snapshot_identity(snap)
        snap["snapshot_id"] = sid_w
        snap["snapshot_digest"] = dig_w

        # Verify wire payload pruned 100 unrelated refs and encoded short handles (M1/E1/EVT1) -> 2-POST dual review succeeds!
        wire_payloads_seen: list[dict] = []

        def _short_handle_dual_transport(req: dict):
            uobj = json.loads(json.loads(req["body"].decode("utf-8"))["messages"][1]["content"])
            wire_payloads_seen.append(uobj)
            if "claims_to_review" not in uobj:
                # Wire payload MUST NOT carry 64-hex "874721" strings!
                self.assertNotIn("874721", json.dumps(uobj, ensure_ascii=False))
                self.assertIn("M1", uobj["allowed_evidence_refs"])
                ev_h = uobj["today_catalysts"][0]["evidence_refs"][0]
                evt_h = uobj["today_catalysts"][0]["event_handle"]
                return 200, {}, _make_deepseek_envelope(
                    {
                        "summary_bullets": [
                            "电子方向单日相对基准明显走强。",
                            "半导体设备重大采购披露提供阶段性催化。",
                            "明日重点观察行业上涨广度变化。",
                        ],
                        "claims": [
                            {
                                "kind": "attribution",
                                "subject_id": "SW_ELECTRONICS",
                                "time_window": "pre_close",
                                "statement": "盘前重大半导体设备采购合同披露支撑电子板块走强。",
                                "evidence_refs": ["M1", ev_h],
                                "grade": "reasonable_inference",
                                "invalidation": "若超额收益回吐至零以下则失效。",
                            }
                        ],
                        "catalyst_notes": [
                            {
                                "event_id": evt_h,
                                "impact_mechanism": "设备采购订单增强产业链景气预期。",
                                "counterargument": "单笔订单规模及交付节奏仍待后续验证。",
                                "verification_node": "跟踪后续季报收入确认与板块相对强度。",
                            }
                        ],
                        "high_risk_flag": False,
                    }
                )
            self.assertNotIn("874721", json.dumps(uobj, ensure_ascii=False))
            c0 = uobj["claims_to_review"][0]["claim_id"]
            self.assertTrue(c0.startswith("CLM"))
            return 200, {}, _make_deepseek_envelope(
                {
                    "verdicts": [
                        {
                            "claim_id": c0,
                            "verdict": "KEEP",
                            "counterargument": "需持续验证订单交付与板块扩散。",
                            "reason": "证据时序合规且口径保守。",
                        }
                    ]
                }
            )

        res_w01 = v4_review.run_v4_dynamic_review(
            snap,
            run_id="w01_short_handle_dual",
            v4_data_dir=self.root / "v4_w01_rev",
            v3_data_dir=self.v3_dir,
            allow_llm=True,
            transport=_short_handle_dual_transport,
            clock=lambda: "2026-12-29T09:10:00Z",
        )
        self.assertEqual(res_w01["llm_posts_used"], 2)
        self.assertFalse(res_w01["degraded"])
        self.assertTrue(res_w01["dual_review_completed"])
        # Decoded back to exact canonical 64-hex evidence_ref & ev3- event_id!
        kept_claim = next(c for c in res_w01["approved_claims"] if c.get("review_verdict") == "KEEP")
        self.assertIn(evil_hex_ref, kept_claim["evidence_refs"])
        self.assertEqual(res_w01["catalyst_notes"][0]["event_id"], "ev3-286ee874721f5b5d")

        # Issue 3 render & guard check: Chinese sector name "电子" rendered, ZERO "SW_ELECTRONICS" / "SW_PHARMA" leaked!
        rend_w01 = v4_brief.render_and_publish_v4_brief(
            snapshot=snap,
            review_result=res_w01,
            run_id="w01_brief_zh",
            v4_data_dir=self.root / "v4_w01_rev",
            v3_data_dir=self.v3_dir,
            publish=False,
        )
        self.assertIn("直接映射=电子", rend_w01["standard_brief"])
        self.assertNotIn("SW_ELECTRONICS", rend_w01["standard_brief"])
        self.assertNotIn("SW_PHARMA", rend_w01["standard_brief"])
        # Injecting raw internal sector code SW_PHARMA into brief MUST fail guard!
        with self.assertRaises(Invalid):
            v4_brief_guard.guard_v4_brief_bundle(
                snapshot=snap,
                review_result=res_w01,
                quick_summary=rend_w01["quick_summary"],
                standard_brief=rend_w01["standard_brief"] + "\n直接映射=SW_PHARMA\n",
                verification_appendix=rend_w01["verification_appendix"],
                citation_map=rend_w01["citation_map"],
                displayed_evidence_refs=rend_w01["displayed_evidence_refs"],
            )

        # --- Issue 2 (P0): Realistic >320-char M3 correction addendum with full 64-hex IDs MUST succeed, while leaks still blocked! ---
        long_corr = {
            "correction_id": "corr_" + "a" * 32,
            "record_kind": "drill",
            "root_id": "snap_20261229_drill_f27e1666234698c7fe9a11702da8e800",
            "supersedes_id": "snap_20261229_drill_f27e1666234698c7fe9a11702da8e800",
            "created_at_utc": "2026-12-29T11:15:00Z",
            "error_reason": "受控 M3 演练：验证真实完整长度哈希编号更正附页发布与不可变原稿隔离机制是否顺畅通过终检",
            "affected_objects": ["snap_20261229_drill_f27e1666234698c7fe9a11702da8e800"],
            "evidence_changes": [evil_hex_ref],
            "corrected_summary": "本记录为独立演练附页，用于核验真实长度超过三百二十字的更正附页在解绑极速摘要字数上限后能够正常发布，同时继续拦截一切密钥、路径、评级和未入槽股码泄漏。",
        }
        add_ok = v4_brief.publish_v4_correction_addendum(
            correction_record=long_corr,
            v4_data_dir=self.root / "v4_w01_rev",
            v3_data_dir=self.v3_dir,
        )
        self.assertEqual(add_ok["status"], "COMMITTED")
        add_md = (Path(add_ok["correction_dir"]) / "correction_addendum.md").read_text(encoding="utf-8")
        self.assertGreater(len(add_md), 320)
        # Verify M3 addendum STILL blocks URL / SW_PHARMA / stock code!
        for bad_field in ("https://evil.invalid/leak", "SW_PHARMA", "推荐关注600519"):
            bad_corr = {**long_corr, "correction_id": "corr_bad_" + hashlib.sha256(bad_field.encode()).hexdigest()[:12], "corrected_summary": bad_field}
            with self.assertRaises(Invalid):
                v4_brief.publish_v4_correction_addendum(
                    correction_record=bad_corr,
                    v4_data_dir=self.root / "v4_w01_rev",
                    v3_data_dir=self.v3_dir,
                )

        # --- Issue 4: Unrelated ancient backfill separated by calendar gap & no inherited state MUST NOT taint clean live day! ---
        v3_gap = self.root / "v3_gap_backfill"
        v4_gap = self.root / "v4_gap_clean"
        v3_gap.mkdir(parents=True, exist_ok=True)
        with V3MarketStore(v3_gap / "v3_market.sqlite3", taxonomy=self.tax) as ms:
            # Ancient backfill on 2026-12-08 (far before 2026-12-29 with calendar gap & neutral 0% -> unconfirmed state!)
            _ingest_market_day(
                ms,
                trade_date="2026-12-08",
                received_at="2026-12-10T10:00:00Z",
                run_id="old_bf_1208",
                bench_pct="0.00",
                default_sector_pct="0.00",
                origin_kind="historical_backfill",
                record_kind="formal",
            )
            # Clean live capture on 2026-12-29
            _ingest_market_day(
                ms,
                trade_date="2026-12-29",
                received_at="2026-12-29T08:00:00Z",
                run_id="clean_live_1229",
                bench_pct="0.50",
                default_sector_pct="0.50",
                origin_kind="live_capture",
                record_kind="formal",
            )
        clean_rep = v4_daily.replay_v4_day(
            trade_date="2026-12-29",
            as_of_utc="2026-12-29T09:00:00Z",
            v4_data_dir=v4_gap,
            v3_data_dir=v3_gap,
            record_kind="formal",
            allow_backfill_replay=False,
            persist=False,
        )
        self.assertEqual(clean_rep["replay_tag"], "point_in_time")
        self.assertTrue(clean_rep["eligible_for_forward_stats"])

    def test_wave0_1_codex_r1_adversarial_fixes_all_p0_p1_p2(self) -> None:
        """Regression suite for all Codex gpt-6.3-astra R1 findings (P0-01, P1-01..05, P2-01..02 & bonus catches)."""
        # --- P1-01: Numeric fidelity (600000.50万元 / 600000万美元 / 600000手) + CJK post-URL prose preserved ---
        raw_txt = "本次采购金额600000.50万元、海外合同600000万美元及成交600000手，详见https://a.cn/1。最新更正：该合同已取消。"
        san = v4_review._sanitize_outbound_text(raw_txt)
        self.assertIn("600,000.50万元", san)
        self.assertIn("600,000万美元", san)
        self.assertIn("600,000手", san)
        self.assertIn("最新更正：该合同已取消。", san)
        self.assertNotIn("https://", san)
        # Must ALSO pass V3 outbound leak scanner with zero false 6-digit stock-code hits!
        from market_intelligence.v3_outbound import scan_v3_outbound_payload
        scan_v3_outbound_payload({"text": san}, active_secrets=())

        # --- P0-01: Denied radar event title (incl. nested colon + stock code shell!) MUST NOT leak via scenarios or snippets ---
        denied_ev_ref = "ev:" + "d" * 64
        allowed_ev_ref = "ev:" + "e" * 64
        mkt_ref = "mkt:2026-12-29:b1"
        denied_title = "【600519 甲公司】公告：乙公司（600000）获得独家订单"
        snap_p0 = {
            "snapshot_id": "snap_20261229_formal_p0test",
            "snapshot_digest": "a" * 64,
            "trade_date": "2026-12-29",
            "as_of_utc": "2026-12-29T10:00:00Z",
            "record_kind": "formal",
            "market_analysis": {
                "market_evidence_ref": mkt_ref,
                "up_sector_count": 18,
                "universe_size": 31,
                "market_state_3d": {"structure": "divergent", "structure_zh": "分化", "evolution": "cold_start", "evolution_zh": "冷启动", "extreme_flags": []},
                "sectors": [
                    {"sector_code": "SW_ELECTRONICS", "name_zh": "电子", "pct_change_pct": "2.50", "r1_pct": "2.10", "r5_pct": None, "delta_r5_pct": None, "r20_pct": None, "z_score_60d": None, "z_status": "insufficient_history(1/60)", "confirmed_state": "unconfirmed", "confirmed_state_zh": "未确认", "immediate_downgraded": False, "triggers_forced_dual_review_numeric": True},
                ],
                "anomalies": [],
            },
            "events_analysis": {
                "today_catalysts": [
                    {
                        "event_id": "ev3-1111111111111111",
                        "title": "芯片大厂扩产落地",
                        "summary": "电子扩产",
                        "impact_sectors": ["SW_ELECTRONICS"],
                        "effective_status": "confirmed",
                        "effective_conflict": False,
                        "time_bucket": "TODAY_OR_PAST",
                        "time_bucket_zh": "今日/已发生",
                        "scores_6d": {"C": 3, "T": "TODAY_OR_PAST", "A": 3, "N": 2, "P": 2, "B": 1},
                        "has_verified_expectation_benchmark": True,
                        "expectation_material_deviation": False,
                        "evidence_refs": [allowed_ev_ref],
                    }
                ],
                "selected_radar": [
                    {
                        "event_id": "ev3-2222222222222222",
                        "title": denied_title,
                        "summary": "受限事件",
                        "impact_sectors": ["SW_ELECTRONICS"],
                        "effective_status": "upcoming",
                        "effective_conflict": False,
                        "time_bucket": "T_PLUS_1",
                        "time_bucket_zh": "下一交易日",
                        "scores_6d": {"C": 2, "T": "T_PLUS_1", "A": 3, "N": 2, "P": 2, "B": 1},
                        "has_verified_expectation_benchmark": False,
                        "evidence_refs": [denied_ev_ref],
                    }
                ],
                "all_candidates": [],
            },
            "scenarios": [
                {
                    "scenario_kind": "baseline",
                    "scenario_name_zh": "基准情景",
                    "trigger_condition": f"下一交易日上涨行业广度维持在当前分化区间，且“{denied_title}”未出现超预期变化",
                    "expected_transmission": "维持结构轮动",
                    "affected_sectors": ["电子"],
                    "priority_indicators": ["上涨行业数"],
                    "verification_deadline": "2026-12-30",
                    "invalidation_condition": "上涨行业数扩至24个以上",
                }
            ],
            "judgment_settlements": [],
            "tracked_changes": [],
            "claims": [],
            "coverage_gaps": [],
            "evidence_registry": {
                mkt_ref: {"evidence_kind": "market", "published_at_utc": "2026-12-29T08:00:00Z", "received_at_utc": "2026-12-29T08:00:00Z", "source_licenses": ["v2_public_market_bundle"], "permissions": {"model_outbound": True, "personal_display": True, "local_storage": True, "shareable_report": False}},
                allowed_ev_ref: {"evidence_kind": "event", "event_id": "ev3-1111111111111111", "title": "芯片大厂扩产落地", "published_at_utc": "2026-12-29T08:00:00Z", "received_at_utc": "2026-12-29T08:00:00Z", "source_licenses": ["cninfo_public_disclosure"], "permissions": {"model_outbound": True, "personal_display": True, "local_storage": True, "shareable_report": False}},
                "ev:" + "f" * 64: {"evidence_kind": "event", "event_id": "ev3-3333333333333333", "title": "未投递事件", "published_at_utc": "2026-12-29T08:00:00Z", "received_at_utc": "2026-12-29T08:00:00Z", "source_licenses": ["cninfo_public_disclosure"], "permissions": {"model_outbound": True, "personal_display": True, "local_storage": True, "shareable_report": False}},
                denied_ev_ref: {"evidence_kind": "event", "event_id": "ev3-2222222222222222", "title": denied_title, "published_at_utc": "2026-12-29T08:00:00Z", "received_at_utc": "2026-12-29T08:00:00Z", "source_licenses": ["restricted_private_feed"], "permissions": {"model_outbound": False, "personal_display": True, "local_storage": True, "shareable_report": False}},
            },
        }
        proj = v4_review.build_outbound_projection(snap_p0)
        self.assertEqual(proj["wire_analyst_payload"]["selected_radar"], [])
        trig = proj["wire_analyst_payload"]["scenarios"][0]["trigger_condition"]
        self.assertNotIn("甲公司", trig)
        self.assertNotIn("乙公司获得独家订单", trig)
        self.assertIn("未来七日核心待落地催化", trig)
        # Nested tail "乙公司获得独家订单" MUST be in forbidden_snippets so even if repeated elsewhere it fails outbound scan!
        self.assertIn("乙公司获得独家订单", proj["forbidden_snippets"])
        # P2-01: Undelivered ref ("ev:" + "f"*64) is NOT in allowed_evidence_meta & rejected with exact evidence error!
        self.assertNotIn("ev:" + "f" * 64, proj["allowed_evidence_meta"])
        with self.assertRaises(Invalid) as cm_p201:
            v4_review._validate_analyst_output(
                {
                    "summary_bullets": ["a", "b", "c"],
                    "claims": [
                        {
                            "claim_id": "clm_undelivered",
                            "kind": "fact",
                            "subject_id": "A_SHARE_MARKET",
                            "time_window": "post_close",
                            "statement": "试图引用未投递证据",
                            "evidence_refs": ["ev:" + "f" * 64],
                            "grade": "verified_fact",
                            "invalidation": "若修正则失效",
                        }
                    ],
                    "catalyst_notes": [],
                    "high_risk_flag": False,
                },
                snapshot=snap_p0,
                allowed_evidence_meta=proj["allowed_evidence_meta"],
            )
        self.assertIn("v4_claim_fabricated_evidence_ref", str(cm_p201.exception))
        # Wire payload passes build_deepseek_json_request with forbidden_snippets!
        v4_review.build_deepseek_json_request(
            model="deepseek-chat",
            system_prompt="test",
            user_payload=proj["wire_analyst_payload"],
            active_secrets=(),
            api_key="sk-test-dummy-key-1234567890",
            forbidden_tokens=proj["forbidden_snippets"],
            allowed_event_ids=list(proj["handle_maps"]["handle_to_ref"].keys()) + list(proj["handle_maps"]["handle_to_event_id"].keys()),
        )

        # --- Bonus #1 & #2: Empty sectors fallback uses tax.sectors & material_deviation=False does NOT claim surprise ---
        snap_empty_sec = {
            **snap_p0,
            "schema_version": 1,
            "layer_id": "intelligence_core",
            "replay_tag": "point_in_time",
            "eligible_for_forward_stats": True,
            "v4_contract_fingerprint": "0" * 64,
            "prior_snapshot_id": None,
            "deltas": [],
            "market_analysis": {**snap_p0["market_analysis"], "sectors": [], "market_dimensions_5": []},
            "events_analysis": {
                **snap_p0["events_analysis"],
                "selected_radar": [],
                "all_candidates": snap_p0["events_analysis"]["today_catalysts"],
            },
            "scenarios": [
                {**snap_p0["scenarios"][0], "trigger_condition": "下一交易日上涨行业广度维持分化"}
            ],
            "claims": [
                {
                    "claim_id": "clm_det_1",
                    "kind": "fact",
                    "subject_id": "A_SHARE_MARKET",
                    "time_window": "post_close",
                    "statement": "2026-12-29 市场结构为分化",
                    "evidence_refs": [mkt_ref],
                    "grade": "verified_fact",
                    "invalidation": "若复核修订则失效",
                }
            ],
        }
        snap_empty_sec["snapshot_id"], snap_empty_sec["snapshot_digest"] = v4_snapshot.recompute_snapshot_identity(snap_empty_sec)
        dummy_rev = v4_review.run_v4_dynamic_review(
            snapshot=snap_empty_sec,
            run_id="r1_bonus_check",
            v4_data_dir=self.root / "v4_r1_bonus",
            v3_data_dir=self.v3_dir,
            allow_llm=False,
        )
        rend_bm = v4_brief.render_and_publish_v4_brief(
            snapshot=snap_empty_sec,
            review_result=dummy_rev,
            run_id="r1_bonus_check",
            v4_data_dir=self.root / "v4_r1_bonus",
            v3_data_dir=self.v3_dir,
            publish=False,
        )
        self.assertIn("直接映射=电子", rend_bm["standard_brief"])
        self.assertIn("未见实质偏离", rend_bm["standard_brief"])
        self.assertNotIn("并出现实质偏离", rend_bm["standard_brief"])

        # --- P1-02 & P1-03: Disclaimer in summary MUST NOT veto major contract; tracked stays in today_catalysts; generic prefix NOT same subject ---
        from market_intelligence import v4_events
        ev_contract = {
            "event_id": "ev3-c000000000000001",
            "title": "芯片龙头 - 关于签署重大采购合同的公告",
            "summary": "签署50亿元设备采购协议。本次合同不涉及日常关联交易或对外担保。",
            "subject": "芯片龙头",
            "source_tier": "tier_a_official",
            "impact_sectors": ["SW_ELECTRONICS"],
            "effective_status": "confirmed",
            "actual_event_date": "2026-12-29",
            "effective_event_date": "2026-12-29",
            "effective_date_precision": "exact_day",
            "evidence": [{"evidence_id": "1" * 64, "source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "has_realized_cue": True, "published_at_utc": "2026-12-29T08:00:00Z"}],
        }
        ev_pred_a = {
            "event_id": "ev3-c000000000000002",
            "title": "业绩预告：甲公司净利润翻倍",
            "summary": "半导体封测需求大增",
            "subject": "甲公司",
            "source_tier": "tier_a_official",
            "impact_sectors": ["SW_ELECTRONICS"],
            "effective_status": "confirmed",
            "actual_event_date": "2026-12-29",
            "effective_event_date": "2026-12-29",
            "effective_date_precision": "exact_day",
            "evidence": [{"evidence_id": "2" * 64, "source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "has_realized_cue": True, "published_at_utc": "2026-12-29T08:05:00Z"}],
        }
        ev_pred_b = {
            "event_id": "ev3-c000000000000003",
            "title": "业绩预告：乙公司净利润翻倍",
            "summary": "机器人伺服订单放量",
            "subject": None,  # Even without structured subject, generic prefix "业绩预告" MUST NOT merge!
            "source_tier": "tier_a_official",
            "impact_sectors": ["SW_MACHINERY"],
            "effective_status": "confirmed",
            "actual_event_date": "2026-12-29",
            "effective_event_date": "2026-12-29",
            "effective_date_precision": "exact_day",
            "evidence": [{"evidence_id": "3" * 64, "source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "has_realized_cue": True, "published_at_utc": "2026-12-29T08:10:00Z"}],
        }
        ev_tracked_proc = {
            "event_id": "ev3-c000000000000004",
            "title": "星际火箭 - 关于向特定对象发行股票的审核问询函回复的提示性公告",
            "summary": "自选重点跟踪公司融资进展",
            "subject": "星际火箭",
            "source_tier": "tier_a_official",
            "impact_sectors": ["SW_DEFENSE"],
            "effective_status": "confirmed",
            "actual_event_date": "2026-12-29",
            "effective_event_date": "2026-12-29",
            "effective_date_precision": "exact_day",
            "evidence": [{"evidence_id": "4" * 64, "source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "has_realized_cue": True, "published_at_utc": "2026-12-29T08:15:00Z"}],
        }
        ev_sponsor_proj = {
            "event_id": "ev3-c000000000000005",
            "title": "星际科技 - 关于重大项目发行保荐书",
            "summary": "向特定对象发行股票发行保荐书",
            "subject": "星际科技",
            "source_tier": "tier_a_official",
            "impact_sectors": ["SW_ELECTRONICS"],
            "effective_status": "confirmed",
            "actual_event_date": "2026-12-29",
            "effective_event_date": "2026-12-29",
            "effective_date_precision": "exact_day",
            "evidence": [{"evidence_id": "5" * 64, "source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "has_realized_cue": True, "published_at_utc": "2026-12-29T08:20:00Z"}],
        }
        ev_res = v4_events.evaluate_events_6d_and_radar(
            events=[ev_contract, ev_pred_a, ev_pred_b, ev_sponsor_proj],
            trade_date="2026-12-29",
            as_of_utc="2026-12-29T10:00:00Z",
        )
        cat_ids = {c["event_id"] for c in ev_res["today_catalysts"]}
        self.assertEqual(cat_ids, {"ev3-c000000000000001", "ev3-c000000000000002", "ev3-c000000000000003"})
        self.assertNotIn("ev3-c000000000000005", cat_ids)
        # Tracked procedural event stays eligible in today_catalysts!
        ev_res_trk = v4_events.evaluate_events_6d_and_radar(
            events=[ev_tracked_proc],
            trade_date="2026-12-29",
            as_of_utc="2026-12-29T10:00:00Z",
            tracked_events=[{"tracked_id": "trk_1", "title": "星际火箭", "key_variables": "星际火箭"}],
        )
        self.assertEqual([c["event_id"] for c in ev_res_trk["today_catalysts"]], ["ev3-c000000000000004"])

        # --- P1-04: Chinese-adjacent SW_* codes MUST be blocked in both standard_brief & M3 addendum! ---
        errs_cjk = v4_brief_guard.check_no_sensitive_leak_or_entity_misblock(
            quick_summary="今日SW_BANK板块回落",
            standard_brief="更正为SW_PHARMA板块",
            verification_appendix="",
        )
        self.assertTrue(any("defense5_internal_sector_code_leaked" in e for e in errs_cjk))
        with self.assertRaises(Invalid):
            v4_brief.publish_v4_correction_addendum(
                correction_record={
                    "correction_id": "corr_cjk_sw_leak",
                    "record_kind": "drill",
                    "root_id": "snap_20261229_drill_aaa",
                    "supersedes_id": "snap_20261229_drill_aaa",
                    "created_at_utc": "2026-12-29T11:25:00Z",
                    "error_reason": "测试中文紧邻行业码拦截",
                    "affected_objects": ["snap_20261229_drill_aaa"],
                    "evidence_changes": [mkt_ref],
                    "corrected_summary": "更正为SW_PHARMA板块",
                },
                v4_data_dir=self.root / "v4_r1_bonus",
                v3_data_dir=self.v3_dir,
            )

        # --- P1-05: run_v4_daily(collect_first=True, as_of_utc=None) crash recovery reuses checkpoint with 0 extra collect & 0 extra LLM POST, AND rejects same run_id + different trade_date BEFORE collect! ---
        v4_p105 = self.root / "v4_p105_recover"
        v3_p105 = self.root / "v3_p105_empty"
        v3_p105.mkdir(parents=True, exist_ok=True)
        collect_calls = {"n": 0}
        llm_calls = {"n": 0}
        with V3MarketStore(v4_p105 / "market.sqlite3", taxonomy=self.tax) as ms:
            _ingest_market_day(
                ms,
                trade_date="2026-12-29",
                received_at="2026-12-29T09:00:00Z",
                run_id="c1",
                bench_pct="0.50",
                default_sector_pct="0.50",
                sector_overrides={"SW_ELECTRONICS": {"pct_change": "2.80", "turnover_cny": "100000000000"}},
                origin_kind="live_capture",
                record_kind="formal",
            )
        orig_collect = v4_daily.collect_v4_day
        def _fake_collect(**kwargs):
            collect_calls["n"] += 1
            return {"status": "OK", "trade_date": "2026-12-29", "as_of_utc": "2026-12-29T09:00:00Z" if collect_calls["n"] == 1 else "2026-12-29T09:01:00Z"}
        def _mock_llm_transport(_req):
            llm_calls["n"] += 1
            if llm_calls["n"] == 1:
                return (
                    200,
                    {},
                    _make_deepseek_envelope(
                        {
                            "summary_bullets": ["市场整体平稳分化。", "电子涨幅居前。", "关注后续广度变化。"],
                            "claims": [
                                {
                                    "claim_id": "clm_p105_1",
                                    "kind": "fact",
                                    "subject_id": "A_SHARE_MARKET",
                                    "time_window": "post_close",
                                    "statement": "当日市场保持平稳分化。",
                                    "evidence_refs": ["M1"],
                                    "grade": "verified_fact",
                                    "invalidation": "若收盘数据修订则失效。",
                                }
                            ],
                            "catalyst_notes": [],
                            "high_risk_flag": False,
                        }
                    ),
                )
            return (
                200,
                {},
                _make_deepseek_envelope(
                    {
                        "verdicts": [
                            {
                                "claim_id": "CLM1",
                                "verdict": "KEEP",
                                "reason": "事实与数据一致。",
                                "counterargument": "样本仍较短，需持续跟踪。",
                            }
                        ]
                    }
                ),
            )
        try:
            v4_daily.collect_v4_day = _fake_collect
            with unittest.mock.patch.dict(os.environ, {"DEEPSEEK_API_KEY": "sk-dummy-p105-key-1234567890"}):
                r1 = v4_daily.run_v4_daily(
                    trade_date="2026-12-29",
                    run_id="recover_same_id",
                    as_of_utc=None,
                    v4_data_dir=v4_p105,
                    v3_data_dir=v3_p105,
                    record_kind="formal",
                    collect_first=True,
                    allow_network=False,
                    allow_llm=True,
                    llm_transport=_mock_llm_transport,
                    persist=True,
                    publish=True,
                )
            self.assertEqual(collect_calls["n"], 1)
            self.assertEqual(llm_calls["n"], 2)
            # Simulate crash before publish_manifest.json by deleting final files while keeping review_checkpoint.json!
            rdir = Path(r1["run_dir"])
            for fn in ("publish_manifest.json", "review_audit.json", "quick_summary.md", "standard_brief.md", "verification_appendix.md", "snapshot.json", "eval.json"):
                fp = rdir / fn
                if fp.exists():
                    fp.unlink()
            # Retry at 09:01 with as_of_utc=None & collect_first=True -> MUST recover with 0 extra collect & 0 extra LLM POST!
            with unittest.mock.patch.dict(os.environ, {"DEEPSEEK_API_KEY": "sk-dummy-p105-key-1234567890"}):
                r2 = v4_daily.run_v4_daily(
                    trade_date="2026-12-29",
                    run_id="recover_same_id",
                    as_of_utc=None,
                    v4_data_dir=v4_p105,
                    v3_data_dir=v3_p105,
                    record_kind="formal",
                    collect_first=True,
                    allow_network=False,
                    allow_llm=True,
                    llm_transport=_mock_llm_transport,
                    persist=True,
                    publish=True,
                )
            self.assertEqual(collect_calls["n"], 1)
            self.assertEqual(llm_calls["n"], 2)
            self.assertEqual(r2["as_of_utc"], "2026-12-29T09:00:00.000000Z")
            self.assertEqual(r2["publish_status"], "COMMITTED")
            # Same run_id with DIFFERENT trade_date MUST reject BEFORE calling collect_v4_day!
            with self.assertRaises(Invalid) as cm_id:
                v4_daily.run_v4_daily(
                    trade_date="2026-12-30",
                    run_id="recover_same_id",
                    as_of_utc=None,
                    v4_data_dir=v4_p105,
                    v3_data_dir=v3_p105,
                    record_kind="formal",
                    collect_first=True,
                    allow_network=False,
                    allow_llm=False,
                    persist=True,
                    publish=True,
                )
            self.assertIn("v4_saved_review_identity_mismatch", str(cm_id.exception))
            self.assertEqual(collect_calls["n"], 1)
            # Even if review_audit.json matches, a conflicting valid-digest review_checkpoint.json MUST be rejected BEFORE collect/replay!
            ckpt_p = rdir / "review_checkpoint.json"
            ckpt_obj = json.loads(ckpt_p.read_text(encoding="utf-8"))
            ckpt_obj["as_of_utc"] = "2026-12-29T09:05:00.000000Z"
            ckpt_obj.pop("review_digest", None)
            from market_intelligence.models import digest as _v4_digest
            ckpt_obj["review_digest"] = _v4_digest(ckpt_obj)
            ckpt_p.write_text(json.dumps(ckpt_obj, ensure_ascii=False, sort_keys=True), encoding="utf-8")
            with self.assertRaises(Invalid) as cm_dual:
                v4_daily.run_v4_daily(
                    trade_date="2026-12-29",
                    run_id="recover_same_id",
                    as_of_utc="2026-12-29T09:00:00Z",
                    v4_data_dir=v4_p105,
                    v3_data_dir=v3_p105,
                    record_kind="formal",
                    collect_first=True,
                    allow_network=False,
                    allow_llm=False,
                    persist=True,
                    publish=True,
                )
            self.assertIn("v4_saved_review_identity_mismatch:review_checkpoint.json", str(cm_dual.exception))
            self.assertEqual(collect_calls["n"], 1)
        finally:
            v4_daily.collect_v4_day = orig_collect

        # --- P2-02: Exact 6-session delta_r5_pct dependency & isolated ancient backfill non-tainting ---
        v3_p202 = self.root / "v3_p202_clean"
        v4_p202 = self.root / "v4_p202_clean"
        v3_p202.mkdir(parents=True, exist_ok=True)
        # Seed 2026-12-08 neutral backfill + 7 contiguous clean days (12-21..25, 12-28..29) so 12-28 has real delta_r5 & pending_streak=1!
        clean_days = ["2026-12-21", "2026-12-22", "2026-12-23", "2026-12-24", "2026-12-25", "2026-12-28", "2026-12-29"]
        with V3MarketStore(v3_p202 / "v3_market.sqlite3", taxonomy=self.tax) as ms:
            _ingest_market_day(ms, trade_date="2026-12-08", received_at="2026-12-10T10:00:00Z", run_id="bf1208", bench_pct="0.00", default_sector_pct="0.00", origin_kind="historical_backfill", record_kind="formal")
            for idx_d, td_c in enumerate(clean_days):
                elec_p = "1.20" if idx_d >= 5 else "0.30"
                _ingest_market_day(ms, trade_date=td_c, received_at=f"{td_c}T08:00:00Z", run_id=f"cl_{idx_d}", bench_pct="0.00", default_sector_pct="0.00", sector_overrides={"SW_ELECTRONICS": {"pct_change": elec_p, "turnover_cny": "100000000000"}}, origin_kind="live_capture", record_kind="formal")
        # Confirm 12-28 truly has pending_streak == 1, and 12-29 confirms sustained_strong while staying clean point_in_time despite 12-08 backfill!
        rep_28 = v4_daily.replay_v4_day(trade_date="2026-12-28", as_of_utc="2026-12-28T09:00:00Z", v4_data_dir=v4_p202, v3_data_dir=v3_p202, record_kind="formal", allow_backfill_replay=False, persist=False)
        elec_28 = next(s for s in rep_28["snapshot"]["market_analysis"]["sectors"] if s["sector_code"] == "SW_ELECTRONICS")
        self.assertEqual(elec_28["pending_streak"], 1)
        rep_p202 = v4_daily.replay_v4_day(trade_date="2026-12-29", as_of_utc="2026-12-29T09:00:00Z", v4_data_dir=v4_p202, v3_data_dir=v3_p202, record_kind="formal", allow_backfill_replay=False, persist=False)
        self.assertEqual(rep_p202["replay_tag"], "point_in_time")
        self.assertTrue(rep_p202["eligible_for_forward_stats"])
        # Separate store where 12-21 IS historical_backfill feeding 12-28's 6-session delta_r5_pct -> MUST taint 12-29!
        v3_p202_t = self.root / "v3_p202_taint"
        v4_p202_t = self.root / "v4_p202_taint"
        v3_p202_t.mkdir(parents=True, exist_ok=True)
        with V3MarketStore(v3_p202_t / "v3_market.sqlite3", taxonomy=self.tax) as ms:
            for idx_d, td_c in enumerate(clean_days):
                elec_p = "1.20" if idx_d >= 5 else "0.30"
                okind = "historical_backfill" if td_c == "2026-12-21" else "live_capture"
                rec_ts = "2026-12-22T01:00:00Z" if td_c == "2026-12-21" else f"{td_c}T08:00:00Z"
                _ingest_market_day(ms, trade_date=td_c, received_at=rec_ts, run_id=f"tl_{idx_d}", bench_pct="0.00", default_sector_pct="0.00", sector_overrides={"SW_ELECTRONICS": {"pct_change": elec_p, "turnover_cny": "100000000000"}}, origin_kind=okind, record_kind="formal")
        rep_tainted = v4_daily.replay_v4_day(trade_date="2026-12-29", as_of_utc="2026-12-29T09:00:00Z", v4_data_dir=v4_p202_t, v3_data_dir=v3_p202_t, record_kind="formal", allow_backfill_replay=True, persist=False)
        self.assertEqual(rep_tainted["replay_tag"], "backfill_assisted_replay")
        self.assertFalse(rep_tainted["eligible_for_forward_stats"])
        self.assertTrue(any("2026-12-21" in g for g in rep_tainted["snapshot"]["coverage_gaps"]))


if __name__ == "__main__":
    unittest.main()
