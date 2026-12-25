"""Offline unit & negative tests for V3 Stage 5a outbound 4D gate and unified budget orchestration."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from market_intelligence.models import Invalid, instant
from market_intelligence.v2_adjudicator import adjudicate_stage3
from market_intelligence.v2_contracts import load_v2_contract, load_v2_taxonomy
from market_intelligence.v2_formulas import evaluate_all_formulas
from market_intelligence.v3_budget import (
    V3BudgetDenied,
    V3BudgetedSession,
    V3ModelResponseError,
    V3RoleBudgetStore,
    build_deepseek_json_request,
    resolve_deepseek_transport,
    validate_shadow_budget_isolation,
)
from market_intelligence.v3_calendar import build_builtin_v3_calendar
from market_intelligence.v3_evaluation import freeze_inputs
from market_intelligence.v3_event_store import V3EventStore
from market_intelligence.v3_formulas import evaluate_v3_formulas
from market_intelligence.v3_market_store import V3MarketStore
from market_intelligence.v3_outbound import (
    _licenses_from_input_refs,
    default_v3_outbound_policy_dict,
    load_v3_outbound_policy,
    prepare_v3_outbound_projections,
    project_role1_draft_for_role2,
    resolve_market_batch_licenses,
    sanitize_role2_hit_rates,
    scan_v3_outbound_payload,
    strip_and_rebuild_events_for_roles,
)


def _all_sector_codes() -> tuple[str, ...]:
    return tuple(s.sector_code for s in load_v2_taxonomy().sectors)


def _seed_market_and_events(tmp: Path):
    cal = build_builtin_v3_calendar()
    days = sorted(d for d in cal.trading_days if "2026-12-01" <= d <= "2026-12-10")[-6:]
    eval_td = days[-1]
    as_of_utc = f"{eval_td}T09:00:00Z"
    m_path = tmp / "v3_market.sqlite3"
    e_path = tmp / "v3_events.sqlite3"
    codes = list(_all_sector_codes())
    sc_hot = codes[0]

    with V3MarketStore(m_path, clock=lambda: instant(f"{eval_td}T08:30:00Z")) as mstore:
        for i, td in enumerate(days):
            rec_ts = f"{td}T08:00:00Z"
            bench = [
                {
                    "symbol": sym,
                    "open": "3400",
                    "high": "3420",
                    "low": "3380",
                    "close": str(3400 + i * 5),
                    "prev_close": str(3400 + max(0, i - 1) * 5),
                    "pct_change": "0.15",
                    "turnover_cny": "300000000000",
                    "volume_shares": "10000000000",
                    "ohlc_status": "obtained",
                }
                for sym in ("000001.SH", "399001.SZ", "399006.SZ")
            ]
            sectors = []
            for sc in codes:
                c = Decimal("1000") + Decimal(i * (25 if sc == sc_hot else 2))
                p = Decimal("1000") + Decimal(max(0, i - 1) * (25 if sc == sc_hot else 2))
                pct_s = str(((c / p) - Decimal("1")) * Decimal("100"))
                sectors.append(
                    {
                        "sector_code": sc,
                        "open": str(c - Decimal("5")),
                        "high": str(c + Decimal("15")),
                        "low": str(c - Decimal("10")),
                        "close": str(c),
                        "prev_close": str(p),
                        "pct_change": pct_s,
                        "turnover_cny": "25000000000" if (sc == sc_hot and i == 5) else "10000000000",
                        "volume_shares": "500000000",
                        "ohlc_status": "obtained",
                        "valuation_status": "missing",
                        "is_valid_for_coverage": True,
                    }
                )
            mstore.ingest_domain_batches_atomic(
                [
                    {
                        "run_id": f"core-{td}",
                        "record_kind": "formal",
                        "origin_kind": "live_capture",
                        "domain": "core_daily",
                        "provider_id": "tushare_pro",
                        "source_id": "tushare_core",
                        "source_license": "tushare_pro_personal",
                        "trade_date": td,
                        "received_at": rec_ts,
                        "market_summary": {"total_turnover_cny": "950000000000", "turnover_status": "obtained"},
                        "benchmarks": bench,
                        "sectors": sectors,
                    },
                    {
                        "run_id": f"flow-{td}",
                        "record_kind": "formal",
                        "origin_kind": "live_capture",
                        "domain": "flow",
                        "provider_id": "akshare_isolated",
                        "source_id": "akshare_flow",
                        "source_license": "akshare_public_adapter",
                        "trade_date": td,
                        "received_at": rec_ts,
                        "flows": [
                            {
                                "flow_kind": "margin_balance",
                                "disclosure_tag": "exchange_official",
                                "value_cny": str(1800000000000 + i * 5000000000),
                                "status": "obtained",
                            }
                        ],
                    },
                ]
            )
        # Ingest 2 macro observations so F14 & F16 activate under bls_public_official
        mstore.ingest_domain_batch(
            {
                "run_id": f"macro-{eval_td}",
                "record_kind": "formal",
                "origin_kind": "live_capture",
                "domain": "macro",
                "provider_id": "bls_macro",
                "source_id": "bls_macro",
                "source_license": "bls_public_official",
                "trade_date": eval_td,
                "received_at": f"{eval_td}T08:05:00Z",
                "macro_observations": [
                    {
                        "series_id": "CN_LPR_1Y",
                        "region": "CN",
                        "period_key": "2026-11",
                        "observation_date": "2026-11-20",
                        "value": "3.10",
                        "unit": "pct",
                        "released_at": "2026-11-20T01:30:00Z",
                    },
                    {
                        "series_id": "CN_LPR_1Y",
                        "region": "CN",
                        "period_key": "2026-12",
                        "observation_date": eval_td,
                        "value": "3.00",
                        "unit": "pct",
                        "released_at": f"{eval_td}T01:30:00Z",
                    },
                ],
            }
        )

    with V3EventStore(e_path, clock=lambda: instant(f"{eval_td}T08:10:00Z")) as estore:
        # Mixed-source event: permitted official evidence + denied non-core fast-news evidence
        res_mix = estore.ingest_normalized_events(
            [
                {
                    "record_kind": "formal",
                    "source_tier": "tier_a_official",
                    "source_id": "cninfo_disclosure",
                    "source_license": "cninfo_public_disclosure",
                    "locator": "cninfo://item/mix-official",
                    "evidence_id": "ev-mix-official",
                    "run_id": "ing-mix-1",
                    "published_at": f"{eval_td}T07:00:00Z",
                    "received_at": f"{eval_td}T07:05:00Z",
                    "title": "工信部印发行业产能优化指导意见",
                    "summary": "官方明确支持核心器件研发突破与行业景气度改善。",
                    "subject": "工信部",
                    "action": "policy_release",
                    "object_name": "核心器件行业",
                    "report_period": "2026Q4",
                    "impact_sectors": [sc_hot],
                    "impact_level": "high",
                    "direction": "positive",
                    "date_precision": "exact_day",
                    "event_date": eval_td,
                    "has_occurrence_cue": True,
                    "has_rumor_cue": False,
                },
                {
                    "record_kind": "formal",
                    "source_tier": "tier_b_fast_news",
                    "source_id": "eastmoney_fast_news",
                    "source_license": "eastmoney_fastnews_public_feed",
                    "locator": "https://fast.example.test/mix-denied",
                    "evidence_id": "ev-mix-denied-fast",
                    "run_id": "ing-mix-2",
                    "published_at": f"{eval_td}T07:10:00Z",
                    "received_at": f"{eval_td}T07:15:00Z",
                    "title": "专属禁发快讯标题ALPHA_DENIED_SNIPPET",
                    "summary": "专属禁发快讯摘要BETA_DENIED_DETAIL不可外发给大模型。",
                    "subject": "工信部",
                    "action": "policy_release",
                    "object_name": "核心器件行业",
                    "report_period": "2026Q4",
                    "impact_sectors": [sc_hot],
                    "impact_level": "high",
                    "direction": "positive",
                    "date_precision": "exact_day",
                    "event_date": eval_td,
                    "has_occurrence_cue": False,
                    "has_rumor_cue": False,
                },
            ],
            record_kind="formal",
        )
        eid_mix = res_mix["touched_event_ids"][0]
        # Purely denied non-core event
        res_denied = estore.ingest_normalized_events(
            [
                {
                    "record_kind": "formal",
                    "source_tier": "tier_b_fast_news",
                    "source_id": "eastmoney_fast_news",
                    "source_license": "eastmoney_fastnews_public_feed",
                    "locator": "https://fast.example.test/only-denied",
                    "evidence_id": "ev-only-denied",
                    "run_id": "ing-denied-1",
                    "published_at": f"{eval_td}T07:20:00Z",
                    "received_at": f"{eval_td}T07:25:00Z",
                    "title": "纯禁发快讯事件GAMMA_ONLY_DENIED",
                    "summary": "该快讯来源无外发许可应被整条剥离。",
                    "subject": "市场快讯",
                    "action": "flash_update",
                    "object_name": "短期情绪",
                    "report_period": "2026-12",
                    "impact_sectors": [codes[1]],
                    "impact_level": "medium",
                    "direction": "neutral",
                    "date_precision": "exact_day",
                    "event_date": eval_td,
                }
            ],
            record_kind="formal",
        )
        eid_denied = res_denied["touched_event_ids"][0]

    return m_path, e_path, cal, eval_td, as_of_utc, sc_hot, eid_mix, eid_denied


class V3OutboundAndBudgetTests(unittest.TestCase):
    def test_4d_outbound_strip_source_only_rebuilds_mixed_event_and_omits_denied_optional_field(self):
        with tempfile.TemporaryDirectory() as tmp:
            m_path, e_path, cal, eval_td, as_of_utc, sc_hot, eid_mix, eid_denied = _seed_market_and_events(Path(tmp))
            pol_dict = default_v3_outbound_policy_dict(allow_external_model_input=True)
            # Deny eastmoney fast-news (non-core event source) and akshare_public_adapter (optional flow field)
            pol_dict["licenses"]["eastmoney_fastnews_public_feed"]["allow_external_model_input"] = False
            pol_dict["licenses"]["akshare_public_adapter"]["allow_external_model_input"] = False
            pol = load_v3_outbound_policy(pol_dict)

            frozen = freeze_inputs(
                run_id="ob-test-1",
                trade_date=eval_td,
                as_of_utc=as_of_utc,
                market_store=m_path,
                event_store=e_path,
                record_kind="formal",
                input_record_kind="formal",
                calendar=cal,
            )
            v2_bundle = evaluate_all_formulas(frozen.snapshot)
            s3_report = adjudicate_stage3(frozen.snapshot, v2_bundle)
            v3_bundle = evaluate_v3_formulas(
                frozen=frozen,
                market_store=m_path,
                record_kind="formal",
                input_record_kind="formal",
                calendar=cal,
                v2_bundle=v2_bundle,
            )

            ob = prepare_v3_outbound_projections(
                frozen=frozen,
                v3_bundle=v3_bundle,
                stage3_report=s3_report,
                market_store=m_path,
                event_store=e_path,
                policy=pol,
            )
            # Core run must stay ALLOWED (strip_source_only must not kill core analysis)
            self.assertTrue(ob.allow_role1_llm)
            self.assertTrue(ob.allow_role2_llm)
            self.assertIn("eastmoney_fastnews_public_feed", ob.stripped_licenses)
            self.assertIn(eid_denied, ob.stripped_event_ids)
            self.assertIn(eid_mix, ob.allowed_event_ids)
            self.assertNotIn(eid_denied, ob.allowed_event_ids)

            # Mixed event must be rebuilt strictly from allowed official evidence (denied fast-news title/summary purged)
            assert ob.role1_projection is not None
            assert ob.role2_base_projection is not None
            evs = {e["event_id"]: e for e in ob.role1_projection["events"]}
            self.assertIn(eid_mix, evs)
            self.assertNotIn("ALPHA_DENIED_SNIPPET", evs[eid_mix]["title"])
            self.assertNotIn("BETA_DENIED_DETAIL", evs[eid_mix]["summary"])
            self.assertIn("工信部", evs[eid_mix]["title"])

            # Optional v3_breadth_flow depends on denied akshare flow -> omitted without breaking core
            self.assertIn("v3_breadth_flow", ob.optional_omitted_fields)
            self.assertNotIn("v3_breadth_flow", ob.role1_projection)
            # Permitted optional fields (e.g. v3_macro_regime via bls_public_official) remain present
            self.assertIn("v3_macro_regime", ob.role1_projection)
            self.assertIn("v3_mature_hit_rate", ob.role2_base_projection)
            self.assertNotIn("v3_mature_hit_rate", ob.role1_projection)

            # Outbound scanner must accept clean projections (including decimal numbers & 000001.SH)
            scan_v3_outbound_payload(
                ob.role1_projection,
                forbidden_tokens=ob.forbidden_tokens,
                allowed_event_ids=ob.allowed_event_ids,
            )
            # Indirect stripped-source leak through Role 1 draft -> Role 2 MUST be caught
            bad_r1 = {
                "today_events": [
                    {
                        "event_id": eid_mix,
                        "headline": "引用专属禁发快讯标题ALPHA_DENIED_SNIPPET",
                        "impact_summary": "行业催化明确。",
                        "affected_sectors": [sc_hot],
                    }
                ],
                "sector_candidates": [],
            }
            with self.assertRaises(Invalid):
                project_role1_draft_for_role2(
                    bad_r1,
                    allowed_event_ids=ob.allowed_event_ids,
                    stripped_event_ids=ob.stripped_event_ids,
                    forbidden_tokens=ob.forbidden_tokens,
                )

    def test_empty_or_unknown_license_denied_and_core_denial_blocks_llm(self):
        with tempfile.TemporaryDirectory() as tmp:
            m_path, e_path, cal, eval_td, as_of_utc, _, _, _ = _seed_market_and_events(Path(tmp))
            # Remove tushare_pro_personal from policy -> unknown license must deny core run
            pol_dict = default_v3_outbound_policy_dict(allow_external_model_input=True)
            del pol_dict["licenses"]["tushare_pro_personal"]
            pol = load_v3_outbound_policy(pol_dict)

            frozen = freeze_inputs(
                run_id="ob-test-2",
                trade_date=eval_td,
                as_of_utc=as_of_utc,
                market_store=m_path,
                event_store=e_path,
                record_kind="formal",
                input_record_kind="formal",
                calendar=cal,
            )
            v2_bundle = evaluate_all_formulas(frozen.snapshot)
            s3_report = adjudicate_stage3(frozen.snapshot, v2_bundle)
            v3_bundle = evaluate_v3_formulas(
                frozen=frozen,
                market_store=m_path,
                record_kind="formal",
                input_record_kind="formal",
                calendar=cal,
                v2_bundle=v2_bundle,
            )

            ob = prepare_v3_outbound_projections(
                frozen=frozen,
                v3_bundle=v3_bundle,
                stage3_report=s3_report,
                market_store=m_path,
                event_store=e_path,
                policy=pol,
            )
            self.assertFalse(ob.allow_role1_llm)
            self.assertFalse(ob.allow_role2_llm)
            self.assertEqual(ob.overall_mode, "local_observe_only")
            self.assertTrue(any("unknown_license_denied:tushare_pro_personal" in d for d in ob.core_denials))

            # Missing batch_id resolves to untraceable sentinel rather than empty set
            resolved = resolve_market_batch_licenses(m_path, ["nonexistent-batch-id"])
            self.assertEqual(resolved["nonexistent-batch-id"], "__untraceable_license__")

    def test_strip_occurs_before_clustering_and_25_truncation(self):
        pol = load_v3_outbound_policy(default_v3_outbound_policy_dict(allow_external_model_input=True))
        # Build 30 events: 8 same-theme events (triggers >6 clustering into 1) + 28 distinct high/med events
        raw_events = []
        for idx in range(8):
            raw_events.append(
                {
                    "event_id": f"ev3-{idx:016x}",
                    "title": f"半导体产业政策更新第{idx}条",
                    "summary": "支持产业链协同。",
                    "action": "policy",
                    "source_tier": "tier_a_official",
                    "impact_sectors": ["SW_ELECTRONICS"],
                    "impact_level": "high",
                    "effective_status": "confirmed",
                    "effective_date_precision": "exact_day",
                    "effective_event_date": "2026-12-10",
                    "direction": "positive",
                    "evidence": [{"source_license": "cninfo_public_disclosure", "title": f"半导体产业政策更新第{idx}条"}],
                }
            )
        for idx in range(8, 36):
            raw_events.append(
                {
                    "event_id": f"ev3-{idx:016x}",
                    "title": f"行业动态事件{idx}",
                    "summary": "客观披露信息。",
                    "action": f"act_{idx}",
                    "source_tier": "tier_a_official",
                    "impact_sectors": ["SW_BANK"],
                    "impact_level": "medium",
                    "effective_status": "confirmed",
                    "effective_date_precision": "exact_day",
                    "effective_event_date": "2026-12-10",
                    "direction": "neutral",
                    "evidence": [{"source_license": "cninfo_public_disclosure", "title": f"行业动态事件{idx}"}],
                }
            )
        # Add an empty-evidence event (must be stripped under allow_empty_license_set=false)
        raw_events.append(
            {
                "event_id": "ev3-ffffffffffffffff",
                "title": "无证据事件",
                "summary": "缺少证据来源。",
                "impact_sectors": ["SW_BANK"],
                "impact_level": "high",
                "evidence": [],
            }
        )
        res = strip_and_rebuild_events_for_roles(
            raw_events=raw_events,
            policy=pol,
            cluster_threshold=6,
            max_events=25,
        )
        self.assertIn("ev3-ffffffffffffffff", res["stripped_event_ids"])
        self.assertEqual(len(res["selected_prompt_events"]), 25)
        clustered = [e for e in res["selected_prompt_events"] if e.get("clustered_count", 1) > 1]
        self.assertEqual(len(clustered), 1)
        self.assertEqual(clustered[0]["clustered_count"], 8)

    def test_sanitize_role2_hit_rates_enforces_n15_and_formal_only(self):
        raw = {
            "schema_version": 1,
            "as_of_utc": "2026-12-10T09:00:00Z",
            "record_kind_filter": "formal",
            "min_bucket_samples": 15,
            "total_dedup_samples": 29,
            "by_level": {
                "T+1:L1": {"status": "sufficient", "sample_count": 14, "hit_count": 11, "hit_rate": "0.7857"},
                "T+5:L1": {"status": "sufficient", "sample_count": 15, "hit_count": 10, "hit_rate": "0.6667"},
            },
            "by_side": {
                "T+1:buy": {"status": "insufficient_sample", "sample_count": 14, "hit_rate": "0.7857"},
                "T+5:buy": {"status": "sufficient", "sample_count": 15, "hit_count": 10, "hit_rate": "0.6667"},
            },
        }
        cleaned = sanitize_role2_hit_rates(raw, min_bucket_samples=15, expected_as_of_utc="2026-12-10T09:00:00Z")
        # N=14 MUST withhold hit_rate even if raw falsely marked sufficient
        self.assertEqual(cleaned["by_level"]["T+1:L1"]["status"], "insufficient_sample")
        self.assertEqual(cleaned["by_level"]["T+1:L1"]["label"], "insufficient_sample(14)")
        self.assertNotIn("hit_rate", cleaned["by_level"]["T+1:L1"])
        self.assertNotIn("hit_rate", cleaned["by_side"]["T+1:buy"])
        # N=15 passes cleanly
        self.assertEqual(cleaned["by_level"]["T+5:L1"]["status"], "sufficient")
        self.assertEqual(cleaned["by_level"]["T+5:L1"]["hit_rate"], "0.6667")

        # Non-formal rejected
        with self.assertRaises(Invalid):
            sanitize_role2_hit_rates({**raw, "record_kind_filter": "shadow"}, expected_as_of_utc="2026-12-10T09:00:00Z")
        # min_bucket_samples < 15 rejected
        with self.assertRaises(Invalid):
            sanitize_role2_hit_rates(raw, min_bucket_samples=14)

    def test_scanner_allows_decimals_and_benchmarks_but_blocks_stock_codes_and_ipv4(self):
        clean = {
            "market": {"bench": "000001.SH", "ret": "0.001234", "neg": "-0.300750"},
            "event_id": "ev3-0123456789abcdef",
        }
        scan_v3_outbound_payload(clean, allowed_event_ids=("ev3-0123456789abcdef",))

        with self.assertRaises(Invalid):
            scan_v3_outbound_payload({"note": "建议关注600519后续走势"})
        with self.assertRaises(Invalid):
            scan_v3_outbound_payload({"note": "内网地址 192.168.1.10"})
        with self.assertRaises(Invalid):
            scan_v3_outbound_payload({"note": "https://example.com/news"})

    def test_budget_zero_post_role0_skip_retry_unknown_usage_and_shadow_isolation(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            formal_dir = root / "formal"
            shadow_dir = root / "shadow"
            formal_dir.mkdir()
            shadow_dir.mkdir()
            formal_db = formal_dir / "v3_budget.sqlite3"
            shadow_same_dir_db = formal_dir / "v3_budget_shadow.sqlite3"
            shadow_iso_db = shadow_dir / "v3_budget_shadow.sqlite3"

            # Shadow default -> 0 POST without touching filesystem
            z = validate_shadow_budget_isolation(None, record_kind="shadow", shadow_with_llm=False)
            self.assertTrue(z["zero_post_shadow"])

            # Shadow with LLM in same directory as formal -> DENIED
            with self.assertRaises(V3BudgetDenied):
                validate_shadow_budget_isolation(
                    shadow_same_dir_db,
                    record_kind="shadow",
                    formal_budget_db_path=formal_db,
                    shadow_with_llm=True,
                )
            # Shadow with LLM in isolated directory -> ALLOWED
            iso = validate_shadow_budget_isolation(
                shadow_iso_db,
                record_kind="shadow",
                formal_budget_db_path=formal_db,
                shadow_with_llm=True,
            )
            self.assertFalse(iso["zero_post_shadow"])

            fixed_now = datetime(2026, 12, 10, 9, 0, 0, tzinfo=timezone.utc)
            with V3RoleBudgetStore(formal_db, clock=lambda: fixed_now) as bstore:
                sess = V3BudgetedSession(
                    budget_store=bstore,
                    run_id="run-skip-r0",
                    model="deepseek-chat",
                    record_kind="formal",
                )
                sess.reserve_three_roles(input_digest="dig-1")
                # Role 1 cannot run before Role 0 completes or explicitly skips
                with self.assertRaises(V3BudgetDenied):
                    bstore.claim_attempt(run_id="run-skip-r0", role="role1_analyst_llm", attempt=1)
                # Explicit 0-POST skip for Role 0
                skip_res = sess.mark_role0_skipped_zero_post("no_pending_events")
                self.assertEqual(skip_res["posts_claimed"], 0)
                # Cannot skip Role 1
                with self.assertRaises(Invalid):
                    bstore.mark_role_skipped_zero_post(run_id="run-skip-r0", role="role1_analyst_llm")

                # Role 1 fails once with billed JSON error, succeeds on retry (attempt 2)
                calls = {"n": 0}

                def _mock_r1(_req):
                    calls["n"] += 1
                    if calls["n"] == 1:
                        return (
                            200,
                            {},
                            json.dumps(
                                {
                                    "usage": {"prompt_tokens": 100, "completion_tokens": 10, "total_tokens": 110},
                                    "choices": [{"finish_reason": "stop", "message": {"content": "{}"}}],
                                }
                            ).encode("utf-8"),
                        )
                    return (
                        200,
                        {},
                        json.dumps(
                            {
                                "usage": {"prompt_tokens": 100, "completion_tokens": 20, "total_tokens": 120},
                                "choices": [{"finish_reason": "stop", "message": {"content": '{"ok":true}'}}],
                            }
                        ).encode("utf-8"),
                    )

                def _parse_r1(raw: bytes):
                    env = json.loads(raw.decode("utf-8"))
                    parsed = json.loads(env["choices"][0]["message"]["content"])
                    if "ok" not in parsed:
                        raise V3ModelResponseError("missing_ok", usage=env["usage"], finish_reason="stop")
                    return parsed, env["usage"], "stop"

                r1_req = build_deepseek_json_request(
                    model="deepseek-chat",
                    system_prompt="test",
                    user_payload={"k": "v"},
                )
                parsed1, out1 = sess.execute_role_call(
                    role="role1_analyst_llm",
                    request_spec=r1_req,
                    parse_and_validate=_parse_r1,
                    send_fn=_mock_r1,
                )
                self.assertEqual(parsed1, {"ok": True})
                self.assertEqual(out1["attempts"], 2)

                # Role 2 succeeds in 1 attempt
                r2_ok, _ = sess.execute_role_call(
                    role="role2_risk_reviewer_llm",
                    request_spec=r1_req,
                    parse_and_validate=lambda raw: ({"ok": True}, {"prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20}, "stop"),
                    send_fn=lambda _req: (200, {}, b"{}"),
                )
                self.assertEqual(r2_ok, {"ok": True})
                sess.finalize("completed")
                summ = sess.summary()
                self.assertEqual(summ["posts_claimed"], 3)
                self.assertTrue(summ["role0_skipped_zero_post"])
                self.assertFalse(summ["full_three_role_eligible"])

                # Next run hits unknown_usage (missing usage field) -> immediate circuit breaker
                sess2 = V3BudgetedSession(
                    budget_store=bstore,
                    run_id="run-circuit-open",
                    model="deepseek-chat",
                    record_kind="formal",
                )
                sess2.reserve_three_roles(input_digest="dig-2")
                sess2.mark_role0_skipped_zero_post("no_pending_events")
                bad_res, bad_out = sess2.execute_role_call(
                    role="role1_analyst_llm",
                    request_spec=r1_req,
                    parse_and_validate=lambda raw: ({"ok": True}, None, "stop"),
                    send_fn=lambda _req: (200, {}, b"{}"),
                )
                self.assertIsNone(bad_res)
                self.assertEqual(bad_out["reason"], "unknown_model_usage")
                # Circuit breaker blocks any further reservation same day
                with self.assertRaises(V3BudgetDenied):
                    bstore.reserve_run_upfront(
                        run_id="run-blocked-after-circuit",
                        model="deepseek-chat",
                        input_digest="dig-3",
                    )

            # Live transport fail-closed under CI=true
            with patch.dict(os.environ, {"CI": "true", "GITHUB_ACTIONS": "true"}, clear=False):
                with self.assertRaises(Invalid):
                    resolve_deepseek_transport(transport=None, allow_network=True)

    def test_codex_r1_p0_p1_regressions(self):
        # P0-1: settle_attempt MUST forbid 'skipped_zero_post' so claimed Role 1 cannot bypass billing/breaker
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_p = root / "v3_budget.sqlite3"
            fixed_now = datetime(2026, 12, 10, 9, 0, 0, tzinfo=timezone.utc)
            with V3RoleBudgetStore(db_p, clock=lambda: fixed_now) as bstore:
                bstore.reserve_run_upfront(run_id="r-settle-guard", model="deepseek-chat", input_digest="d")
                bstore.mark_role_skipped_zero_post(run_id="r-settle-guard", role="role0_event_triage_llm")
                bstore.claim_attempt(run_id="r-settle-guard", role="role1_analyst_llm", attempt=1)
                with self.assertRaises(Invalid):
                    bstore.settle_attempt(
                        run_id="r-settle-guard",
                        role="role1_analyst_llm",
                        attempt=1,
                        status="skipped_zero_post",
                    )

            # P1-1: Bidirectional shadow/formal isolation including arbitrary custom budget filenames (V3B1 app_id)
            shared_dir = root / "shared_first_shadow"
            shared_dir.mkdir()
            sh_db = shared_dir / "custom_shadow_ledger.sqlite3"
            with V3RoleBudgetStore(sh_db, clock=lambda: fixed_now) as sstore:
                sstore.reserve_run_upfront(
                    run_id="sh-first",
                    model="deepseek-chat",
                    input_digest="sd",
                    record_kind="shadow",
                )
            with self.assertRaises(V3BudgetDenied):
                validate_shadow_budget_isolation(
                    shared_dir / "v3_budget.sqlite3",
                    record_kind="formal",
                    shadow_with_llm=False,
                )
            # Reverse order with arbitrary non-shadow filename also blocked for shadow
            shared_rev = root / "shared_first_custom_formal"
            shared_rev.mkdir()
            with V3RoleBudgetStore(shared_rev / "prod_quota.sqlite3", clock=lambda: fixed_now) as fstore:
                fstore.reserve_run_upfront(
                    run_id="fm-first",
                    model="deepseek-chat",
                    input_digest="fd",
                    record_kind="formal",
                )
            with self.assertRaises(V3BudgetDenied):
                validate_shadow_budget_isolation(
                    shared_rev / "shadow_alt.sqlite3",
                    record_kind="shadow",
                    shadow_with_llm=True,
                )
            with self.assertRaises(V3BudgetDenied):
                validate_shadow_budget_isolation(
                    root / "iso_shadow" / "v3_budget.sqlite3",
                    record_kind="shadow",
                    shadow_with_llm=True,
                )

        # P0-2: _licenses_from_input_refs never drops empty refs and never lets explicit license bypass batch lookup
        lics_empty = _licenses_from_input_refs([{"trade_date": "2026-12-10"}], {})
        self.assertIn("__untraceable_license__", lics_empty)
        lics_bypass = _licenses_from_input_refs(
            [{"batch_id": "b-denied", "source_license": "tushare_pro_personal"}],
            {"b-denied": "denied_provider_lic"},
        )
        self.assertIn("denied_provider_lic", lics_bypass)

        # P0-3: Partial strip rebuilds status/direction/conflict strictly from permitted rows & clears f12_score
        pol_dict = default_v3_outbound_policy_dict(allow_external_model_input=True)
        pol_dict["licenses"]["eastmoney_fastnews_public_feed"]["allow_external_model_input"] = False
        pol = load_v3_outbound_policy(pol_dict)
        mixed_ev = {
            "event_id": "ev3-00000000000000aa",
            "title": "被拒快讯给出利好",
            "summary": "被拒源独有利好结论",
            "source_tier": "tier_a_official",
            "impact_sectors": ["SW_ELECTRONICS"],
            "impact_level": "high",
            "effective_status": "confirmed",
            "effective_conflict": True,
            "direction": "positive",
            "evidence": [
                {
                    "source_license": "eastmoney_fastnews_public_feed",
                    "source_tier": "tier_a_official",
                    "title": "被拒源独有利好标题",
                    "summary": "被拒源独有利好细节",
                    "parsed_impact_sectors": ["SW_ELECTRONICS"],
                    "parsed_impact_level": "high",
                    "parsed_direction": "positive",
                    "parsed_event_date": "2026-12-10",
                    "parsed_date_precision": "exact_day",
                },
                {
                    "source_license": "sina_finance_public_feed",
                    "source_tier": "tier_b_fast_news",
                    "title": "获批源仅为中性背景简讯",
                    "summary": "获批源无明确方向结论。",
                    "parsed_impact_sectors": ["SW_BANK"],
                    "parsed_impact_level": "low",
                    "parsed_direction": "neutral",
                    "parsed_event_date": "2026-12-10",
                    "parsed_date_precision": "exact_day",
                },
            ],
        }
        rebuilt_res = strip_and_rebuild_events_for_roles(raw_events=[mixed_ev], policy=pol)
        rebuilt_ev = rebuilt_res["rebuilt_allowed_events"][0]
        self.assertTrue(rebuilt_ev["was_partially_stripped"])
        self.assertEqual(rebuilt_ev["effective_direction"], "neutral")
        self.assertEqual(rebuilt_ev["impact_sectors"], ["SW_BANK"])
        # P0-3b: Mixed event where ONLY denied row has occurrence cue MUST NOT keep confirmed status on permitted Tier A row
        mixed_no_occ = {
            "event_id": "ev3-00000000000000bb",
            "title": "混合事件",
            "summary": "摘要",
            "source_tier": "tier_a_official",
            "impact_sectors": ["SW_ELECTRONICS"],
            "impact_level": "high",
            "effective_status": "confirmed",
            "effective_conflict": False,
            "direction": "positive",
            "evidence": [
                {
                    "source_license": "eastmoney_fastnews_public_feed",
                    "source_tier": "tier_a_official",
                    "title": "被拒源含兑现证据",
                    "summary": "已正式发布",
                    "parsed_impact_sectors": ["SW_ELECTRONICS"],
                    "parsed_impact_level": "high",
                    "parsed_direction": "positive",
                    "parsed_event_date": "2026-12-10",
                    "parsed_date_precision": "exact_day",
                    "has_occurrence_cue": True,
                    "has_rumor_cue": False,
                },
                {
                    "source_license": "cninfo_public_disclosure",
                    "source_tier": "tier_a_official",
                    "title": "获批一手源无兑现词且低影响",
                    "summary": "常规预告",
                    "parsed_impact_sectors": ["SW_ELECTRONICS"],
                    "parsed_impact_level": "low",
                    "parsed_direction": "positive",
                    "parsed_event_date": "2026-12-10",
                    "parsed_date_precision": "exact_day",
                    "has_occurrence_cue": False,
                    "has_rumor_cue": False,
                },
            ],
        }
        rebuilt_no_occ = strip_and_rebuild_events_for_roles(raw_events=[mixed_no_occ], policy=pol)
        self.assertEqual(rebuilt_no_occ["rebuilt_allowed_events"][0]["effective_status"], "needs_verification")
        self.assertEqual(rebuilt_no_occ["rebuilt_allowed_events"][0]["impact_level"], "low")


if __name__ == "__main__":
    unittest.main()
