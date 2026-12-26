"""Offline E2E, crash-recovery, dual-track acceptance boundary, and negative matrix tests for V3 Stage 6."""

from __future__ import annotations

from contextlib import closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import io
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from market_intelligence import research
from market_intelligence.models import Invalid, canonical, digest, instant, stamp
from market_intelligence.v2_contracts import load_v2_contract, load_v2_taxonomy, validate_v2_contracts
from market_intelligence.v2_daily import current_thresholds_sha256
from market_intelligence.v3_brief import resolve_v3_brief_run_dir, verify_committed_v3_brief
from market_intelligence.v3_calendar import build_builtin_v3_calendar
from market_intelligence.v3_contracts import (
    load_v3_extension_contract,
    v3_contract_fingerprint,
    validate_v3_contracts,
)
from market_intelligence.v3_daily import (
    DEFAULT_F24_MIN_AVG_DAILY_TURNOVER_CNY,
    FORMAL_ARM_ID,
    _build_block7_eval_tracking_summary,
    backfill_v3_daily,
    confirm_v3_events,
    correct_v3_brief,
    generate_v3_research_report,
    init_v3_outbound_policy,
    main as v3_daily_main,
    record_ci_attestation,
    record_v3_signoff,
    run_v3_daily_pipeline,
    summarize_v3_acceptance,
)
from market_intelligence.v3_evaluation import (
    FORMAL_TOP3_RANKING_VERSION,
    V3EvaluationStore,
    build_formal_eval_rows_31,
    freeze_inputs,
    record_evaluation,
    settle_outcomes,
)
from market_intelligence.v3_event_resolution import resolve_tier_a_events
from market_intelligence.v3_event_store import V3EventStore
from market_intelligence.v3_market_store import V3MarketStore
from market_intelligence.v3_transport import normalize_utc_key
from market_intelligence.v3_outbound import default_v3_outbound_policy_dict


def _all_sector_codes() -> tuple[str, ...]:
    return tuple(s.sector_code for s in load_v2_taxonomy().sectors)


def _make_deepseek_response(content_obj: dict[str, object]) -> tuple[int, dict[str, str], bytes]:
    env = {
        "usage": {"prompt_tokens": 180, "completion_tokens": 90, "total_tokens": 270},
        "choices": [
            {"finish_reason": "stop", "message": {"content": json.dumps(content_obj, ensure_ascii=False)}}
        ],
    }
    return 200, {"Content-Type": "application/json"}, json.dumps(env, ensure_ascii=False).encode("utf-8")


def _seed_market_window(
    m_path: Path,
    days: list[str],
    *,
    bull_sectors: dict[str, list[str]],
    record_kind: str = "formal",
    origin_kind: str = "live_capture",
    include_constituents: bool = True,
) -> None:
    codes = list(_all_sector_codes())
    with V3MarketStore(m_path, clock=lambda: instant(f"{days[-1]}T08:30:00Z")) as mstore:
        for i, td in enumerate(days):
            rec_ts = f"{td}T08:00:00Z"
            bench = [
                {
                    "symbol": sym,
                    "open": "3400",
                    "high": "3420",
                    "low": "3380",
                    "close": "3400",
                    "prev_close": "3400",
                    "pct_change": "0.00",
                    "turnover_cny": "300000000000",
                    "volume_shares": "10000000000",
                    "ohlc_status": "obtained",
                }
                for sym in ("000001.SH", "399001.SZ", "399006.SZ")
            ]
            sectors = []
            for sc in codes:
                if sc in bull_sectors:
                    series = bull_sectors[sc]
                    c = Decimal(series[min(i, len(series) - 1)])
                    p = Decimal(series[min(i - 1, len(series) - 1)]) if i > 0 else Decimal(series[0])
                    turn = "26000000000" if i >= 5 else "10000000000"
                else:
                    c = Decimal("100")
                    p = Decimal("100")
                    turn = "10000000000"
                pct_s = str(((c / p) - Decimal("1")) * Decimal("100"))
                sectors.append(
                    {
                        "sector_code": sc,
                        "open": str(p),
                        "high": str(max(c, p)),
                        "low": str(min(c, p)),
                        "close": str(c),
                        "prev_close": str(p),
                        "pct_change": pct_s,
                        "turnover_cny": turn,
                        "volume_shares": "500000000",
                        "ohlc_status": "obtained",
                        "valuation_status": "missing",
                        "is_valid_for_coverage": True,
                    }
                )
            batches: list[dict[str, object]] = [
                {
                    "run_id": f"core-{record_kind}-{td}",
                    "record_kind": record_kind,
                    "origin_kind": origin_kind,
                    "domain": "core_daily",
                    "provider_id": "tushare_pro",
                    "source_id": "tushare_core",
                    "source_license": "tushare_pro_personal",
                    "trade_date": td,
                    "received_at": rec_ts,
                    "market_summary": {"total_turnover_cny": "1150000000000", "turnover_status": "obtained"},
                    "benchmarks": bench,
                    "sectors": sectors,
                }
            ]
            if include_constituents:
                c_rows = []
                for idx_s, sc in enumerate(sorted(bull_sectors)):
                    code_a = f"6001{idx_s}1.SH"
                    code_b = f"0002{idx_s}2.SZ"
                    c_rows.extend(
                        [
                            {
                                "sector_code": sc,
                                "ts_code": code_a,
                                "stock_name": f"龙头甲{idx_s}",
                                "effective_from": "2021-01-01",
                                "close": str(Decimal("12") + Decimal(i) * Decimal("0.4")),
                                "prev_close": str(Decimal("12") + Decimal(max(0, i - 1)) * Decimal("0.4")),
                                "turnover_cny": "2200000000",
                                "float_mv_cny": "60000000000",
                                "is_st": False,
                                "is_suspended": False,
                            },
                            {
                                "sector_code": sc,
                                "ts_code": code_b,
                                "stock_name": f"龙头乙{idx_s}",
                                "effective_from": "2021-01-01",
                                "close": str(Decimal("22") + Decimal(i) * Decimal("0.6")),
                                "prev_close": str(Decimal("22") + Decimal(max(0, i - 1)) * Decimal("0.6")),
                                "turnover_cny": "3100000000",
                                "float_mv_cny": "85000000000",
                                "is_st": False,
                                "is_suspended": False,
                            },
                        ]
                    )
                if c_rows:
                    batches.append(
                        {
                            "run_id": f"const-{record_kind}-{td}",
                            "record_kind": record_kind,
                            "origin_kind": origin_kind,
                            "domain": "constituents",
                            "provider_id": "tushare_pro",
                            "source_id": "tushare_const",
                            "source_license": "tushare_pro_personal",
                            "trade_date": td,
                            "received_at": rec_ts,
                            "constituents": c_rows,
                        }
                    )
            mstore.ingest_domain_batches_atomic(batches)


def _seed_events_for_day(
    e_path: Path,
    *,
    eval_td: str,
    cat_day: str,
    future_td: str,
    bull_sector: str,
    other_sector: str,
    record_kind: str = "formal",
    include_tier_b: bool = True,
) -> dict[str, str]:
    cat_ev = {
        "record_kind": record_kind,
        "source_tier": "tier_a_official",
        "source_id": "fed_press",
        "source_license": "fed_public_official",
        "locator": f"https://www.federalreserve.gov/newsevents/pressreleases/monetary{eval_td.replace('-', '')}a.htm",
        "evidence_id": f"evi-cat-{record_kind}-{eval_td}",
        "run_id": f"seed-{eval_td}",
        "title": "宏观政策例会宣布维持宽松并引导融资成本下行",
        "summary": "官方正式公告已落地，降低行业融资成本并支持高端制造投资。",
        "subject": "宏观政策委员会",
        "action": "policy_release",
        "object_name": f"制造业定向支持政策-{eval_td}",
        "report_period": eval_td[:7],
        "published_at": f"{cat_day}T06:00:00Z",
        "received_at": f"{cat_day}T06:05:00Z",
        "event_date": cat_day,
        "date_precision": "exact_day",
        "impact_sectors": [bull_sector],
        "impact_level": "high",
        "direction": "positive",
        "has_occurrence_cue": True,
        "has_rumor_cue": False,
    }
    up_ev = {
        "record_kind": record_kind,
        "source_tier": "tier_a_official",
        "source_id": "bls_macro",
        "source_license": "bls_public_official",
        "locator": f"https://www.bls.gov/news.release/cpi.{eval_td.replace('-', '')}.htm",
        "evidence_id": f"evi-up-{record_kind}-{eval_td}",
        "run_id": f"seed-{eval_td}",
        "title": "月度通胀数据窗口将于近期正式公布",
        "summary": "市场关注核心物价增速是否回落。",
        "subject": "统计部门",
        "action": "macro_schedule",
        "object_name": f"月度物价指数-{eval_td}",
        "report_period": eval_td[:7],
        "published_at": f"{cat_day}T07:00:00Z",
        "received_at": f"{cat_day}T07:05:00Z",
        "event_date": future_td,
        "date_precision": "exact_day",
        "impact_sectors": [other_sector],
        "impact_level": "high",
        "direction": "unknown",
        "has_occurrence_cue": False,
        "has_rumor_cue": False,
    }
    tb_ev = {
        "record_kind": record_kind,
        "source_tier": "tier_b_fast_news",
        "source_id": "sina_7x24_finance",
        "source_license": "sina_finance_public_feed",
        "locator": f"https://finance.sina.com.cn/7x24/{eval_td.replace('-', '')}",
        "evidence_id": f"evi-tb-{record_kind}-{eval_td}",
        "run_id": f"seed-{eval_td}",
        "title": "行业渠道传闻下游订单环比改善但尚待官方确认",
        "summary": "市场快讯称部分产线排产回升，目前未见正式披露。",
        "subject": "行业渠道",
        "action": "order_rumor",
        "object_name": f"下游排产-{eval_td}",
        "report_period": eval_td[:7],
        "published_at": f"{eval_td}T03:00:00Z",
        "received_at": f"{eval_td}T03:05:00Z",
        "event_date": eval_td,
        "date_precision": "exact_day",
        "impact_sectors": [other_sector],
        "impact_level": "medium",
        "direction": "positive",
        "has_occurrence_cue": False,
        "has_rumor_cue": True,
    }
    with V3EventStore(e_path, clock=lambda: instant(f"{eval_td}T08:30:00Z")) as estore:
        r_cat = estore.ingest_normalized_events([cat_ev], record_kind=record_kind)
        r_up = estore.ingest_normalized_events([up_ev], record_kind=record_kind)
        tb_id = ""
        if include_tier_b:
            r_tb = estore.ingest_normalized_events([tb_ev], record_kind=record_kind)
            tb_id = r_tb["touched_event_ids"][0]
    return {
        "cat": r_cat["touched_event_ids"][0] if r_cat["touched_event_ids"] else "",
        "upcoming": r_up["touched_event_ids"][0] if r_up["touched_event_ids"] else "",
        "tier_b": tb_id,
    }


def _make_three_role_transport(
    *,
    bull_sector: str,
    cat_event_id: str,
    tier_b_event_id: str | None = None,
    call_counter: list[str] | None = None,
    propose_all_observe: bool = False,
):
    def _transport(req: dict[str, object]):
        body = json.loads(bytes(req["body"]).decode("utf-8"))
        sys_p = str(body["messages"][0]["content"])
        user_msg = json.loads(body["messages"][1]["content"])
        if "Role 0" in sys_p:
            if call_counter is not None:
                call_counter.append("role0")
            items = []
            for ev in user_msg["events"]:
                eid = str(ev["event_id"])
                items.append(
                    {
                        "event_id": eid,
                        "proposed_impact_level": "medium",
                        "proposed_direction": "positive",
                        "proposed_sectors": [bull_sector],
                        "rationale": "排产改善传闻待官方披露核实",
                    }
                )
            return _make_deepseek_response({"triage_items": items})

        if "Role 1" in sys_p:
            if call_counter is not None:
                call_counter.append("role1")
            cards = (
                []
                if propose_all_observe
                else [
                    {
                        "sector_code": bull_sector,
                        "proposed_level": "L2",
                        "thesis": "板块连续走强放量且政策利好正式落地形成共振。",
                        "trigger_condition": "量能保持在五日均量之上且相对强弱延续。",
                        "invalidation_condition": "若放量跌破五日均线或逻辑证伪则退出。",
                        "supporting_event_ids": [cat_event_id],
                        "risk_note": "短线连涨后需防冲高回落与量能衰减。",
                    }
                ]
            )
            return _make_deepseek_response(
                {
                    "today_events": [
                        {
                            "event_id": cat_event_id,
                            "headline": "宏观定向支持政策正式落地",
                            "affected_sectors": [bull_sector],
                            "impact_summary": "降低制造端融资成本并改善中期景气预期。",
                        }
                    ],
                    "sector_candidates": cards,
                }
            )

        if call_counter is not None:
            call_counter.append("role2")
        verdicts = (
            []
            if propose_all_observe
            else [
                {
                    "sector_code": bull_sector,
                    "decision": "APPROVE",
                    "counterargument": "短期连涨后存在获利回吐压力，需防冲高回落。",
                    "risk_reason": "量价与已确认事件双证成立，估值与波动未触及上限。",
                }
            ]
        )
        ev_verdicts = [
            {
                "event_id": str(eid),
                "verdict": "KEEP",
                "reason": "具备明确已落地客观证据且与板块走势一致。",
            }
            for eid in user_msg.get("required_event_verdict_ids", [])
        ]
        return _make_deepseek_response(
            {
                "verdicts": verdicts,
                "event_verdicts": ev_verdicts,
            }
        )

    return _transport


def _promote_receipt_and_brief_to_live_for_test(
    *,
    root: Path,
    run_id: str,
    full_three_role: bool = True,
    execution_mode: str = "v3_three_role_adjudicated",
    live_collected: bool = True,
) -> None:
    """Test-only helper that re-seals brief.eval.json + manifest + receipt with transport_mode=live_deepseek."""
    receipt_p = root / "receipts" / "formal" / f"{run_id}.receipt.json"
    receipt = json.loads(receipt_p.read_text(encoding="utf-8"))
    bdir = Path(receipt["brief_run_dir"])
    eval_p = bdir / "brief.eval.json"
    manifest_p = bdir / "publish_manifest.json"
    brief_p = bdir / "brief.md"

    eval_obj = json.loads(eval_p.read_text(encoding="utf-8"))
    eval_obj["transport_mode"] = "live_deepseek"
    eval_obj["full_three_role_eligible"] = bool(full_three_role)
    eval_obj["execution_mode"] = execution_mode
    eval_bytes = (json.dumps(eval_obj, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8")
    eval_p.write_bytes(eval_bytes)

    import hashlib

    brief_sha = hashlib.sha256(brief_p.read_bytes()).hexdigest()
    eval_sha = hashlib.sha256(eval_bytes).hexdigest()
    manifest = json.loads(manifest_p.read_text(encoding="utf-8"))
    manifest["brief_sha256"] = brief_sha
    manifest["eval_sha256"] = eval_sha
    manifest["publication_fingerprint"] = digest(
        canonical(
            {
                "run_id": str(eval_obj["run_id"]),
                "record_kind": str(eval_obj["record_kind"]),
                "trade_date": str(eval_obj["trade_date"]),
                "as_of_utc": str(eval_obj["as_of_utc"]),
                "brief_sha256": brief_sha,
                "eval_sha256": eval_sha,
            }
        )
    )
    manifest_p.write_text(json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    receipt["transport_mode"] = "live_deepseek"
    receipt["full_three_role_eligible"] = bool(full_three_role)
    receipt["execution_mode"] = execution_mode
    receipt["brief_sha256"] = brief_sha
    receipt["brief_eval_sha256"] = eval_sha
    receipt["collection_evidence"]["live_network_collected"] = bool(live_collected)
    receipt_p.write_text(json.dumps(receipt, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")


class V3DailyStage6Tests(unittest.TestCase):
    def test_e2e_7_commands_idempotency_shadow_ablation_and_cli_matrix(self) -> None:
        cal = build_builtin_v3_calendar()
        days = sorted(d for d in cal.trading_days if "2026-11-25" <= d <= "2026-12-22")[:12]
        eval_td = days[5]
        cat_day = days[4]
        future_td = days[7]
        settle_td = days[10]  # T+5 after eval_td
        codes = list(_all_sector_codes())
        sc_bull, sc_other = codes[0], codes[1]

        with tempfile.TemporaryDirectory() as td_tmp:
            root = Path(td_tmp) / "v3_ext"
            root.mkdir(parents=True, exist_ok=True)
            _seed_market_window(
                root / "v3_market.sqlite3",
                days,
                bull_sectors={
                    sc_bull: ["100", "102", "104", "106", "108", "112", "114", "116", "118", "120", "123", "125"]
                },
            )
            ev_ids = _seed_events_for_day(
                root / "v3_events.sqlite3",
                eval_td=eval_td,
                cat_day=cat_day,
                future_td=future_td,
                bull_sector=sc_bull,
                other_sector=sc_other,
                include_tier_b=True,
            )

            # 1. Missing policy fails closed unless explicitly initialized
            with self.assertRaises(Invalid):
                run_v3_daily_pipeline(
                    trade_date=eval_td,
                    run_id="r-missing-pol",
                    as_of_utc=f"{eval_td}T09:00:00Z",
                    data_dir=root,
                    skip_collect=True,
                )

            # 2. Explicit init_policy default is deny-all -> degrades safely to local_observe_only (0 LLM POST)
            init_res = init_v3_outbound_policy(root, allow_external_model_input=False)
            self.assertEqual(init_res["status"], "CREATED")
            self.assertFalse(init_res["allow_external_model_input"])
            denied_calls: list[str] = []
            deg = run_v3_daily_pipeline(
                trade_date=eval_td,
                run_id="r-deny-default",
                as_of_utc=f"{eval_td}T09:00:00Z",
                data_dir=root,
                skip_collect=True,
                llm_transport=_make_three_role_transport(
                    bull_sector=sc_bull,
                    cat_event_id=ev_ids["cat"],
                    call_counter=denied_calls,
                ),
                clock=lambda: instant(f"{eval_td}T09:05:00Z"),
            )
            self.assertEqual(deg["execution_mode"], "local_observe_only")
            self.assertEqual(deg["llm_posts_used"], 0)
            self.assertEqual(denied_calls, [])

            # 3. Authorize external model input and run full 3-LLM formal pipeline
            init_v3_outbound_policy(root, allow_external_model_input=True, overwrite=True)
            calls: list[str] = []
            res = run_v3_daily_pipeline(
                trade_date=eval_td,
                run_id="r-formal-day1",
                as_of_utc=f"{eval_td}T09:00:00Z",
                data_dir=root,
                skip_collect=True,
                llm_transport=_make_three_role_transport(
                    bull_sector=sc_bull,
                    cat_event_id=ev_ids["cat"],
                    call_counter=calls,
                ),
                clock=lambda: instant(f"{eval_td}T09:05:00Z"),
            )
            self.assertEqual(res["status"], "COMPLETED")
            self.assertEqual(res["execution_mode"], "v3_three_role_adjudicated")
            self.assertTrue(res["full_three_role_eligible"])
            self.assertEqual(res["transport_mode"], "injected_transport")
            self.assertEqual(calls, ["role0", "role1", "role2"])
            self.assertIsNotNone(res["shadow_ablation"])
            self.assertEqual(res["shadow_ablation"]["llm_posts_used"], 0)
            self.assertEqual(res["shadow_ablation"]["candidate_mode"], "v3-f19-vol-guard")
            self.assertIsNotNone(res["m3_root_id"])

            # Verify brief.eval.json carries transport_mode, thresholds_sha256, ranking_version
            brief_eval = json.loads(Path(res["brief_eval_path"]).read_text(encoding="utf-8"))
            self.assertEqual(brief_eval["transport_mode"], "injected_transport")
            self.assertEqual(brief_eval["thresholds_sha256"], current_thresholds_sha256())
            self.assertEqual(brief_eval["ranking_version"], FORMAL_TOP3_RANKING_VERSION)

            # 4. Idempotent rerun: 0 extra LLM calls, 0 extra ACKs, conflicting params rejected
            rerun = run_v3_daily_pipeline(
                trade_date=eval_td,
                run_id="r-formal-day1",
                as_of_utc=f"{eval_td}T09:00:00Z",
                data_dir=root,
                skip_collect=True,
                llm_transport=_make_three_role_transport(
                    bull_sector=sc_bull,
                    cat_event_id=ev_ids["cat"],
                    call_counter=calls,
                ),
            )
            self.assertEqual(rerun["status"], "IDEMPOTENT_EXISTING")
            self.assertEqual(calls, ["role0", "role1", "role2"])

            with self.assertRaises(Invalid):
                run_v3_daily_pipeline(
                    trade_date=eval_td,
                    run_id="r-formal-day1",
                    as_of_utc=f"{eval_td}T10:00:00Z",
                    data_dir=root,
                    skip_collect=True,
                )

            # 5. confirm command: list Role 0 human triage queue & resolve Tier B event
            q = confirm_v3_events(data_dir=root, list_only=True)
            self.assertGreaterEqual(q["queue_count"], 1)
            cf = confirm_v3_events(
                data_dir=root,
                event_id=ev_ids["tier_b"],
                action="confirm",
                trade_date=eval_td,
                as_of_utc=f"{eval_td}T09:30:00Z",
                direction="positive",
                impact_level="medium",
                impact_sectors=[sc_other],
                actual_event_date=eval_td,
                note="核实正式公告",
                clock=lambda: instant(f"{eval_td}T09:30:00Z"),
            )
            self.assertEqual(cf["status"], "OK")

            # 6. signoff recorded independently from eval_outcomes.json, survives backfill settlement
            so = record_v3_signoff(
                run_id="r-formal-day1",
                verdict="approved",
                reviewer="human_owner",
                notes="复核无误",
                data_dir=root,
                signed_at_utc=f"{eval_td}T10:00:00Z",
            )
            self.assertTrue(Path(so["signoff_path"]).is_file())
            self.assertEqual(so["brief_sha256"], res["brief_sha256"])

            # 7. backfill settles matured T+1/T+3/T+5 for formal & shadow without overwriting signoff
            bf = backfill_v3_daily(
                as_of_utc=f"{settle_td}T10:00:00Z",
                data_dir=root,
                record_kinds=("formal", "shadow"),
            )
            self.assertGreaterEqual(bf["settled_runs_count"], 2)
            self.assertTrue(Path(so["signoff_path"]).is_file())

            # 8. report (offline audit mode) sees settled formal + shadow ablation
            rep = generate_v3_research_report(
                data_dir=root,
                as_of_utc=f"{settle_td}T10:00:00Z",
                include_non_live_formal_for_offline_audit=True,
            )
            self.assertTrue(rep["ablation_and_confusion"]["ablation_ready"])
            self.assertEqual(rep["matured_t5_directional_samples"]["dedup_t5_directional_count"], 1)

            # 9. CLI smoke on summary / report / confirm / backfill / signoff
            buf = io.StringIO()
            with patch("sys.stdout", buf):
                rc = v3_daily_main(["--data-dir", str(root), "summary", "--as-of-utc", f"{settle_td}T10:00:00Z"])
            self.assertEqual(rc, 0)
            cli_sum = json.loads(buf.getvalue())
            self.assertFalse(cli_sum["track1_engineering_closed"])

            buf_md = io.StringIO()
            with patch("sys.stdout", buf_md):
                rc_md = v3_daily_main(
                    [
                        "--data-dir",
                        str(root),
                        "report",
                        "--as-of-utc",
                        f"{settle_td}T10:00:00Z",
                        "--format",
                        "markdown",
                        "--include-offline-formal",
                    ]
                )
            self.assertEqual(rc_md, 0)
            self.assertIn("# V3 实盘研究有效性、消融与更正分表报告", buf_md.getvalue())

    def test_formal_eval_rows_preserve_s5a_ranking_and_block7_excess_return(self) -> None:
        cal = build_builtin_v3_calendar()
        days = sorted(d for d in cal.trading_days if "2026-12-01" <= d <= "2026-12-11")[:6]
        eval_td = days[-1]
        cat_day = days[-2]
        future_td = sorted(d for d in cal.trading_days if d > eval_td)[1]
        codes = list(_all_sector_codes())
        sc_a, sc_b = codes[0], codes[1]

        with tempfile.TemporaryDirectory() as td_tmp:
            root = Path(td_tmp) / "v3_rank"
            root.mkdir(parents=True, exist_ok=True)
            # sc_a has higher 5d RS (+12%) than sc_b (+8%), so S3 F6 puts sc_a #1; we craft S5a putting sc_b #1 and sc_a #2!
            _seed_market_window(
                root / "v3_market.sqlite3",
                days,
                bull_sectors={
                    sc_a: ["100", "102", "104", "106", "108", "112"],
                    sc_b: ["100", "101", "103", "105", "106", "108"],
                },
            )
            _seed_events_for_day(
                root / "v3_events.sqlite3",
                eval_td=eval_td,
                cat_day=cat_day,
                future_td=future_td,
                bull_sector=sc_a,
                other_sector=sc_b,
                include_tier_b=False,
            )
            # Also seed confirmed catalyst for sc_b so both sc_a & sc_b legitimately pass S3 max_allowed_level=L2
            with V3EventStore(root / "v3_events.sqlite3", clock=lambda: instant(f"{eval_td}T08:30:00Z")) as estore:
                estore.ingest_normalized_events(
                    [
                        {
                            "record_kind": "formal",
                            "source_tier": "tier_a_official",
                            "source_id": "fed_press",
                            "source_license": "fed_public_official",
                            "locator": f"https://www.federalreserve.gov/newsevents/pressreleases/b{eval_td.replace('-', '')}.htm",
                            "evidence_id": f"evi-cat-b-{eval_td}",
                            "run_id": f"seed-b-{eval_td}",
                            "title": "专项政策支持方案正式落地推动板块景气回升",
                            "summary": "官方正式印发支持文件。",
                            "subject": "行业主管部门",
                            "action": "policy_release",
                            "object_name": f"专项政策-{eval_td}",
                            "report_period": eval_td[:7],
                            "published_at": f"{cat_day}T06:00:00Z",
                            "received_at": f"{cat_day}T06:05:00Z",
                            "event_date": cat_day,
                            "date_precision": "exact_day",
                            "impact_sectors": [sc_b],
                            "impact_level": "high",
                            "direction": "positive",
                            "has_occurrence_cue": True,
                            "has_rumor_cue": False,
                        }
                    ],
                    record_kind="formal",
                )
                resolve_tier_a_events(estore, trade_date=eval_td, as_of_utc=f"{eval_td}T09:00:00Z", record_kind="formal")
            frozen = freeze_inputs(
                run_id="r-rank-preserve",
                trade_date=eval_td,
                as_of_utc=f"{eval_td}T09:00:00Z",
                market_store=root / "v3_market.sqlite3",
                event_store=root / "v3_events.sqlite3",
                record_kind="formal",
                input_record_kind="formal",
                calendar=cal,
            )
            from market_intelligence.v2_adjudicator import adjudicate_stage3
            from market_intelligence.v2_formulas import evaluate_all_formulas

            v2_con = load_v2_contract()
            tax = load_v2_taxonomy()
            s3_rep = adjudicate_stage3(
                frozen.snapshot,
                evaluate_all_formulas(frozen.snapshot, contract=v2_con, taxonomy=tax),
                contract=v2_con,
                taxonomy=tax,
            )
            s5a_rows = []
            for sec in tax.sectors:
                sc = sec.sector_code
                if sc == sc_b:
                    s5a_rows.append(
                        {
                            "sector_code": sc,
                            "name_zh": sec.name_zh,
                            "final_level": "L2",
                            "directional_side": "buy",
                            "in_top3": True,
                            "top3_rank": 1,
                            "status": "selected",
                            "gate_stage": "passed_selected",
                            "risk_verdict": "APPROVE",
                            "gate_reasons": [],
                        }
                    )
                elif sc == sc_a:
                    s5a_rows.append(
                        {
                            "sector_code": sc,
                            "name_zh": sec.name_zh,
                            "final_level": "L2",
                            "directional_side": "buy",
                            "in_top3": True,
                            "top3_rank": 2,
                            "status": "selected",
                            "gate_stage": "passed_selected",
                            "risk_verdict": "APPROVE",
                            "gate_reasons": [],
                        }
                    )
                else:
                    s5a_rows.append(
                        {
                            "sector_code": sc,
                            "name_zh": sec.name_zh,
                            "final_level": "L3",
                            "directional_side": "observe",
                            "in_top3": False,
                            "top3_rank": None,
                            "status": "blocked",
                            "gate_stage": "formula_not_met",
                            "risk_verdict": "NOT_PROPOSED",
                            "gate_reasons": [],
                        }
                    )
            rep_mock = {
                "trade_date": eval_td,
                "as_of_utc": f"{eval_td}T09:00:00Z",
                "content_fingerprint": frozen.content_fingerprint,
                "sector_rows_31": s5a_rows,
                "stage3_report": s3_rep,
            }
            formal_rows = build_formal_eval_rows_31(review_report=rep_mock, frozen=frozen, taxonomy=tax)
            by_sc = {r["sector_code"]: r for r in formal_rows}
            # Exact S5a F10 ranking preserved (sc_b=#1, sc_a=#2), NOT overridden by S3 F6!
            self.assertEqual(by_sc[sc_b]["top3_rank"], 1)
            self.assertEqual(by_sc[sc_a]["top3_rank"], 2)
            self.assertEqual(by_sc[sc_a]["anchor_sector_close"], "112")
            self.assertEqual(by_sc[sc_a]["anchor_bench_close"], "3400")
            self.assertEqual(by_sc[sc_a]["ranking_version"], FORMAL_TOP3_RANKING_VERSION)

            rec = record_evaluation(
                frozen=frozen,
                arms={FORMAL_ARM_ID: formal_rows},
                record_kind="formal",
                llm_posts_used=3,
                baseline_arm_id=FORMAL_ARM_ID,
                ranking_version=FORMAL_TOP3_RANKING_VERSION,
                root=root,
                eval_db=root / "v3_eval.sqlite3",
                calendar=cal,
            )
            eval_doc = json.loads(Path(rec["eval_json_path"]).read_text(encoding="utf-8"))
            self.assertEqual(eval_doc["top3_ranking_version"], FORMAL_TOP3_RANKING_VERSION)

            # Small-sample guard (<15) suppresses Block 7 tracking percentages
            self.assertIsNone(_build_block7_eval_tracking_summary(root / "v3_eval.sqlite3", as_of_utc=f"{eval_td}T10:00:00Z"))

    def test_crash_recovery_after_brief_publish_zero_extra_llm_zero_dup_ack(self) -> None:
        cal = build_builtin_v3_calendar()
        days = sorted(d for d in cal.trading_days if "2026-12-01" <= d <= "2026-12-12")[:6]
        eval_td = days[-1]
        cat_day = days[-2]
        future_td = sorted(d for d in cal.trading_days if d > eval_td)[1]
        codes = list(_all_sector_codes())
        sc_bull, sc_other = codes[0], codes[1]

        with tempfile.TemporaryDirectory() as td_tmp:
            root = Path(td_tmp) / "v3_crash"
            root.mkdir(parents=True, exist_ok=True)
            _seed_market_window(
                root / "v3_market.sqlite3",
                days,
                bull_sectors={sc_bull: ["100", "102", "104", "106", "108", "112"]},
            )
            ev_ids = _seed_events_for_day(
                root / "v3_events.sqlite3",
                eval_td=eval_td,
                cat_day=cat_day,
                future_td=future_td,
                bull_sector=sc_bull,
                other_sector=sc_other,
                include_tier_b=True,
            )
            init_v3_outbound_policy(root, allow_external_model_input=True)

            calls: list[str] = []

            def _crash_after_brief(stage: str) -> None:
                if stage == "after_brief_publish":
                    raise RuntimeError("simulated_power_loss_after_brief_commit")

            with self.assertRaises(RuntimeError):
                run_v3_daily_pipeline(
                    trade_date=eval_td,
                    run_id="r-crash-1",
                    as_of_utc=f"{eval_td}T09:00:00Z",
                    data_dir=root,
                    skip_collect=True,
                    llm_transport=_make_three_role_transport(
                        bull_sector=sc_bull,
                        cat_event_id=ev_ids["cat"],
                        call_counter=calls,
                    ),
                    clock=lambda: instant(f"{eval_td}T09:05:00Z"),
                    fault_hook=_crash_after_brief,
                )
            self.assertEqual(len(calls), 3)
            bdir = resolve_v3_brief_run_dir(root / "briefs", "formal", "r-crash-1")
            pre_brief_bytes = (bdir / "brief.md").read_bytes()
            with closing(sqlite3.connect(root / "v3_events.sqlite3")) as conn:
                acks_before = conn.execute("SELECT COUNT(*) FROM v3_event_reminder_acks").fetchone()[0]
            self.assertEqual(acks_before, 1)

            # Recovery run MUST spend 0 additional LLM POSTs, write 0 duplicate ACKs, keep brief immutable!
            def _forbid_any_llm(_req: dict[str, object]):
                raise AssertionError("LLM transport must NOT be called during post-commit recovery!")

            rec_out = run_v3_daily_pipeline(
                trade_date=eval_td,
                run_id="r-crash-1",
                as_of_utc=f"{eval_td}T09:00:00Z",
                data_dir=root,
                skip_collect=True,
                llm_transport=_forbid_any_llm,
                clock=lambda: instant(f"{eval_td}T09:06:00Z"),
            )
            self.assertEqual(rec_out["status"], "RECOVERED_COMPLETED")
            self.assertTrue(rec_out["recovered_from_interruption"])
            self.assertEqual((bdir / "brief.md").read_bytes(), pre_brief_bytes)
            with closing(sqlite3.connect(root / "v3_events.sqlite3")) as conn:
                acks_after = conn.execute("SELECT COUNT(*) FROM v3_event_reminder_acks").fetchone()[0]
            self.assertEqual(acks_after, acks_before)
            self.assertIsNotNone(rec_out["formal_eval_sha256"])
            self.assertIsNotNone(rec_out["shadow_ablation"])
            self.assertIsNotNone(rec_out["m3_root_id"])

    def test_track1_dual_os_ci_m3_drill_nonempty_and_strict_eligibility_boundaries(self) -> None:
        cal = build_builtin_v3_calendar()
        days = sorted(d for d in cal.trading_days if "2026-11-20" <= d <= "2026-12-22")[:14]
        codes = list(_all_sector_codes())
        sc_bull, sc_other = codes[0], codes[1]

        with tempfile.TemporaryDirectory() as td_tmp:
            root = Path(td_tmp) / "v3_track1"
            root.mkdir(parents=True, exist_ok=True)
            _seed_market_window(
                root / "v3_market.sqlite3",
                days,
                bull_sectors={sc_bull: [str(100 + i * 2) for i in range(len(days))]},
            )
            init_v3_outbound_policy(root, allow_external_model_input=True)

            # Day indices 5..10 (6 consecutive trading days available)
            run_days = days[5:11]
            # 1) Run day 0..3 (4 consecutive days) with all-L3 observe cards (allowed by blueprint!)
            day0_cat_id = ""
            for idx in range(4):
                td = run_days[idx]
                ev_ids = _seed_events_for_day(
                    root / "v3_events.sqlite3",
                    eval_td=td,
                    cat_day=days[4 + idx],
                    future_td=days[7 + idx],
                    bull_sector=sc_bull,
                    other_sector=sc_other,
                    include_tier_b=True,
                )
                if idx == 0:
                    day0_cat_id = ev_ids["cat"]
                rid = f"live-d{idx + 1}"
                run_v3_daily_pipeline(
                    trade_date=td,
                    run_id=rid,
                    as_of_utc=f"{td}T09:00:00Z",
                    data_dir=root,
                    skip_collect=True,
                    llm_transport=_make_three_role_transport(
                        bull_sector=sc_bull,
                        cat_event_id=ev_ids["cat"],
                        propose_all_observe=True,
                    ),
                    clock=lambda _td=td: instant(f"{_td}T09:05:00Z"),
                )
                # Before promoting from injected_transport -> must NOT qualify for Track 1!
                if idx == 0:
                    s_mock = summarize_v3_acceptance(data_dir=root, as_of_utc=f"{td}T10:00:00Z")
                    self.assertEqual(s_mock["track1"]["best_consecutive_days"], 0)
                    self.assertIn(
                        "non_live_transport:injected_transport",
                        s_mock["formal_runs_inspected"][0]["track1_ineligible_reasons"],
                    )
                _promote_receipt_and_brief_to_live_for_test(root=root, run_id=rid)
                record_v3_signoff(
                    run_id=rid,
                    verdict="approved",
                    reviewer="owner",
                    data_dir=root,
                    signed_at_utc=f"{td}T09:30:00Z",
                )

            # Duplicate second run on same trade_date[0] must NOT inflate streak to 5!
            run_v3_daily_pipeline(
                trade_date=run_days[0],
                run_id="live-d1-dup",
                as_of_utc=f"{run_days[0]}T09:10:00Z",
                data_dir=root,
                skip_collect=True,
                llm_transport=_make_three_role_transport(
                    bull_sector=sc_bull,
                    cat_event_id=day0_cat_id,
                    propose_all_observe=True,
                ),
                clock=lambda: instant(f"{run_days[0]}T09:15:00Z"),
            )
            _promote_receipt_and_brief_to_live_for_test(root=root, run_id="live-d1-dup")
            record_v3_signoff(
                run_id="live-d1-dup",
                verdict="approved",
                reviewer="owner",
                data_dir=root,
                signed_at_utc=f"{run_days[0]}T09:30:00Z",
            )

            # Day 5 (index 5, skipping index 4) creates a gap -> streak stays 4/5 even though 5 total unique days!
            td_gap = run_days[5]
            ev_gap = _seed_events_for_day(
                root / "v3_events.sqlite3",
                eval_td=td_gap,
                cat_day=days[9],
                future_td=days[12],
                bull_sector=sc_bull,
                other_sector=sc_other,
                include_tier_b=True,
            )
            run_v3_daily_pipeline(
                trade_date=td_gap,
                run_id="live-d6-after-gap",
                as_of_utc=f"{td_gap}T09:00:00Z",
                data_dir=root,
                skip_collect=True,
                llm_transport=_make_three_role_transport(
                    bull_sector=sc_bull,
                    cat_event_id=ev_gap["cat"],
                    propose_all_observe=True,
                ),
                clock=lambda: instant(f"{td_gap}T09:05:00Z"),
            )
            _promote_receipt_and_brief_to_live_for_test(root=root, run_id="live-d6-after-gap")
            record_v3_signoff(
                run_id="live-d6-after-gap",
                verdict="approved",
                reviewer="owner",
                data_dir=root,
                signed_at_utc=f"{td_gap}T09:30:00Z",
            )

            s_gap = summarize_v3_acceptance(data_dir=root, as_of_utc=f"{td_gap}T10:00:00Z")
            self.assertEqual(len(s_gap["track1"]["eligible_unique_dates"]), 5)
            self.assertEqual(s_gap["track1"]["best_consecutive_days"], 4)
            self.assertFalse(s_gap["track1_engineering_closed"])

            # Day 4 (index 4) first runs with Role 0 skipped -> STILL breaks streak!
            td5 = run_days[4]
            ev5 = _seed_events_for_day(
                root / "v3_events.sqlite3",
                eval_td=td5,
                cat_day=days[8],
                future_td=days[11],
                bull_sector=sc_bull,
                other_sector=sc_other,
                include_tier_b=False,
            )
            run_v3_daily_pipeline(
                trade_date=td5,
                run_id="live-d5-r0-skip",
                as_of_utc=f"{td5}T09:00:00Z",
                data_dir=root,
                skip_collect=True,
                llm_transport=_make_three_role_transport(
                    bull_sector=sc_bull,
                    cat_event_id=ev5["cat"],
                    propose_all_observe=True,
                ),
                clock=lambda: instant(f"{td5}T09:05:00Z"),
            )
            _promote_receipt_and_brief_to_live_for_test(
                root=root,
                run_id="live-d5-r0-skip",
                full_three_role=False,
            )
            record_v3_signoff(
                run_id="live-d5-r0-skip",
                verdict="approved",
                reviewer="owner",
                data_dir=root,
                signed_at_utc=f"{td5}T09:30:00Z",
            )
            s_r0skip = summarize_v3_acceptance(data_dir=root, as_of_utc=f"{td_gap}T10:00:00Z")
            self.assertEqual(s_r0skip["track1"]["best_consecutive_days"], 4)

            # Now run valid full 3-role on Day 4 -> bridges streak to 6 consecutive days (>=5)!
            _seed_events_for_day(
                root / "v3_events.sqlite3",
                eval_td=td5,
                cat_day=days[8],
                future_td=days[11],
                bull_sector=sc_bull,
                other_sector=sc_other,
                include_tier_b=True,
            )
            run_v3_daily_pipeline(
                trade_date=td5,
                run_id="live-d5-full",
                as_of_utc=f"{td5}T09:10:00Z",
                data_dir=root,
                skip_collect=True,
                llm_transport=_make_three_role_transport(
                    bull_sector=sc_bull,
                    cat_event_id=ev5["cat"],
                    propose_all_observe=True,
                ),
                clock=lambda: instant(f"{td5}T09:15:00Z"),
            )
            _promote_receipt_and_brief_to_live_for_test(root=root, run_id="live-d5-full", full_three_role=True)
            record_v3_signoff(
                run_id="live-d5-full",
                verdict="approved",
                reviewer="owner",
                data_dir=root,
                signed_at_utc=f"{td5}T09:30:00Z",
            )

            # Still blocked by missing M3 drill + missing CI attestation
            s_pre_drill = summarize_v3_acceptance(data_dir=root, as_of_utc=f"{td_gap}T10:00:00Z")
            self.assertGreaterEqual(s_pre_drill["track1"]["best_consecutive_days"], 5)
            self.assertFalse(s_pre_drill["track1_engineering_closed"])
            self.assertIn("controlled_m3_drills:0/1", s_pre_drill["track1"]["blocking_gaps"])
            self.assertIn("dual_os_ci_attestation_missing", s_pre_drill["track1"]["blocking_gaps"])

            # Create independent drill brief root (must NOT pollute formal partition; Tier A catalyst -> L2 card)
            _seed_market_window(
                root / "v3_market.sqlite3",
                days[:6],
                bull_sectors={sc_bull: ["100", "102", "104", "106", "108", "112"]},
                record_kind="drill",
            )
            ev_drill = _seed_events_for_day(
                root / "v3_events.sqlite3",
                eval_td=days[5],
                cat_day=days[4],
                future_td=days[7],
                bull_sector=sc_bull,
                other_sector=sc_other,
                record_kind="drill",
                include_tier_b=False,
            )
            drill_run = run_v3_daily_pipeline(
                trade_date=days[5],
                run_id="drill-m3-root",
                as_of_utc=f"{days[5]}T09:00:00Z",
                data_dir=root,
                record_kind="drill",
                input_record_kind="drill",
                skip_collect=True,
                llm_transport=_make_three_role_transport(
                    bull_sector=sc_bull,
                    cat_event_id=ev_drill["cat"],
                ),
                clock=lambda: instant(f"{days[5]}T09:05:00Z"),
            )
            # Empty sector_eval_revisions MUST be rejected for controlled M3 drill (P0-5)!
            with self.assertRaises(Invalid):
                correct_v3_brief(
                    data_dir=root,
                    root_id=str(drill_run["m3_root_id"]),
                    record_kind="drill",
                    public_summary_zh="核对数据后修订板块结论",
                    factual_corrections=[
                        {
                            "field_zh": "催化事件口径",
                            "original_text": "初稿口径",
                            "corrected_text": "更正后口径",
                            "reason_zh": "复核数据更正",
                        }
                    ],
                    sector_eval_revisions=[],
                    is_drill=True,
                )
            # Cross-kind drill (formal root marked is_drill=True) MUST be rejected!
            with self.assertRaises(Invalid):
                correct_v3_brief(
                    data_dir=root,
                    root_id=str(drill_run["m3_root_id"]),
                    record_kind="formal",
                    public_summary_zh="跨类型演练拒绝",
                    factual_corrections=[
                        {
                            "field_zh": "口径",
                            "original_text": "旧",
                            "corrected_text": "新",
                            "reason_zh": "测试",
                        }
                    ],
                    sector_eval_revisions=[
                        {"sector_code": sc_bull, "corrected_final_level": "L3", "correction_reason": "降级复核"}
                    ],
                    is_drill=True,
                )

            # Valid non-empty separated eval delta M3 drill passes
            drill_corr = correct_v3_brief(
                data_dir=root,
                root_id=str(drill_run["m3_root_id"]),
                record_kind="drill",
                public_summary_zh="经复核后将原关注板块下调至观察并保留原稿不可变",
                factual_corrections=[
                    {
                        "field_zh": "行业催化核验",
                        "original_text": "初稿视为已确认利好",
                        "corrected_text": "复核后暂维持观察口径",
                        "reason_zh": "演练验证零来源更正附页与分表评估",
                    }
                ],
                sector_eval_revisions=[
                    {
                        "sector_code": sc_bull,
                        "corrected_final_level": "L3",
                        "correction_reason": "演练降级至观察并校验分表评估生成",
                    }
                ],
                is_drill=True,
                drill_id="m3-drill-001",
                clock=lambda: instant(f"{days[5]}T11:00:00Z"),
            )
            self.assertEqual(drill_corr["drill_record"]["reminder_acks_written"], 0)
            self.assertTrue(drill_corr["drill_record"]["chain_verified"])

            # Still blocked until dual-OS CI attestation is recorded
            s_pre_ci = summarize_v3_acceptance(data_dir=root, as_of_utc=f"{td_gap}T10:00:00Z")
            self.assertFalse(s_pre_ci["track1_engineering_closed"])
            self.assertEqual(s_pre_ci["track1"]["blocking_gaps"], ["dual_os_ci_attestation_missing"])

            # Record dual-OS CI attestation (exact 40-char SHA; 7-char prefix rejected) -> V3_ENGINEERING_CLOSED!
            with self.assertRaises(Invalid):
                record_ci_attestation(
                    data_dir=root,
                    head_sha="4c6d41c",
                    run_id="999998",
                    run_url="https://github.com/example/repo/actions/runs/999998",
                    ubuntu_conclusion="success",
                    windows_conclusion="success",
                    recorded_at_utc=f"{td_gap}T09:50:00Z",
                )
            test_sha40 = "a" * 40
            record_ci_attestation(
                data_dir=root,
                head_sha=test_sha40,
                run_id="999999",
                run_url="https://github.com/example/repo/actions/runs/999999",
                ubuntu_conclusion="success",
                windows_conclusion="success",
                recorded_at_utc=f"{td_gap}T09:50:00Z",
            )
            # P1-6: Without expected_ci_head_sha, default binds strictly to current repo HEAD (not stale test_sha40)
            s_wrong_head = summarize_v3_acceptance(data_dir=root, as_of_utc=f"{td_gap}T10:00:00Z")
            self.assertFalse(s_wrong_head["track1_engineering_closed"])
            self.assertIn("matching_head_sha_ci_attestation_missing", s_wrong_head["track1"]["blocking_gaps"])

            s_closed = summarize_v3_acceptance(
                data_dir=root,
                as_of_utc=f"{td_gap}T10:00:00Z",
                expected_ci_head_sha=test_sha40,
            )
            self.assertTrue(s_closed["track1_engineering_closed"])
            self.assertEqual(s_closed["track1_status"], "V3_ENGINEERING_CLOSED")

            # P1-5: Querying summary before day 1 cutoff must NOT leak future runs, signoffs, drills, or CI!
            s_past = summarize_v3_acceptance(
                data_dir=root,
                as_of_utc=f"{days[0]}T09:00:00Z",
                expected_ci_head_sha=test_sha40,
            )
            self.assertFalse(s_past["track1_engineering_closed"])
            self.assertEqual(s_past["track1"]["best_consecutive_days"], 0)
            self.assertEqual(len(s_past["track1"]["verified_controlled_m3_drills"]), 0)
            self.assertFalse(s_past["track1"]["dual_os_ci"]["verified"])

            # P1-4: Cloning a signed receipt and modifying trade_date must NOT bypass date-hash binding!
            orig_rec_p = root / "receipts" / "formal" / "live-d1.receipt.json"
            cloned_rec = json.loads(orig_rec_p.read_text(encoding="utf-8"))
            cloned_rec["trade_date"] = days[12]
            (root / "receipts" / "formal" / "live-d1-cloned.receipt.json").write_text(
                json.dumps(cloned_rec, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
            )
            s_cloned = summarize_v3_acceptance(
                data_dir=root,
                as_of_utc=f"{days[13]}T10:00:00Z",
                expected_ci_head_sha=test_sha40,
            )
            self.assertNotIn(days[12], s_cloned["track1"]["eligible_unique_dates"])
            (root / "receipts" / "formal" / "live-d1-cloned.receipt.json").unlink()

            # Tampering 1 byte of brief.md immediately invalidates Track 1!
            tamper_path = resolve_v3_brief_run_dir(root / "briefs", "formal", "live-d3") / "brief.md"
            tamper_path.write_text(tamper_path.read_text(encoding="utf-8") + " ", encoding="utf-8")
            s_tampered = summarize_v3_acceptance(
                data_dir=root,
                as_of_utc=f"{td_gap}T10:00:00Z",
                expected_ci_head_sha=test_sha40,
            )
            self.assertFalse(s_tampered["track1_engineering_closed"])

    def test_track2_20_days_30_dedup_t5_boundary_ci_block_and_zero_regression(self) -> None:
        cal = build_builtin_v3_calendar()
        # 32 consecutive trading days (days 0..4 lookback, 5..24 = 20 formal days, 25..31 = T+5 settlement horizon)
        days = sorted(d for d in cal.trading_days if "2026-08-03" <= d <= "2026-10-30")[:32]
        codes = list(_all_sector_codes())
        sc_a, sc_b = codes[0], codes[1]
        tax = load_v2_taxonomy()
        v2_con = load_v2_contract()
        v3_con = load_v3_extension_contract(v2_contract=v2_con, v2_taxonomy=tax)
        cur_thresh = current_thresholds_sha256(v2_con)
        cur_v3_fp = v3_contract_fingerprint(v2_contract=v2_con, v2_taxonomy=tax, v3_contract=v3_con)

        with tempfile.TemporaryDirectory() as td_tmp:
            root = Path(td_tmp) / "v3_track2"
            root.mkdir(parents=True, exist_ok=True)
            _seed_market_window(
                root / "v3_market.sqlite3",
                days,
                bull_sectors={
                    sc_a: [str(100 + i * 2) for i in range(len(days))],
                    sc_b: [str(100 + i * 2) for i in range(len(days))],
                },
                include_constituents=False,
            )
            init_v3_outbound_policy(root, allow_external_model_input=True)

            # Seed 20 formal live runs with exactly 29 deduplicated T+5 directional samples:
            # First 10 days -> 2 selected sectors (sc_a, sc_b) = 20 samples;
            # Next 9 days -> 1 selected sector (sc_a) = 9 samples (total 29 across 19 days);
            # 20th day -> 0 selected sectors initially (still 29/30!)
            from market_intelligence.v2_adjudicator import adjudicate_stage3
            from market_intelligence.v2_formulas import evaluate_all_formulas
            from market_intelligence.v3_evaluation import run_shadow_evaluation
            from market_intelligence.v3_formulas import build_v3_shadow_candidate_fn

            def _seed_formal_live_day(
                day_idx: int,
                run_id: str,
                selected_sectors: list[str],
                with_shadow: bool = False,
                seed_events: bool = True,
            ):
                td = days[day_idx]
                as_of = normalize_utc_key(f"{td}T09:00:00Z")
                if seed_events:
                    _seed_events_for_day(
                        root / "v3_events.sqlite3",
                        eval_td=td,
                        cat_day=days[day_idx - 1],
                        future_td=days[day_idx + 2],
                        bull_sector=sc_a,
                        other_sector=sc_b,
                        include_tier_b=False,
                    )
                    with V3EventStore(root / "v3_events.sqlite3", clock=lambda _td=td: instant(f"{_td}T08:30:00Z")) as estore:
                        estore.ingest_normalized_events(
                            [
                                {
                                    "record_kind": "formal",
                                    "source_tier": "tier_a_official",
                                    "source_id": "fed_press",
                                    "source_license": "fed_public_official",
                                    "locator": f"https://www.federalreserve.gov/newsevents/pressreleases/t2b{td.replace('-', '')}.htm",
                                    "evidence_id": f"evi-t2b-{td}",
                                    "run_id": f"seed-t2b-{td}",
                                    "title": "行业专项支持政策正式出台提升预期",
                                    "summary": "官方正式公告落地支持行业发展。",
                                    "subject": "行业主管部门",
                                    "action": "policy_release",
                                    "object_name": f"行业支持-{td}",
                                    "report_period": td[:7],
                                    "published_at": f"{days[day_idx - 1]}T06:00:00Z",
                                    "received_at": f"{days[day_idx - 1]}T06:05:00Z",
                                    "event_date": days[day_idx - 1],
                                    "date_precision": "exact_day",
                                    "impact_sectors": [sc_b],
                                    "impact_level": "high",
                                    "direction": "positive",
                                    "has_occurrence_cue": True,
                                    "has_rumor_cue": False,
                                }
                            ],
                            record_kind="formal",
                        )
                        resolve_tier_a_events(estore, trade_date=td, as_of_utc=as_of, record_kind="formal")
                frozen = freeze_inputs(
                    run_id=run_id,
                    trade_date=td,
                    as_of_utc=as_of,
                    market_store=root / "v3_market.sqlite3",
                    event_store=root / "v3_events.sqlite3",
                    record_kind="formal",
                    input_record_kind="formal",
                    calendar=cal,
                )
                s3_rep = adjudicate_stage3(
                    frozen.snapshot,
                    evaluate_all_formulas(frozen.snapshot, contract=v2_con, taxonomy=tax),
                    contract=v2_con,
                    taxonomy=tax,
                )
                rows_31 = []
                for sec in tax.sectors:
                    sc = sec.sector_code
                    if sc in selected_sectors:
                        rows_31.append(
                            {
                                "sector_code": sc,
                                "name_zh": sec.name_zh,
                                "final_level": "L2",
                                "directional_side": "buy",
                                "in_top3": True,
                                "top3_rank": selected_sectors.index(sc) + 1,
                                "status": "selected",
                                "gate_stage": "passed_selected",
                                "risk_verdict": "APPROVE",
                                "gate_reasons": [],
                            }
                        )
                    else:
                        rows_31.append(
                            {
                                "sector_code": sc,
                                "name_zh": sec.name_zh,
                                "final_level": "L3",
                                "directional_side": "observe",
                                "in_top3": False,
                                "top3_rank": None,
                                "status": "blocked",
                                "gate_stage": "formula_not_met",
                                "risk_verdict": "NOT_PROPOSED",
                                "gate_reasons": [],
                            }
                        )
                rep_obj = {
                    "run_id": run_id,
                    "trade_date": td,
                    "as_of_utc": as_of,
                    "record_kind": "formal",
                    "input_record_kind": "formal",
                    "replay_tag": "point_in_time",
                    "taxonomy_version": frozen.taxonomy_version,
                    "v3_contract_fingerprint": cur_v3_fp,
                    "content_fingerprint": frozen.content_fingerprint,
                    "execution_mode": "v3_three_role_adjudicated",
                    "transport_mode": "live_deepseek",
                    "llm_posts_used": 3,
                    "full_three_role_eligible": True,
                    "sector_rows_31": rows_31,
                    "stage3_report": s3_rep,
                }
                formal_rows = build_formal_eval_rows_31(review_report=rep_obj, frozen=frozen, taxonomy=tax)
                eval_rec = record_evaluation(
                    frozen=frozen,
                    arms={FORMAL_ARM_ID: formal_rows},
                    record_kind="formal",
                    llm_posts_used=3,
                    baseline_arm_id=FORMAL_ARM_ID,
                    ranking_version=FORMAL_TOP3_RANKING_VERSION,
                    root=root,
                    eval_db=root / "v3_eval.sqlite3",
                    calendar=cal,
                )
                # Write committed minimal brief + manifest + receipt
                bdir = root / "briefs" / "formal" / run_id
                bdir.mkdir(parents=True, exist_ok=True)
                brief_bytes = f"# A股盘后研究简报 {td}\n".encode("utf-8")
                (bdir / "brief.md").write_bytes(brief_bytes)
                import hashlib

                b_sha = hashlib.sha256(brief_bytes).hexdigest()
                beval = {
                    "schema_version": 1,
                    "run_id": run_id,
                    "trade_date": td,
                    "as_of_utc": as_of,
                    "record_kind": "formal",
                    "input_record_kind": "formal",
                    "replay_tag": "point_in_time",
                    "taxonomy_version": frozen.taxonomy_version,
                    "thresholds_sha256": cur_thresh,
                    "v3_contract_fingerprint": cur_v3_fp,
                    "content_fingerprint": frozen.content_fingerprint,
                    "execution_mode": "v3_three_role_adjudicated",
                    "transport_mode": "live_deepseek",
                    "ranking_version": FORMAL_TOP3_RANKING_VERSION,
                    "llm_posts_used": 3,
                    "full_three_role_eligible": True,
                    "sector_rows_31": rows_31,
                    "brief_sha256": b_sha,
                }
                ev_bytes = (json.dumps(beval, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8")
                (bdir / "brief.eval.json").write_bytes(ev_bytes)
                e_sha = hashlib.sha256(ev_bytes).hexdigest()
                man = {
                    "status": "COMMITTED",
                    "run_id": run_id,
                    "record_kind": "formal",
                    "trade_date": td,
                    "as_of_utc": as_of,
                    "brief_path": str(bdir / "brief.md"),
                    "eval_path": str(bdir / "brief.eval.json"),
                    "brief_sha256": b_sha,
                    "eval_sha256": e_sha,
                    "publication_fingerprint": digest(
                        canonical(
                            {
                                "run_id": run_id,
                                "record_kind": "formal",
                                "trade_date": td,
                                "as_of_utc": as_of,
                                "brief_sha256": b_sha,
                                "eval_sha256": e_sha,
                            }
                        )
                    ),
                }
                (bdir / "publish_manifest.json").write_text(
                    json.dumps(man, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8"
                )
                shadow_info = None
                if with_shadow:
                    sh_id = f"{run_id}_shadow"
                    cand_fn = build_v3_shadow_candidate_fn(
                        market_store=root / "v3_market.sqlite3",
                        mode="v3-f19-vol-guard",
                        calendar=cal,
                        record_kind="shadow",
                    )
                    sh_res = run_shadow_evaluation(
                        run_id=sh_id,
                        trade_date=td,
                        as_of_utc=as_of,
                        root=root,
                        market_db=root / "v3_market.sqlite3",
                        event_db=root / "v3_events.sqlite3",
                        eval_db=root / "v3_eval.sqlite3",
                        candidate="v3-f19-vol-guard",
                        candidate_fn=cand_fn,
                        record_kind="shadow",
                        input_record_kind="formal",
                        calendar=cal,
                    )
                    shadow_info = {"shadow_run_id": sh_id, "eval_artifact_sha256": sh_res["eval_artifact_sha256"]}

                rdir = root / "receipts" / "formal"
                rdir.mkdir(parents=True, exist_ok=True)
                receipt = {
                    "schema_version": 1,
                    "status": "COMPLETED",
                    "run_id": run_id,
                    "trade_date": td,
                    "as_of_utc": as_of,
                    "record_kind": "formal",
                    "input_record_kind": "formal",
                    "replay_tag": "point_in_time",
                    "anchor_eligible_for_forward_stats": True,
                    "thresholds_sha256": cur_thresh,
                    "v3_contract_fingerprint": cur_v3_fp,
                    "content_fingerprint": frozen.content_fingerprint,
                    "execution_mode": "v3_three_role_adjudicated",
                    "transport_mode": "live_deepseek",
                    "llm_posts_used": 3,
                    "full_three_role_eligible": True,
                    "collection_evidence": {"live_network_collected": True},
                    "brief_run_dir": str(bdir),
                    "brief_sha256": b_sha,
                    "brief_eval_sha256": e_sha,
                    "formal_eval_sha256": eval_rec["eval_artifact_sha256"],
                    "shadow_ablation": shadow_info,
                }
                (rdir / f"{run_id}.receipt.json").write_text(
                    json.dumps(receipt, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8"
                )

            # 19 days -> 10*2 + 9*1 = 29 samples
            for k in range(19):
                sel = [sc_a, sc_b] if k < 10 else [sc_a]
                _seed_formal_live_day(5 + k, f"t2-d{k + 1:02d}", sel, with_shadow=(k == 0))
            # Duplicate same-day same-sector run on day 0 MUST NOT inflate dedup count from 29 to 31!
            _seed_formal_live_day(5, "t2-d01-dup", [sc_a, sc_b], with_shadow=False, seed_events=False)

            settle_as_of = f"{days[30]}T10:00:00Z"
            backfill_v3_daily(as_of_utc=settle_as_of, data_dir=root, record_kinds=("formal", "shadow"))

            # 19 live days, 29 dedup T+5 samples -> NOT validated
            s19 = summarize_v3_acceptance(data_dir=root, as_of_utc=settle_as_of)
            self.assertEqual(s19["track2"]["accumulated_live_days"], 19)
            self.assertEqual(s19["track2"]["accumulated_dedup_matured_t5_samples"], 29)
            self.assertFalse(s19["track2_research_validated"])

            # 20th live day with 0 directional cards -> 20 days, still 29/30 samples -> NOT validated
            _seed_formal_live_day(5 + 19, "t2-d20-zero", [], with_shadow=False)
            backfill_v3_daily(as_of_utc=settle_as_of, data_dir=root, record_kinds=("formal",))
            s20_29 = summarize_v3_acceptance(data_dir=root, as_of_utc=settle_as_of)
            self.assertEqual(s20_29["track2"]["accumulated_live_days"], 20)
            self.assertEqual(s20_29["track2"]["accumulated_dedup_matured_t5_samples"], 29)
            self.assertFalse(s20_29["track2_research_validated"])

            # Future-settlement leak check: querying BEFORE settlement cutoff sees 0 matured samples!
            s_early = summarize_v3_acceptance(data_dir=root, as_of_utc=f"{days[6]}T10:00:00Z")
            self.assertEqual(s_early["track2"]["accumulated_dedup_matured_t5_samples"], 0)

            # Add 30th unique (trade_date, sector_code) T+5 sample on day 20 -> V3_RESEARCH_VALIDATED!
            _seed_formal_live_day(5 + 19, "t2-d20-hit30", [sc_a], with_shadow=False, seed_events=False)
            backfill_v3_daily(as_of_utc=settle_as_of, data_dir=root, record_kinds=("formal",))
            s20_30 = summarize_v3_acceptance(data_dir=root, as_of_utc=settle_as_of)
            self.assertEqual(s20_30["track2"]["accumulated_live_days"], 20)
            self.assertEqual(s20_30["track2"]["accumulated_dedup_matured_t5_samples"], 30)
            self.assertTrue(s20_30["track2_research_validated"])
            self.assertEqual(s20_30["track2_status"], "V3_RESEARCH_VALIDATED")

            # Negative gates: CI network fail-closed, non-trading day, pre-close live, non-positive liquidity
            with patch.dict(os.environ, {"CI": "true", "GITHUB_ACTIONS": "true"}):
                with self.assertRaises(Invalid):
                    run_v3_daily_pipeline(
                        trade_date=days[5],
                        data_dir=root,
                        allow_network=True,
                    )
                with self.assertRaises(Invalid):
                    backfill_v3_daily(
                        as_of_utc=settle_as_of,
                        data_dir=root,
                        trade_dates=[days[5]],
                        allow_network=True,
                    )

            with self.assertRaises(Invalid):
                run_v3_daily_pipeline(trade_date="2026-12-05", data_dir=root, skip_collect=True)  # Saturday

            with self.assertRaises(Invalid):
                run_v3_daily_pipeline(
                    trade_date=days[5],
                    data_dir=root,
                    skip_collect=True,
                    min_avg_daily_turnover_cny="0",
                )

            with patch.dict(os.environ, {"CI": "", "GITHUB_ACTIONS": ""}):
                with self.assertRaises(Invalid):
                    run_v3_daily_pipeline(
                        trade_date=days[5],
                        run_id="pre-close-deny",
                        as_of_utc=f"{days[5]}T05:00:00Z",  # 13:00 CST before 15:00 close
                        data_dir=root,
                        allow_network=True,
                        skip_collect=True,
                    )

        # Zero-regression checks on V1/V2/V3 frozen invariants
        validate_v2_contracts()
        validate_v3_contracts()
        with self.assertRaises(Invalid):
            research.safe_text("建议买入", "claim")

    def test_codex_r1_p1_and_p2_security_and_acceptance_regressions(self) -> None:
        cal = build_builtin_v3_calendar()
        days = sorted(d for d in cal.trading_days if "2026-12-01" <= d <= "2026-12-22")[:12]
        eval_td, cat_day, future_td = days[5], days[4], days[7]
        codes = list(_all_sector_codes())
        sc_bull, sc_other = codes[0], codes[1]

        with tempfile.TemporaryDirectory() as td_tmp:
            root = Path(td_tmp) / "v3_r1_reg"
            root.mkdir(parents=True, exist_ok=True)
            _seed_market_window(
                root / "v3_market.sqlite3",
                days,
                bull_sectors={sc_bull: [str(100 + i * 2) for i in range(len(days))]},
            )
            ev_ids = _seed_events_for_day(
                root / "v3_events.sqlite3",
                eval_td=eval_td,
                cat_day=cat_day,
                future_td=future_td,
                bull_sector=sc_bull,
                other_sector=sc_other,
                include_tier_b=True,
            )
            init_v3_outbound_policy(root, allow_external_model_input=True)

            # P1-1: Offline injected market_transport MUST NOT receive live env TUSHARE_TOKEN / DATA369_API_KEY
            seen_req_bytes: list[bytes] = []
            seen_collect_kwargs: list[dict[str, object]] = []

            def _capture_market_transport(req: dict[str, object]):
                seen_req_bytes.append(json.dumps(req, default=str).encode("utf-8"))
                return 500, {}, b"{}"

            from market_intelligence import v3_daily as _v3d_mod

            orig_collect = _v3d_mod.collect_market_day

            def _spy_collect(*args, **kwargs):
                seen_collect_kwargs.append(dict(kwargs))
                return orig_collect(*args, **kwargs)

            with (
                patch.dict(
                    os.environ,
                    {"TUSHARE_TOKEN": "SECRET_TS_SHOULD_NEVER_LEAK", "DATA369_API_KEY": "SECRET_369_NEVER_LEAK"},
                ),
                patch.object(_v3d_mod, "collect_market_day", side_effect=_spy_collect),
            ):
                try:
                    run_v3_daily_pipeline(
                        trade_date=eval_td,
                        run_id="r-p1-1-sec",
                        as_of_utc=f"{eval_td}T09:00:00Z",
                        data_dir=root,
                        allow_network=False,
                        skip_collect=False,
                        market_transport=_capture_market_transport,
                        clock=lambda: instant(f"{eval_td}T09:05:00Z"),
                    )
                except Invalid:
                    pass
            self.assertEqual(len(seen_collect_kwargs), 1)
            self.assertIsNone(seen_collect_kwargs[0].get("tushare_token"))
            self.assertIsNone(seen_collect_kwargs[0].get("api_key_369"))
            joined = b"".join(seen_req_bytes)
            self.assertNotIn(b"SECRET_TS_SHOULD_NEVER_LEAK", joined)
            self.assertNotIn(b"SECRET_369_NEVER_LEAK", joined)

            # P1-8: Crash at after_ack_before_commit (PENDING_ACK manifest) recovers with 0 LLM calls & 0 dup ACKs
            calls: list[str] = []

            def _crash_after_ack(stage: str) -> None:
                if stage == "after_ack_before_commit":
                    raise RuntimeError("simulated_crash_after_ack_before_commit")

            with self.assertRaises(RuntimeError):
                run_v3_daily_pipeline(
                    trade_date=eval_td,
                    run_id="r-p1-8-staged",
                    as_of_utc=f"{eval_td}T09:00:00Z",
                    data_dir=root,
                    skip_collect=True,
                    llm_transport=_make_three_role_transport(
                        bull_sector=sc_bull,
                        cat_event_id=ev_ids["cat"],
                        call_counter=calls,
                    ),
                    clock=lambda: instant(f"{eval_td}T09:05:00Z"),
                    fault_hook=_crash_after_ack,
                )
            self.assertEqual(len(calls), 3)
            bdir = resolve_v3_brief_run_dir(root / "briefs", "formal", "r-p1-8-staged")
            staged_m = json.loads((bdir / "publish_manifest.json").read_text(encoding="utf-8"))
            self.assertEqual(staged_m["status"], "PENDING_ACK")
            with closing(sqlite3.connect(root / "v3_events.sqlite3")) as conn:
                acks_pre = conn.execute(
                    "SELECT COUNT(*) FROM v3_event_reminder_acks WHERE run_id = 'r-p1-8-staged'"
                ).fetchone()[0]
            self.assertEqual(acks_pre, 1)

            # P1-8 edge 1: Mismatched cutoff on staged recovery MUST fail before committing or touching ACKs
            with self.assertRaises(Invalid):
                run_v3_daily_pipeline(
                    trade_date=eval_td,
                    run_id="r-p1-8-staged",
                    as_of_utc=f"{eval_td}T10:00:00Z",
                    data_dir=root,
                    skip_collect=True,
                )
            self.assertEqual(
                json.loads((bdir / "publish_manifest.json").read_text(encoding="utf-8"))["status"],
                "PENDING_ACK",
            )
            # P1-8 edge 2: Even if upcoming event is rescheduled to revision 2 post-ACK, recovery skips already-persisted ACK cleanly!
            confirm_v3_events(
                data_dir=root,
                record_kind="formal",
                event_id=ev_ids["upcoming"],
                action="reschedule",
                trade_date=eval_td,
                as_of_utc=f"{eval_td}T09:05:30Z",
                rescheduled_date=days[8],
                note="推迟一天发布",
                clock=lambda: instant(f"{eval_td}T09:05:30Z"),
            )

            rec = run_v3_daily_pipeline(
                trade_date=eval_td,
                run_id="r-p1-8-staged",
                as_of_utc=f"{eval_td}T09:00:00Z",
                data_dir=root,
                skip_collect=True,
                llm_transport=lambda _r: (_ for _ in ()).throw(AssertionError("must not call LLM during recovery")),
                clock=lambda: instant(f"{eval_td}T09:06:00Z"),
            )
            self.assertEqual(rec["status"], "RECOVERED_COMPLETED")
            with closing(sqlite3.connect(root / "v3_events.sqlite3")) as conn:
                acks_post = conn.execute(
                    "SELECT COUNT(*) FROM v3_event_reminder_acks WHERE run_id = 'r-p1-8-staged'"
                ).fetchone()[0]
            self.assertEqual(acks_post, 1)

            # P1-2: Cross-partition confirm rejected; default confirm without as_of_utc/clock succeeds
            with self.assertRaises(Invalid):
                confirm_v3_events(
                    data_dir=root,
                    record_kind="drill",
                    event_id=ev_ids["tier_b"],
                    action="confirm",
                    trade_date=eval_td,
                    direction="positive",
                    impact_level="medium",
                    impact_sectors=[sc_other],
                    actual_event_date=eval_td,
                )
            ok_default_cf = confirm_v3_events(
                data_dir=root,
                record_kind="formal",
                event_id=ev_ids["tier_b"],
                action="confirm",
                trade_date=eval_td,
                direction="positive",
                impact_level="medium",
                impact_sectors=[sc_other],
                actual_event_date=eval_td,
            )
            self.assertEqual(ok_default_cf["status"], "OK")

            # P1-3 & P2-1: drill runs in isolated budget/drill dir (no conflict with formal), and L3->L3 drill is rejected!
            _seed_market_window(
                root / "v3_market.sqlite3",
                days[:6],
                bull_sectors={sc_bull: [str(100 + i * 2) for i in range(6)]},
                record_kind="drill",
            )
            ev_d = _seed_events_for_day(
                root / "v3_events.sqlite3",
                eval_td=eval_td,
                cat_day=cat_day,
                future_td=future_td,
                bull_sector=sc_bull,
                other_sector=sc_other,
                record_kind="drill",
                include_tier_b=False,
            )
            d_run = run_v3_daily_pipeline(
                trade_date=eval_td,
                run_id="r-p1-3-drill",
                as_of_utc=f"{eval_td}T09:00:00Z",
                data_dir=root,
                record_kind="drill",
                input_record_kind="drill",
                skip_collect=True,
                llm_transport=_make_three_role_transport(bull_sector=sc_bull, cat_event_id=ev_d["cat"]),
                clock=lambda: instant(f"{eval_td}T09:05:00Z"),
            )
            self.assertEqual(d_run["execution_mode"], "v3_three_role_adjudicated")
            with self.assertRaises(Invalid):
                correct_v3_brief(
                    data_dir=root,
                    root_id=str(d_run["m3_root_id"]),
                    record_kind="drill",
                    public_summary_zh="零变化演练应被拒绝",
                    factual_corrections=[
                        {
                            "field_zh": "演练校验",
                            "original_text": "观察",
                            "corrected_text": "仍观察",
                            "reason_zh": "测试拒绝零变化",
                        }
                    ],
                    sector_eval_revisions=[
                        {"sector_code": sc_other, "corrected_final_level": "L3", "correction_reason": "零变化"}
                    ],
                    is_drill=True,
                )

            # P2-1: shadow_with_llm uses isolated budget/shadow dir (distinct from budget/formal)
            sh_llm = run_v3_daily_pipeline(
                trade_date=eval_td,
                run_id="r-p2-1-sh-llm",
                as_of_utc=f"{eval_td}T09:00:00Z",
                data_dir=root,
                record_kind="shadow",
                input_record_kind="formal",
                skip_collect=True,
                shadow_with_llm=True,
                llm_transport=_make_three_role_transport(
                    bull_sector=sc_bull,
                    cat_event_id=ev_ids["cat"],
                    propose_all_observe=True,
                ),
                clock=lambda: instant(f"{eval_td}T09:05:00Z"),
            )
            self.assertEqual(sh_llm["status"], "COMPLETED")
            self.assertTrue((root / "budget" / "shadow" / "v3_budget_shadow.sqlite3").is_file())

            # P1-7: Removing candidate arm rows from shadow_eval_outcomes causes ablation_ready=False
            backfill_v3_daily(
                as_of_utc=f"{days[10]}T10:00:00Z",
                data_dir=root,
                record_kinds=("formal", "shadow"),
            )
            rep_ok = generate_v3_research_report(
                data_dir=root,
                as_of_utc=f"{days[10]}T10:00:00Z",
                include_non_live_formal_for_offline_audit=True,
            )
            self.assertTrue(rep_ok["ablation_and_confusion"]["ablation_ready"])
            with closing(sqlite3.connect(root / "v3_eval.sqlite3")) as conn:
                conn.execute("DELETE FROM shadow_eval_outcomes WHERE arm_id != 'v2_baseline'")
                conn.commit()
            rep_missing_cand = generate_v3_research_report(
                data_dir=root,
                as_of_utc=f"{days[10]}T10:00:00Z",
                include_non_live_formal_for_offline_audit=True,
            )
            self.assertFalse(rep_missing_cand["ablation_and_confusion"]["ablation_ready"])

            # P2-2: build_formal_eval_rows_31 rejects final_level exceeding S3 max_allowed_level
            frozen = freeze_inputs(
                run_id="r-p2-2-cap",
                trade_date=eval_td,
                as_of_utc=f"{eval_td}T09:00:00Z",
                market_store=root / "v3_market.sqlite3",
                event_store=root / "v3_events.sqlite3",
                record_kind="formal",
                input_record_kind="formal",
                calendar=cal,
            )
            from market_intelligence.v2_adjudicator import adjudicate_stage3
            from market_intelligence.v2_formulas import evaluate_all_formulas

            v2_con = load_v2_contract()
            tax = load_v2_taxonomy()
            s3_rep = adjudicate_stage3(
                frozen.snapshot,
                evaluate_all_formulas(frozen.snapshot, contract=v2_con, taxonomy=tax),
                contract=v2_con,
                taxonomy=tax,
            )
            bad_rows = [
                {
                    "sector_code": sec.sector_code,
                    "name_zh": sec.name_zh,
                    "final_level": ("L2" if sec.sector_code == sc_other else "L3"),
                    "directional_side": ("buy" if sec.sector_code == sc_other else "observe"),
                    "in_top3": (sec.sector_code == sc_other),
                    "top3_rank": (1 if sec.sector_code == sc_other else None),
                    "status": ("selected" if sec.sector_code == sc_other else "blocked"),
                    "gate_stage": ("passed_selected" if sec.sector_code == sc_other else "formula_not_met"),
                    "risk_verdict": ("APPROVE" if sec.sector_code == sc_other else "NOT_PROPOSED"),
                    "gate_reasons": [],
                }
                for sec in tax.sectors
            ]
            with self.assertRaises(Invalid):
                build_formal_eval_rows_31(
                    review_report={
                        "trade_date": eval_td,
                        "as_of_utc": f"{eval_td}T09:00:00Z",
                        "content_fingerprint": frozen.content_fingerprint,
                        "sector_rows_31": bad_rows,
                        "stage3_report": s3_rep,
                    },
                    frozen=frozen,
                    taxonomy=tax,
                )

    def test_v31_live_collect_passes_none_as_of_when_unpinned_and_threads_zh_cache(self) -> None:
        cal = build_builtin_v3_calendar()
        days = sorted(d for d in cal.trading_days if "2026-12-01" <= d <= "2026-12-12")[:6]
        eval_td = days[-1]
        cat_day = days[-2]
        future_td = sorted(d for d in cal.trading_days if d > eval_td)[1]
        codes = list(_all_sector_codes())
        sc_bull, sc_other = codes[0], codes[1]

        with tempfile.TemporaryDirectory() as td_tmp:
            root = Path(td_tmp) / "v3_v31_daily"
            root.mkdir(parents=True, exist_ok=True)
            _seed_market_window(
                root / "v3_market.sqlite3",
                days,
                bull_sectors={sc_bull: ["100", "102", "104", "106", "108", "112"]},
            )
            ev_ids = _seed_events_for_day(
                root / "v3_events.sqlite3",
                eval_td=eval_td,
                cat_day=cat_day,
                future_td=future_td,
                bull_sector=sc_bull,
                other_sector=sc_other,
                include_tier_b=False,
            )
            init_v3_outbound_policy(root, allow_external_model_input=True)

            # 1) When as_of_utc=None and clock=None, collect_market_day & collect_v3_sources MUST receive as_of_utc=None
            captured_as_ofs: list[tuple[str, object]] = []

            def _fake_collect_market(**kwargs):
                captured_as_ofs.append(("market", kwargs.get("as_of_utc")))
                return {"domain_outcomes": {"core_daily": "ok"}}

            def _fake_collect_sources(**kwargs):
                captured_as_ofs.append(("sources", kwargs.get("as_of_utc")))
                return {"status": "OK"}

            from market_intelligence import v3_daily as v3_daily_mod

            with (
                patch.object(v3_daily_mod, "collect_market_day", side_effect=_fake_collect_market),
                patch.object(v3_daily_mod, "collect_v3_sources", side_effect=_fake_collect_sources),
            ):
                out_unpinned = run_v3_daily_pipeline(
                    trade_date=eval_td,
                    run_id="r-v31-unpinned-collect",
                    as_of_utc=None,
                    data_dir=root,
                    record_kind="replay",
                    input_record_kind="formal",
                    allow_backfill_replay=True,
                    skip_collect=False,
                    market_transport=lambda _r: (200, {}, b"{}"),
                    llm_transport=_make_three_role_transport(
                        bull_sector=sc_bull,
                        cat_event_id=ev_ids["cat"],
                        propose_all_observe=True,
                    ),
                    clock=None,
                )
            self.assertEqual(out_unpinned["status"], "COMPLETED")
            self.assertEqual(captured_as_ofs, [("market", None), ("sources", None)])
            # Non-formal replay run must NOT create/mutate formal zh translation cache
            self.assertFalse((root / "brief_zh_cache.json").exists())

            # 2) When as_of_utc IS explicitly pinned, collectors receive that exact cutoff
            captured_pinned: list[tuple[str, object]] = []
            pinned_ts = f"{eval_td}T09:00:00Z"

            def _fake_collect_market_p(**kwargs):
                captured_pinned.append(("market", kwargs.get("as_of_utc")))
                return {"domain_outcomes": {"core_daily": "ok"}}

            def _fake_collect_sources_p(**kwargs):
                captured_pinned.append(("sources", kwargs.get("as_of_utc")))
                return {"status": "OK"}

            with (
                patch.object(v3_daily_mod, "collect_market_day", side_effect=_fake_collect_market_p),
                patch.object(v3_daily_mod, "collect_v3_sources", side_effect=_fake_collect_sources_p),
            ):
                out_pinned = run_v3_daily_pipeline(
                    trade_date=eval_td,
                    run_id="r-v31-pinned-collect",
                    as_of_utc=pinned_ts,
                    data_dir=root,
                    record_kind="replay",
                    input_record_kind="formal",
                    allow_backfill_replay=True,
                    skip_collect=False,
                    market_transport=lambda _r: (200, {}, b"{}"),
                    llm_transport=_make_three_role_transport(
                        bull_sector=sc_bull,
                        cat_event_id=ev_ids["cat"],
                        propose_all_observe=True,
                    ),
                    clock=lambda: instant(f"{eval_td}T09:05:00Z"),
                )
            self.assertEqual(out_pinned["status"], "COMPLETED")
            from market_intelligence.v3_transport import normalize_utc_key

            norm_pinned = normalize_utc_key(pinned_ts)
            self.assertEqual(captured_pinned, [("market", norm_pinned), ("sources", norm_pinned)])


if __name__ == "__main__":
    unittest.main()
