"""Offline comprehensive verification for V3-S3 evaluation ledger, 4-bucket FN attribution, and 0-LLM shadow comparator."""

from __future__ import annotations

from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from market_intelligence import research
from market_intelligence.models import Invalid, instant
from market_intelligence.v2_contracts import load_v2_taxonomy, validate_v2_contracts
from market_intelligence.v3_calendar import build_builtin_v3_calendar, session_close_utc
from market_intelligence.v3_contracts import validate_v3_contracts
from market_intelligence.v3_evaluation import (
    DATABASE_LIMIT,
    MAX_PAGE_COUNT,
    V3EvaluationStore,
    freeze_inputs,
    record_evaluation,
    role2_hit_rates_as_of,
    run_shadow_evaluation,
    settle_outcomes,
    summarize_evaluation,
)
from market_intelligence.v3_event_resolution import apply_human_event_decision
from market_intelligence.v3_event_store import V3EventStore
from market_intelligence.v3_market_store import V3MarketStore
from market_intelligence.v3_sources import normalize_to_v3_event


def _all_sector_codes() -> tuple[str, ...]:
    return tuple(s.sector_code for s in load_v2_taxonomy().sectors)


def _python_exe() -> str:
    """Resolve real Python binary even under LibreOffice where sys.executable is a directory."""
    exe = Path(sys.executable)
    if exe.is_dir():
        for cand in (exe.parent / "python.exe", exe / "bin" / "python.exe"):
            if cand.is_file():
                return str(cand)
    return str(exe)


def _ingest_market_day(
    mstore: V3MarketStore,
    *,
    trade_date: str,
    received_at: str,
    bench_close: str = "3400",
    bench_pct: str = "0.00",
    sector_closes: dict[str, str] | None = None,
    sector_pcts: dict[str, str] | None = None,
    sector_turnovers: dict[str, str] | None = None,
    record_kind: str = "formal",
    origin_kind: str = "live_capture",
    run_suffix: str = "day",
    supersedes_batch_id: str | None = None,
) -> str:
    codes = _all_sector_codes()
    closes = sector_closes or {}
    pcts = sector_pcts or {}
    turns = sector_turnovers or {}

    bench_rows = [
        {
            "symbol": sym,
            "open": bench_close,
            "high": bench_close,
            "low": bench_close,
            "close": bench_close,
            "prev_close": "3400",
            "pct_change": bench_pct,
            "turnover_cny": "300000000000",
            "volume_shares": "10000000000",
            "ohlc_status": "obtained",
        }
        for sym in ("000001.SH", "399001.SZ", "399006.SZ")
    ]
    sec_rows = []
    for sc in codes:
        c = closes.get(sc, "1000")
        p = pcts.get(sc, "0.00")
        t = turns.get(sc, "10000000000")
        sec_rows.append(
            {
                "sector_code": sc,
                "open": c,
                "high": c,
                "low": c,
                "close": c,
                "prev_close": "1000",
                "pct_change": p,
                "turnover_cny": t,
                "volume_shares": "500000000",
                "pe_ttm": "20.0",
                "pb": "2.0",
                "ohlc_status": "obtained",
                "valuation_status": "obtained",
                "is_valid_for_coverage": True,
            }
        )
    res = mstore.ingest_domain_batch(
        {
            "run_id": f"{record_kind}-{origin_kind}-{trade_date}-{run_suffix}",
            "record_kind": record_kind,
            "origin_kind": origin_kind,
            "domain": "core_daily",
            "provider_id": "test_provider",
            "source_id": "test_bundle",
            "source_license": "personal_local_table",
            "trade_date": trade_date,
            "received_at": received_at,
            "supersedes_batch_id": supersedes_batch_id,
            "market_summary": {"total_turnover_cny": "900000000000", "turnover_status": "obtained"},
            "benchmarks": bench_rows,
            "sectors": sec_rows,
        }
    )
    return str(res["batch_id"])


def _seed_signal_history(
    v3_root: Path,
    *,
    anchor_date: str = "2026-12-08",
    anchor_received: str = "2026-12-08T08:00:00Z",
    sell_mode: bool = False,
) -> tuple[V3MarketStore, V3EventStore, list[str]]:
    """Create 12-day trading history yielding deterministic buy (or sell) multi-bucket setup."""
    cal = build_builtin_v3_calendar()
    prior_days = sorted(d for d in cal.trading_days if d <= anchor_date)[-12:]
    codes = list(_all_sector_codes())
    # Distinct test sectors:
    # idx 0: L1 candidate (with F13 confirmed event, moderate +7% 5d gain)
    # idx 1: L2 high-momentum candidate (+12% 5d gain -> in baseline L1 ranks ahead of L2; without F13 L2 beats L1)
    # idx 2: L2 candidate (TP)
    # idx 3: L2 candidate (top3_truncated in baseline, promoted in v2-no-f13-promotion if gain > idx 0)
    # idx 4: formula strong_bull/bear + confirmed event -> downgraded by optional RiskOverride -> risk_downgraded_or_rejected
    # idx 5: formula strong_bull/bear WITHOUT event -> event_unconfirmed
    # idx 6+: neutral flat -> formula_not_met
    m_path = v3_root / "v3_market.sqlite3"
    e_path = v3_root / "v3_events.sqlite3"
    clk_box = [instant("2026-12-01T08:00:00Z")]

    with V3MarketStore(m_path, clock=lambda: clk_box[0]) as mstore:
        for i, td in enumerate(prior_days[:-1]):
            rec = f"{td}T08:00:00Z"
            clk_box[0] = instant(rec)
            # Small dip before anchor so day-before close vs anchor spike generates sharp F6 & F8 & F13
            sec_c: dict[str, str] = {}
            sec_t: dict[str, str] = {}
            if i == len(prior_days) - 2:
                # Day before anchor: neutral base close=1000
                for idx_s in range(6):
                    sec_c[codes[idx_s]] = "1000"
                    sec_t[codes[idx_s]] = "10000000000"
            _ingest_market_day(
                mstore,
                trade_date=td,
                received_at=rec,
                bench_close="3400",
                bench_pct="0.00",
                sector_closes=sec_c,
                sector_turnovers=sec_t,
            )

        # Anchor day spike
        clk_box[0] = instant(anchor_received)
        a_closes: dict[str, str] = {}
        a_pcts: dict[str, str] = {}
        a_turns: dict[str, str] = {}
        if not sell_mode:
            # 0..5 all strong_bull (volume_surge_rise: ret>=0.05 & volume>=2.5x)
            gains = {
                codes[0]: ("1065", "6.50", "32000000000"),  # L1 (+6.5%) -> rank 1 in baseline, rank 4 without F13!
                codes[1]: ("1120", "12.00", "32000000000"),  # L2 (+12.0%)
                codes[2]: ("1100", "10.00", "32000000000"),  # L2 (+10.0%)
                codes[3]: ("1085", "8.50", "32000000000"),   # L2 (+8.5%) -> top3_truncated in baseline, selected without F13!
                codes[4]: ("1075", "7.50", "32000000000"),   # L2 (+7.5%) -> used in risk_downgraded tests
                codes[5]: ("1095", "9.50", "32000000000"),   # No event -> event_unconfirmed
            }
        else:
            # 0..5 all strong_bear (heavy_drop + volume_surge_drop)
            gains = {
                codes[0]: ("930", "-7.00", "32000000000"),
                codes[1]: ("880", "-12.00", "32000000000"),
                codes[2]: ("900", "-10.00", "32000000000"),
                codes[3]: ("915", "-8.50", "32000000000"),
                codes[4]: ("925", "-7.50", "32000000000"),
                codes[5]: ("905", "-9.50", "32000000000"),
            }
        for sc, (c_val, p_val, t_val) in gains.items():
            a_closes[sc] = c_val
            a_pcts[sc] = p_val
            a_turns[sc] = t_val
        _ingest_market_day(
            mstore,
            trade_date=anchor_date,
            received_at=anchor_received,
            bench_close="3400",
            bench_pct="0.00",
            sector_closes=a_closes,
            sector_pcts=a_pcts,
            sector_turnovers=a_turns,
        )

    ev_dir = "negative" if sell_mode else "positive"
    ev_td = prior_days[-2]
    ev_ts = f"{ev_td}T08:00:00Z"
    with V3EventStore(e_path, clock=lambda: instant(ev_ts)) as estore:
        cands = []
        # codes[0]: high impact -> L1/L5 via F13; codes[1..4]: medium impact -> L2/L4
        for idx_s, imp in ((0, "high"), (1, "medium"), (2, "medium"), (3, "medium"), (4, "medium")):
            ev = normalize_to_v3_event(
                source_id="fed_press",
                source_tier="tier_a_official",
                source_license="fed_public_official",
                locator=f"https://www.federalreserve.gov/newsevents/pressreleases/ev_{idx_s}.htm",
                title=f"Official policy action sector {idx_s}",
                summary=f"Realized official policy release affecting sector {codes[idx_s]}.",
                published_at=ev_ts,
                received_at=ev_ts,
                run_id=f"ev-init-{idx_s}",
                subject="FOMC",
                action="issue_statement",
                object_name=f"OBJ_{idx_s}",
                report_period=ev_td[:7],
                raw_time_span=ev_td,
                event_date=ev_td,
                date_precision="exact_day",
                impact_sectors=(codes[idx_s],),
                impact_level=imp,
                direction=ev_dir,
            )
            cands.append(ev)
        estore.ingest_normalized_events(cands, record_kind="formal")
        for row in estore.load_events_as_of(ev_ts, record_kind="formal"):
            apply_human_event_decision(
                estore,
                event_id=row["event_id"],
                action="confirm",
                trade_date=ev_td,
                as_of_utc=ev_ts,
                impact_level=row["impact_level"],
                direction=ev_dir,
                actual_event_date=ev_td,
            )

    return V3MarketStore.open_readonly(m_path), V3EventStore.open_readonly(e_path), codes


class V3EvaluationTests(unittest.TestCase):
    def test_readonly_open_sees_uncheckpointed_wal_and_blocks_writes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "v3"
            missing_m = root / "does_not_exist" / "v3_market.sqlite3"
            missing_e = root / "does_not_exist" / "v3_events.sqlite3"
            with self.assertRaises(Invalid):
                V3MarketStore.open_readonly(missing_m)
            with self.assertRaises(Invalid):
                V3EventStore.open_readonly(missing_e)
            self.assertFalse(missing_m.parent.exists())

            m_path = root / "v3_market.sqlite3"
            e_path = root / "v3_events.sqlite3"
            ts1 = "2026-12-08T08:00:00Z"
            ts2 = "2026-12-08T09:00:00Z"

            with V3MarketStore(m_path, clock=lambda: instant(ts2)) as mwrite, V3EventStore(
                e_path, clock=lambda: instant(ts2)
            ) as ewrite:
                _ingest_market_day(mwrite, trade_date="2026-12-08", received_at=ts1)
                ev1 = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/wal_test.htm",
                    title="FOMC WAL visibility",
                    summary="Official notice.",
                    published_at=ts1,
                    received_at=ts1,
                    run_id="wal-e1",
                    subject="FOMC",
                    action="issue_statement",
                    object_name="RATE",
                    report_period="2026-12",
                    raw_time_span="2026-12-08",
                    event_date="2026-12-08",
                    date_precision="exact_day",
                    impact_sectors=("SW_BANK",),
                    impact_level="medium",
                    direction="positive",
                )
                ewrite.ingest_normalized_events([ev1], record_kind="formal")

                # Keep write handles open (WAL active & uncheckpointed) and read via open_readonly
                with V3MarketStore.open_readonly(m_path) as mro, V3EventStore.open_readonly(e_path) as ero:
                    snap = mro.load_market_snapshot_as_of("2026-12-08", ts2, record_kind="formal")
                    self.assertIsNotNone(snap)
                    self.assertEqual(len(snap["sectors"]), 31)
                    evs = ero.load_events_as_of(ts2, record_kind="formal")
                    self.assertEqual(len(evs), 1)

                    with self.assertRaises(Invalid):
                        _ingest_market_day(mro, trade_date="2026-12-09", received_at="2026-12-09T08:00:00Z")
                    with self.assertRaises(Invalid):
                        ero.ingest_normalized_events([ev1], record_kind="formal")

            # After writers cleanly close (no -wal/-shm sidecars), open_readonly MUST NOT create -wal/-shm files!
            for sfile in ("v3_market.sqlite3-wal", "v3_market.sqlite3-shm", "v3_events.sqlite3-wal", "v3_events.sqlite3-shm"):
                self.assertFalse((root / sfile).exists())
            before_names = sorted(p.name for p in root.iterdir())
            with V3MarketStore.open_readonly(m_path) as mro2, V3EventStore.open_readonly(e_path) as ero2:
                self.assertIsNotNone(mro2.load_market_snapshot_as_of("2026-12-08", ts2, record_kind="formal"))
                self.assertEqual(len(ero2.load_events_as_of(ts2, record_kind="formal")), 1)
            self.assertEqual(sorted(p.name for p in root.iterdir()), before_names)

    def test_31_sector_hand_calculated_buy_sell_fpr_fnr_4buckets_and_zero_cards(self):
        with tempfile.TemporaryDirectory() as tmp:
            v3_root = Path(tmp) / "v3"
            anchor_td = "2026-12-08"
            anchor_ts = "2026-12-08T08:00:00Z"
            mro, ero, codes = _seed_signal_history(v3_root, anchor_date=anchor_td, anchor_received=anchor_ts)
            try:
                # 1) Direct shadow evaluation (0-LLM ablation comparison)
                with patch("socket.create_connection", side_effect=AssertionError("network_forbidden")):
                    sh_res = run_shadow_evaluation(
                        run_id="s3-shadow-ablation",
                        trade_date=anchor_td,
                        as_of_utc=anchor_ts,
                        root=v3_root,
                        candidate="v2-no-f13-promotion",
                    )
                self.assertEqual(sh_res["llm_posts_used"], 0)
                base_top3 = [x["sector_code"] for x in sh_res["summary"]["arms"]["v2_baseline"]["selected_top3"]]
                cand_top3 = [x["sector_code"] for x in sh_res["summary"]["arms"]["v2-no-f13-promotion"]["selected_top3"]]
                # Baseline picks L1 codes[0] first, then L2 codes[1] (+12%), codes[2] (+10%)
                self.assertEqual(base_top3, [codes[0], codes[1], codes[2]])
                # Without F13 promotion, codes[0] (+6.5%) drops from L1 to L2 and is overtaken by codes[3] (+8.5%)
                self.assertEqual(cand_top3, [codes[1], codes[2], codes[3]])
                self.assertEqual(
                    {c["sector_code"] for c in sh_res["summary"]["comparison"]["changed_sectors"]},
                    {codes[0], codes[1], codes[2], codes[3]},
                )

                # Same-input self-comparison delta = 0
                sh_self = run_shadow_evaluation(
                    run_id="s3-shadow-self",
                    trade_date=anchor_td,
                    as_of_utc=anchor_ts,
                    root=v3_root,
                    candidate="v2-baseline",
                )
                self.assertEqual(sh_self["summary"]["comparison"]["changed_sectors"], [])

                # 2) Formal evaluation setup matching exact TP=1, FP=1, TN=25, FN=4 (1 in each FN bucket!)
                frozen = freeze_inputs(
                    run_id="s3-formal-exact",
                    trade_date=anchor_td,
                    as_of_utc=anchor_ts,
                    market_store=mro,
                    event_store=ero,
                    record_kind="formal",
                )
                from market_intelligence.v2_adjudicator import adjudicate_stage3
                from market_intelligence.v2_formulas import evaluate_all_formulas
                from market_intelligence.v3_evaluation import _adjudication_to_31_rows

                tax = load_v2_taxonomy()
                bundle = evaluate_all_formulas(frozen.snapshot, taxonomy=tax)
                adj = adjudicate_stage3(frozen.snapshot, bundle, taxonomy=tax)
                # Override codes[4] (formula + event both met) to be downgraded by Role 2 risk reviewer to L3 observe!
                # Also swap rank-3 codes[2] out and keep codes[0], codes[1], codes[4] -> codes[2] becomes top3_truncated!
                # Wait: with codes[4] downgraded to observe, top3 becomes [codes[0], codes[1], codes[2]], and codes[3] is top3_truncated!
                # Let's check:
                #   selected top3 (3): codes[0] (TP: +1.00%), codes[1] (FP: +0.99%), codes[2] (FP: 0.00%)
                #   4 FN truth buys (+3% excess):
                #     - codes[3]: top3_truncated
                #     - codes[4]: risk_downgraded_or_rejected (via risk_overrides)
                #     - codes[5]: event_unconfirmed
                #     - codes[6]: formula_not_met
                #   Remaining 24 sectors: flat 0% (neither selected nor truth) -> TN=24!
                formal_rows = _adjudication_to_31_rows(
                    adj_payload=adj,
                    frozen=frozen,
                    taxonomy=tax,
                    risk_overrides={
                        codes[4]: {"risk_verdict": "DOWNGRADE_TO_OBSERVE", "final_level": "L3", "directional_side": "observe"}
                    },
                )
                rec_res = record_evaluation(
                    frozen=frozen,
                    arms={"v2_baseline": formal_rows},
                    record_kind="formal",
                    llm_posts_used=2,
                    baseline_arm_id="v2_baseline",
                    root=v3_root,
                )
                self.assertEqual(rec_res["status"], "RECORDED")
            finally:
                mro.close()
                ero.close()

            # Add T+1 (2026-12-09) market day with exact +1% threshold edge tests
            cal = build_builtin_v3_calendar()
            t1_day = sorted(d for d in cal.trading_days if d > anchor_td)[0]
            self.assertEqual(t1_day, "2026-12-09")
            with V3MarketStore(v3_root / "v3_market.sqlite3", clock=lambda: instant(f"{t1_day}T08:00:00Z")) as mwrite:
                # Anchor bench = 3400; target bench = 3400 (0% bench return)
                # codes[0] anchor=1065 -> target 1075.65 => exact +1.00% (=0.01) => truth_buy=True (TP!)
                # codes[1] anchor=1120 -> target 1131.088 => +0.99% (<0.01) => truth_buy=False (FP!)
                # codes[2] anchor=1100 -> target 1100 => 0.00% (<0.01, selected L2 top3) => truth_buy=False (FP!)
                # codes[3,4,5,6] => +3% => truth_buy=True (4 FN across 4 buckets!)
                # codes[7..30] => 0% => TN=24!
                t1_closes = {
                    codes[0]: str(Decimal("1065") * Decimal("1.01")),
                    codes[1]: str(Decimal("1120") * Decimal("1.0099")),
                    codes[2]: "1100",
                    codes[3]: str(Decimal("1085") * Decimal("1.03")),
                    codes[4]: str(Decimal("1075") * Decimal("1.03")),
                    codes[5]: str(Decimal("1095") * Decimal("1.03")),
                    codes[6]: "1030",
                }
                _ingest_market_day(
                    mwrite,
                    trade_date=t1_day,
                    received_at=f"{t1_day}T08:00:00Z",
                    bench_close="3400",
                    bench_pct="0.00",
                    sector_closes=t1_closes,
                )

            # Before session close (15:00+08:00 = 07:00Z): T+1 remains pending!
            pre_close = settle_outcomes(
                run_id="s3-formal-exact",
                as_of_utc=f"{t1_day}T06:59:59Z",
                record_kind="formal",
                root=v3_root,
            )
            self.assertEqual(pre_close["summary"]["arms"]["v2_baseline"]["horizons"]["T+1"]["settled_count"], 0)
            self.assertEqual(pre_close["summary"]["arms"]["v2_baseline"]["horizons"]["T+1"]["pending_count"], 31)

            # After close (08:00Z): T+1 settles with exact hand-calculated matrix
            post_close = settle_outcomes(
                run_id="s3-formal-exact",
                as_of_utc=f"{t1_day}T08:00:00Z",
                record_kind="formal",
                root=v3_root,
            )
            t1_sum = post_close["summary"]["arms"]["v2_baseline"]["horizons"]["T+1"]
            self.assertEqual(t1_sum["settled_count"], 31)
            self.assertEqual(t1_sum["settlement_coverage"], "1.0000")
            buy_s = t1_sum["buy"]
            self.assertEqual((buy_s["tp"], buy_s["fp"], buy_s["tn"], buy_s["fn"]), (1, 2, 24, 4))
            self.assertEqual(buy_s["fpr"], "0.0769")  # 2/26
            self.assertEqual(buy_s["fnr"], "0.8000")  # 4/5
            self.assertEqual(
                buy_s["fn_attribution"],
                {
                    "formula_not_met": 1,
                    "event_unconfirmed": 1,
                    "risk_downgraded_or_rejected": 1,
                    "top3_truncated": 1,
                },
            )
            # Zero-denominator on sell side returns None for FNR when tp+fn==0
            self.assertEqual(t1_sum["sell"]["fpr"], "0.0000")
            self.assertIsNone(t1_sum["sell"]["fnr"])

            # P0-1 monotonic settlement & read-only summary cutoff projection:
            # Before freeze cutoff -> rejected; regressive settle BEFORE max(settled_at_utc) -> rejected!
            with self.assertRaises(Invalid):
                settle_outcomes(
                    run_id="s3-formal-exact",
                    as_of_utc=f"{anchor_td}T07:59:59Z",
                    record_kind="formal",
                    root=v3_root,
                )
            with self.assertRaises(Invalid):
                settle_outcomes(
                    run_id="s3-formal-exact",
                    as_of_utc=f"{t1_day}T06:59:59Z",
                    record_kind="formal",
                    root=v3_root,
                )
            # Read-only summarize_evaluation rejects cutoffs before freeze & projects earlier cutoff as pending=31
            with self.assertRaises(Invalid):
                summarize_evaluation(
                    run_id="s3-formal-exact",
                    record_kind="formal",
                    root=v3_root,
                    as_of_utc=f"{anchor_td}T07:59:59Z",
                )
            sum_early = summarize_evaluation(
                run_id="s3-formal-exact",
                record_kind="formal",
                root=v3_root,
                as_of_utc=f"{t1_day}T06:59:59Z",
            )
            self.assertEqual(sum_early["arms"]["v2_baseline"]["horizons"]["T+1"]["settled_count"], 0)
            self.assertEqual(sum_early["arms"]["v2_baseline"]["horizons"]["T+1"]["pending_count"], 31)

            # Also settle shadow ablation, verify delta counts, early summary projection & idempotent shadow rerun cutoff
            sh_settled = settle_outcomes(
                run_id="s3-shadow-ablation",
                as_of_utc=f"{t1_day}T08:00:00Z",
                record_kind="shadow",
                root=v3_root,
            )
            delta_t1_buy = sh_settled["summary"]["comparison"]["horizons"]["T+1"]["buy"]["delta"]
            self.assertEqual(delta_t1_buy["TP"], 0)
            self.assertEqual(delta_t1_buy["FN"], 0)  # codes[0] swaps with codes[3], both +1%+/+3%
            sh_sum_early = summarize_evaluation(
                run_id="s3-shadow-ablation",
                record_kind="shadow",
                root=v3_root,
                as_of_utc=f"{t1_day}T06:59:59Z",
            )
            self.assertEqual(sh_sum_early["comparison"]["horizons"]["T+1"]["buy"]["common_settled_count"], 0)
            with patch("socket.create_connection", side_effect=AssertionError("network_forbidden")):
                sh_rerun = run_shadow_evaluation(
                    run_id="s3-shadow-ablation",
                    trade_date=anchor_td,
                    as_of_utc=anchor_ts,
                    root=v3_root,
                    candidate="v2-no-f13-promotion",
                )
            self.assertEqual(sh_rerun["summary"]["arms"]["v2_baseline"]["horizons"]["T+1"]["settled_count"], 0)
            self.assertEqual(sh_rerun["summary"]["comparison"]["horizons"]["T+1"]["buy"]["common_settled_count"], 0)

            # 3) Zero-card (all observe) run still freezes 31 rows & computes sell threshold (-1% exact)
            mro_s, ero_s, codes_s = _seed_signal_history(
                Path(tmp) / "v3_sell",
                anchor_date=anchor_td,
                anchor_received=anchor_ts,
                sell_mode=True,
            )
            try:
                v3_sell_root = Path(tmp) / "v3_sell"
                fr_zero = freeze_inputs(
                    run_id="s3-zero-cards",
                    trade_date=anchor_td,
                    as_of_utc=anchor_ts,
                    market_store=mro_s,
                    event_store=ero_s,
                    record_kind="drill",
                )
                from market_intelligence.v2_adjudicator import adjudicate_stage3
                from market_intelligence.v2_formulas import evaluate_all_formulas
                from market_intelligence.v3_evaluation import _adjudication_to_31_rows

                tax = load_v2_taxonomy()
                b_s = evaluate_all_formulas(fr_zero.snapshot, taxonomy=tax)
                a_s = adjudicate_stage3(fr_zero.snapshot, b_s, taxonomy=tax)
                zero_rows = _adjudication_to_31_rows(
                    adj_payload=a_s,
                    frozen=fr_zero,
                    taxonomy=tax,
                    risk_overrides={
                        sc: {"risk_verdict": "REJECT", "final_level": "L3", "directional_side": "observe"}
                        for sc in codes_s[:5]
                    },
                )
                self.assertEqual(len(zero_rows), 31)
                self.assertTrue(all(not r["in_top3"] for r in zero_rows))
                record_evaluation(
                    frozen=fr_zero,
                    arms={"v2_baseline": zero_rows},
                    record_kind="drill",
                    llm_posts_used=0,
                    root=v3_sell_root,
                )
            finally:
                mro_s.close()
                ero_s.close()

            with V3MarketStore(v3_sell_root / "v3_market.sqlite3", clock=lambda: instant(f"{t1_day}T08:00:00Z")) as ms_w:
                # codes_s[0] drops exact -1% (930 * 0.99 = 920.70) => truth_sell=True => FN risk_downgraded_or_rejected!
                _ingest_market_day(
                    ms_w,
                    trade_date=t1_day,
                    received_at=f"{t1_day}T08:00:00Z",
                    bench_close="3400",
                    sector_closes={codes_s[0]: str(Decimal("930") * Decimal("0.99"))},
                )
            sell_res = settle_outcomes(
                run_id="s3-zero-cards",
                as_of_utc=f"{t1_day}T08:00:00Z",
                record_kind="drill",
                root=v3_sell_root,
            )
            sell_t1 = sell_res["summary"]["arms"]["v2_baseline"]["horizons"]["T+1"]["sell"]
            self.assertEqual(sell_t1["fn"], 1)
            self.assertEqual(sell_t1["fn_attribution"]["risk_downgraded_or_rejected"], 1)

    def test_point_in_time_holidays_short_cold_start_and_missing_target_day_no_forward_fill(self):
        with tempfile.TemporaryDirectory() as tmp:
            v3_root = Path(tmp) / "v3"
            m_path = v3_root / "v3_market.sqlite3"
            e_path = v3_root / "v3_events.sqlite3"
            # 2026-01-05 is the 1st trading day in 2026 calendar (<120 days cold start!)
            with V3MarketStore(m_path, clock=lambda: instant("2026-02-25T10:00:00Z")) as mstore:
                _ingest_market_day(mstore, trade_date="2026-01-05", received_at="2026-01-05T08:00:00Z", bench_close="3000")
                # Seed 2026-02-13 (last day before Spring Festival 2026-02-16..23) at T1, then revise after T1 at T2!
                t1 = "2026-02-13T08:00:00Z"
                t2 = "2026-02-13T11:00:00Z"
                b_live = _ingest_market_day(
                    mstore,
                    trade_date="2026-02-13",
                    received_at=t1,
                    bench_close="3400",
                    sector_closes={"SW_BANK": "1000"},
                )
                _ingest_market_day(
                    mstore,
                    trade_date="2026-02-13",
                    received_at=t2,
                    bench_close="9999",
                    sector_closes={"SW_BANK": "9999"},
                    origin_kind="revision",
                    supersedes_batch_id=b_live,
                    run_suffix="rev",
                )
                # Next trading day after 2026-02-13 is 2026-02-24 (skipping Spring Festival!)
                # Leave 2026-02-24 missing, but seed 2026-02-25 -> T+1 MUST stay unavailable, NOT borrow 2026-02-25!
                _ingest_market_day(
                    mstore,
                    trade_date="2026-02-25",
                    received_at="2026-02-25T08:00:00Z",
                    bench_close="3500",
                    sector_closes={"SW_BANK": "1200"},
                )

            with V3EventStore(e_path, clock=lambda: instant("2026-02-13T12:00:00Z")) as estore:
                # Event confirmed at t2 (AFTER t1!) MUST NOT leak into freeze_inputs(as_of=t1)
                ev = normalize_to_v3_event(
                    source_id="fed_press",
                    source_tier="tier_a_official",
                    source_license="fed_public_official",
                    locator="https://www.federalreserve.gov/newsevents/pressreleases/pit_post.htm",
                    title="Post-cutoff announcement",
                    summary="Released after t1.",
                    published_at=t2,
                    received_at=t2,
                    run_id="ev-t2",
                    subject="FOMC",
                    action="issue_statement",
                    object_name="RATE",
                    report_period="2026-02",
                    raw_time_span="2026-02-13",
                    event_date="2026-02-13",
                    date_precision="exact_day",
                    impact_sectors=("SW_BANK",),
                    impact_level="high",
                    direction="positive",
                )
                estore.ingest_normalized_events([ev], record_kind="formal")

            fr_cold = freeze_inputs(
                run_id="s3-cold-20260105",
                trade_date="2026-01-05",
                as_of_utc="2026-01-05T09:00:00Z",
                market_store=m_path,
                event_store=e_path,
                record_kind="shadow",
            )
            self.assertIn("short_calendar_window_cold_start", fr_cold.snapshot.snapshot_warnings)
            self.assertEqual(fr_cold.snapshot.aligned_trading_dates, ("2026-01-05",))

            fr_pit = freeze_inputs(
                run_id="s3-pit-holiday",
                trade_date="2026-02-13",
                as_of_utc=t1,
                market_store=m_path,
                event_store=e_path,
                record_kind="shadow",
            )
            # Post-cutoff revision (9999) and post-cutoff event must be completely invisible at t1!
            self.assertEqual(fr_pit.anchor_bench_close, Decimal("3400"))
            self.assertEqual(fr_pit.anchor_sector_closes["SW_BANK"], Decimal("1000"))
            self.assertEqual(len(fr_pit.snapshot.events_as_of), 0)

            run_shadow_evaluation(
                run_id="s3-holiday-miss",
                trade_date="2026-02-13",
                as_of_utc=t1,
                root=v3_root,
            )
            settled_miss = settle_outcomes(
                run_id="s3-holiday-miss",
                as_of_utc="2026-02-26T08:00:00Z",
                record_kind="shadow",
                root=v3_root,
            )
            # T+1 target date MUST be 2026-02-24 (after Spring Festival) and unavailable (not forward-filled from 2026-02-25!)
            t1_sum = settled_miss["summary"]["arms"]["v2_baseline"]["horizons"]["T+1"]
            self.assertEqual(t1_sum["settled_count"], 0)
            self.assertEqual(t1_sum["unavailable_count"], 31)
            self.assertEqual(t1_sum["buy"]["tn"], 0)  # Missing NEVER becomes TN!

    def test_partition_isolation_backfill_guard_content_conflict_and_role2_n15_gate(self):
        with tempfile.TemporaryDirectory() as tmp:
            v3_root = Path(tmp) / "v3"
            m_path = v3_root / "v3_market.sqlite3"
            e_path = v3_root / "v3_events.sqlite3"
            cal = build_builtin_v3_calendar()
            # Build 6 formal live trading dates for anchor (2026-12-08..15 -> each yields up to 3 top3 buys = 18 samples)
            # Plus target days up to 2026-12-22
            days = sorted(d for d in cal.trading_days if "2026-11-25" <= d <= "2026-12-24")
            codes = list(_all_sector_codes())
            with V3MarketStore(m_path, clock=lambda: instant("2026-12-25T10:00:00Z")) as mstore:
                for td in days:
                    _ingest_market_day(
                        mstore,
                        trade_date=td,
                        received_at=f"{td}T08:00:00Z",
                        bench_close="3400",
                        sector_closes={sc: "1000" for sc in codes},
                    )
                # Also ingest a backfill day for replay partition test
                _ingest_market_day(
                    mstore,
                    trade_date="2026-05-06",
                    received_at="2026-12-20T08:00:00Z",
                    origin_kind="historical_backfill",
                    run_suffix="bf",
                )
            with V3EventStore(e_path, clock=lambda: instant("2026-12-25T10:00:00Z")) as estore:
                pass

            # 1) Backfill replay forbidden on formal/shadow/drill; allowed ONLY on replay partition
            with self.assertRaises(Invalid):
                freeze_inputs(
                    run_id="bad-bf-formal",
                    trade_date="2026-05-06",
                    as_of_utc="2026-12-21T08:00:00Z",
                    market_store=m_path,
                    event_store=e_path,
                    record_kind="formal",
                    allow_backfill_replay=True,
                )
            with self.assertRaises(Invalid):
                run_shadow_evaluation(
                    run_id="bad-bf-shadow",
                    trade_date="2026-05-06",
                    as_of_utc="2026-12-21T08:00:00Z",
                    root=v3_root,
                    allow_backfill_replay=True,
                )
            rep_res = run_shadow_evaluation(
                run_id="ok-bf-replay",
                trade_date="2026-05-06",
                as_of_utc="2026-12-21T08:00:00Z",
                root=v3_root,
                record_kind="replay",
                allow_backfill_replay=True,
            )
            self.assertEqual(rep_res["replay_tag"], "backfill_assisted_replay")
            self.assertTrue(rep_res["is_replay_contaminated"])
            self.assertTrue(rep_res["summary"]["is_replay_contaminated"])

            # P0-2: Point-in-time replay run CANNOT be upgraded to allow_backfill_replay=True at settle
            pit_rep = run_shadow_evaluation(
                run_id="pit-replay-pinned",
                trade_date="2026-12-08",
                as_of_utc="2026-12-08T09:00:00Z",
                root=v3_root,
                record_kind="replay",
                allow_backfill_replay=False,
            )
            self.assertEqual(pit_rep["replay_tag"], "point_in_time")
            self.assertFalse(pit_rep["is_replay_contaminated"])
            with self.assertRaises(Invalid):
                settle_outcomes(
                    run_id="pit-replay-pinned",
                    as_of_utc="2026-12-10T09:00:00Z",
                    record_kind="replay",
                    allow_backfill_replay=True,
                    root=v3_root,
                )

            # P1-3 + P1-4: Historical backfill target barred from point-in-time/formal matrix (retained in warmup) & exact Fraction +/-1%
            v3_bf_root = Path(tmp) / "v3_bf_matrix"
            bf_days = sorted(d for d in cal.trading_days if "2026-12-01" <= d <= "2026-12-10")
            with V3MarketStore(v3_bf_root / "v3_market.sqlite3", clock=lambda: instant("2026-12-15T10:00:00Z")) as m_bf:
                # Warmup days before 2026-12-08 as historical_backfill received <= 2026-12-08T08:00:00Z (allowed for warmup lookback!)
                for wd in bf_days[:-3]:
                    _ingest_market_day(
                        m_bf,
                        trade_date=wd,
                        received_at=f"{wd}T08:00:00Z",
                        origin_kind="historical_backfill",
                        bench_close="9000",
                        sector_closes={sc: "9000" for sc in codes},
                        run_suffix="warm",
                    )
                # Anchor 2026-12-08 is live_capture at 9000
                _ingest_market_day(
                    m_bf,
                    trade_date="2026-12-08",
                    received_at="2026-12-08T08:00:00Z",
                    origin_kind="live_capture",
                    bench_close="9000",
                    sector_closes={sc: "9000" for sc in codes},
                    run_suffix="anc",
                )
                # T+1 (2026-12-09) is live_capture yielding EXACT +0.01 (9040/9000 vs 8950/9000) & -0.01 (8960/9000 vs 9050/9000 -> wait separate bench!)
                # Here bench target=8950 (-50/9000), codes[0] target=9040 (+40/9000) -> exact 90/9000 = +0.01!
                _ingest_market_day(
                    m_bf,
                    trade_date="2026-12-09",
                    received_at="2026-12-09T08:00:00Z",
                    origin_kind="live_capture",
                    bench_close="8950",
                    sector_closes={codes[0]: "9040"},
                    run_suffix="t1exact",
                )
                # T+2 (2026-12-10) is historical_backfill ONLY -> MUST NOT enter formal confusion matrix!
                _ingest_market_day(
                    m_bf,
                    trade_date="2026-12-10",
                    received_at="2026-12-10T08:00:00Z",
                    origin_kind="historical_backfill",
                    bench_close="8950",
                    sector_closes={codes[0]: "9999"},
                    run_suffix="t2bf",
                )
                # Wait: test T+3 target as historical_backfill -> 2026-12-11
                _ingest_market_day(
                    m_bf,
                    trade_date="2026-12-11",
                    received_at="2026-12-11T08:00:00Z",
                    origin_kind="historical_backfill",
                    bench_close="8950",
                    sector_closes={codes[0]: "9999"},
                    run_suffix="t3bf",
                )
            with V3EventStore(v3_bf_root / "v3_events.sqlite3", clock=lambda: instant("2026-12-15T10:00:00Z")) as _:
                pass
            fr_bf = freeze_inputs(
                run_id="formal-exact-frac",
                trade_date="2026-12-08",
                as_of_utc="2026-12-08T08:00:00Z",
                market_store=v3_bf_root / "v3_market.sqlite3",
                event_store=v3_bf_root / "v3_events.sqlite3",
                record_kind="formal",
            )
            self.assertGreater(len(fr_bf.snapshot.aligned_trading_dates), 3)
            self.assertIn("2026-12-07", fr_bf.snapshot.market_by_date)  # warmup backfill loaded
            self.assertEqual(fr_bf.anchor_sector_closes[codes[0]], Decimal("9000"))
            from market_intelligence.v2_adjudicator import adjudicate_stage3 as _adj3
            from market_intelligence.v2_formulas import evaluate_all_formulas as _eval3
            from market_intelligence.v3_evaluation import _adjudication_to_31_rows as _rows31
            _tax = load_v2_taxonomy()
            _bf_adj = _adj3(fr_bf.snapshot, _eval3(fr_bf.snapshot, taxonomy=_tax), taxonomy=_tax)
            bf_rows = _rows31(
                adj_payload=_bf_adj,
                frozen=fr_bf,
                taxonomy=_tax,
                risk_overrides={codes[0]: {"final_level": "L2", "directional_side": "buy", "risk_verdict": "KEEP"}},
            )
            record_evaluation(frozen=fr_bf, arms={"v2_baseline": bf_rows}, record_kind="formal", llm_posts_used=2, root=v3_bf_root)
            bf_settled = settle_outcomes(run_id="formal-exact-frac", as_of_utc="2026-12-15T08:00:00Z", record_kind="formal", root=v3_bf_root)
            # T+1 exact Fraction: 9040/9000 - 8950/9000 = +0.01 -> TP = 1!
            t1_bf = bf_settled["summary"]["arms"]["v2_baseline"]["horizons"]["T+1"]
            self.assertEqual(t1_bf["buy"]["tp"], 1)
            outcomes_doc = json.loads((v3_bf_root / "runs" / "formal" / "formal-exact-frac" / "eval_outcomes.json").read_text(encoding="utf-8"))
            c0_t1 = next(x for x in outcomes_doc["arms"]["v2_baseline"] if x["horizon"] == 1 and x["sector_code"] == codes[0])
            self.assertEqual(c0_t1["excess_return"], "0.01")
            self.assertTrue(c0_t1["truth_buy"])
            # T+3 (2026-12-11) backfill-only target -> settled_count=0, unavailable=31, ZERO rows enter matrix!
            t3_bf = bf_settled["summary"]["arms"]["v2_baseline"]["horizons"]["T+3"]
            self.assertEqual(t3_bf["settled_count"], 0)
            self.assertEqual(t3_bf["unavailable_count"], 31)
            # Early cutoff summary MUST NOT leak unavailable observed later at 2026-12-15!
            bf_early = summarize_evaluation(
                run_id="formal-exact-frac",
                record_kind="formal",
                root=v3_bf_root,
                as_of_utc="2026-12-09T08:00:00Z",
            )
            self.assertEqual(bf_early["arms"]["v2_baseline"]["horizons"]["T+3"]["unavailable_count"], 0)
            self.assertEqual(bf_early["arms"]["v2_baseline"]["horizons"]["T+3"]["pending_count"], 31)

            # P1-3: Spoofing arm anchor close outside frozen lineage MUST be rejected by record_evaluation
            spoof_rows = [dict(r) for r in bf_rows]
            spoof_rows[0] = dict(spoof_rows[0], anchor_sector_close="999")
            fr_spoof = freeze_inputs(
                run_id="formal-anchor-spoof",
                trade_date="2026-12-08",
                as_of_utc="2026-12-08T08:00:00Z",
                market_store=v3_bf_root / "v3_market.sqlite3",
                event_store=v3_bf_root / "v3_events.sqlite3",
                record_kind="formal",
            )
            with self.assertRaises(Invalid):
                record_evaluation(frozen=fr_spoof, arms={"v2_baseline": spoof_rows}, record_kind="formal", llm_posts_used=2, root=v3_bf_root)

            # P1-5: Windows NTFS trailing/leading dot run_id aliases rejected upfront
            for bad_id in ("run.", ".run"):
                with self.assertRaises(Invalid):
                    freeze_inputs(
                        run_id=bad_id,
                        trade_date="2026-12-08",
                        as_of_utc="2026-12-08T09:00:00Z",
                        market_store=m_path,
                        event_store=e_path,
                        record_kind="shadow",
                    )

            # 2) shadow llm_posts_used > 0 MUST fail; content conflict on same run_id MUST fail
            fr0 = freeze_inputs(
                run_id="dup-conflict",
                trade_date="2026-12-08",
                as_of_utc="2026-12-08T09:00:00Z",
                market_store=m_path,
                event_store=e_path,
                record_kind="shadow",
            )
            from market_intelligence.v2_adjudicator import adjudicate_stage3
            from market_intelligence.v2_formulas import evaluate_all_formulas
            from market_intelligence.v3_evaluation import _adjudication_to_31_rows

            tax = load_v2_taxonomy()
            rows_a = _adjudication_to_31_rows(
                adj_payload=adjudicate_stage3(fr0.snapshot, evaluate_all_formulas(fr0.snapshot, taxonomy=tax), taxonomy=tax),
                frozen=fr0,
                taxonomy=tax,
            )
            with self.assertRaises(Invalid):
                record_evaluation(
                    frozen=fr0,
                    arms={"v2_baseline": rows_a},
                    record_kind="shadow",
                    llm_posts_used=1,
                    root=v3_root,
                )
            record_evaluation(
                frozen=fr0,
                arms={"v2_baseline": rows_a},
                record_kind="shadow",
                llm_posts_used=0,
                root=v3_root,
            )
            # Same run_id, identical content -> idempotent!
            idem = record_evaluation(
                frozen=fr0,
                arms={"v2_baseline": rows_a},
                record_kind="shadow",
                llm_posts_used=0,
                root=v3_root,
            )
            self.assertEqual(idem["status"], "IDEMPOTENT_EXISTING")
            # Different override -> content conflict MUST fail!
            rows_b = list(rows_a)
            rows_b[0] = dict(rows_b[0], directional_side="buy", final_level="L2", in_top3=True, top3_rank=1, status="selected", buy_gate_stage="passed_selected")
            with self.assertRaises(Invalid):
                record_evaluation(
                    frozen=fr0,
                    arms={"v2_baseline": rows_b},
                    record_kind="shadow",
                    llm_posts_used=0,
                    root=v3_root,
                )

            # 3) Role 2 N=14/15 gating, formal-only isolation & settled_at <= as_of_utc check
            # Pollute shadow, replay, drill with 20 available outcomes -> MUST NOT count for Role 2!
            for kind_pol in ("shadow", "drill"):
                fr_p = freeze_inputs(
                    run_id=f"pol-{kind_pol}",
                    trade_date="2026-12-08",
                    as_of_utc="2026-12-08T09:00:00Z",
                    market_store=m_path,
                    event_store=e_path,
                    record_kind=kind_pol,
                )
                r_pol = _adjudication_to_31_rows(
                    adj_payload=adjudicate_stage3(fr_p.snapshot, evaluate_all_formulas(fr_p.snapshot, taxonomy=tax), taxonomy=tax),
                    frozen=fr_p,
                    taxonomy=tax,
                    risk_overrides={
                        codes[i]: {"final_level": "L2", "directional_side": "buy", "risk_verdict": "KEEP"}
                        for i in range(3)
                    },
                )
                record_evaluation(frozen=fr_p, arms={"v2_baseline": r_pol}, record_kind=kind_pol, llm_posts_used=0, root=v3_root)
                settle_outcomes(run_id=f"pol-{kind_pol}", as_of_utc="2026-12-24T09:00:00Z", record_kind=kind_pol, root=v3_root)

            # Record 5 formal days * 3 top3 buys = 15 samples at L2 (T+1)!
            # Day 5's 3rd sample puts bucket at 15, while days 1..4 + 2 of day 5 = 14!
            anchor_list = ["2026-12-08", "2026-12-09", "2026-12-10", "2026-12-11", "2026-12-14"]
            for idx_d, ad in enumerate(anchor_list):
                fr_f = freeze_inputs(
                    run_id=f"formal-d-{idx_d}",
                    trade_date=ad,
                    as_of_utc=f"{ad}T09:00:00Z",
                    market_store=m_path,
                    event_store=e_path,
                    record_kind="formal",
                )
                base_a = adjudicate_stage3(fr_f.snapshot, evaluate_all_formulas(fr_f.snapshot, taxonomy=tax), taxonomy=tax)
                # Ensure settled_at happens at two distinct timestamps so we can test settled_at cutoff between N=14 and N=15!
                # Days 0..3 -> 12 samples settled at 2026-12-18T08:00:00Z
                # Day 4 -> 3 samples settled at 2026-12-20T08:00:00Z (brings total from 12 -> 15; wait let's put 14 vs 15 cleanly!)
                # Put 3 top3 picks on days 0..3 (12) + day 4 has 2 picks + day 5 has 1 pick -> 14 vs 15!
                pick_cnt = 3 if idx_d < 4 else 2
                r_f = _adjudication_to_31_rows(
                    adj_payload=base_a,
                    frozen=fr_f,
                    taxonomy=tax,
                    risk_overrides={
                        codes[i]: {"final_level": "L2", "directional_side": "buy", "risk_verdict": "KEEP"}
                        for i in range(pick_cnt)
                    },
                )
                record_evaluation(frozen=fr_f, arms={"v2_baseline": r_f}, record_kind="formal", llm_posts_used=2, root=v3_root)
                settle_outcomes(run_id=f"formal-d-{idx_d}", as_of_utc="2026-12-18T08:00:00Z", record_kind="formal", root=v3_root)

            # Before day 5 settled -> N=14 => MUST return insufficient_sample(14) & hit_rate=None
            r2_14 = role2_hit_rates_as_of(as_of_utc="2026-12-19T08:00:00Z", root=v3_root)
            self.assertEqual(r2_14["by_level"]["T+1:L2"]["sample_count"], 14)
            self.assertEqual(r2_14["by_level"]["T+1:L2"]["token"], "insufficient_sample(14)")
            self.assertIsNone(r2_14["by_level"]["T+1:L2"]["hit_rate"])

            # Add 6th day (1 more sample -> N=15) settled at 2026-12-20T08:00:00Z
            fr_5 = freeze_inputs(
                run_id="formal-d-5",
                trade_date="2026-12-15",
                as_of_utc="2026-12-15T09:00:00Z",
                market_store=m_path,
                event_store=e_path,
                record_kind="formal",
            )
            r_5 = _adjudication_to_31_rows(
                adj_payload=adjudicate_stage3(fr_5.snapshot, evaluate_all_formulas(fr_5.snapshot, taxonomy=tax), taxonomy=tax),
                frozen=fr_5,
                taxonomy=tax,
                risk_overrides={codes[0]: {"final_level": "L2", "directional_side": "buy", "risk_verdict": "KEEP"}},
            )
            record_evaluation(frozen=fr_5, arms={"v2_baseline": r_5}, record_kind="formal", llm_posts_used=2, root=v3_root)
            settle_outcomes(run_id="formal-d-5", as_of_utc="2026-12-20T08:00:00Z", record_kind="formal", root=v3_root)

            # Turning clock back to 2026-12-19 MUST hide sample #15 -> stays insufficient_sample(14)!
            r2_cutoff_14 = role2_hit_rates_as_of(as_of_utc="2026-12-19T08:00:00Z", root=v3_root)
            self.assertEqual(r2_cutoff_14["by_level"]["T+1:L2"]["token"], "insufficient_sample(14)")
            # At 2026-12-20 -> N=15 MUST transition to sufficient with non-None hit_rate!
            r2_cutoff_15 = role2_hit_rates_as_of(as_of_utc="2026-12-20T08:00:00Z", root=v3_root)
            self.assertEqual(r2_cutoff_15["by_level"]["T+1:L2"]["status"], "sufficient")
            self.assertEqual(r2_cutoff_15["by_level"]["T+1:L2"]["sample_count"], 15)
            self.assertIsNotNone(r2_cutoff_15["by_level"]["T+1:L2"]["hit_rate"])

            # At 2026-12-20T08:00:00Z -> N=15 unlocks hit_rate!
            r2_15 = role2_hit_rates_as_of(as_of_utc="2026-12-20T08:00:00Z", root=v3_root)
            self.assertEqual(r2_15["by_level"]["T+1:L2"]["status"], "sufficient")
            self.assertEqual(r2_15["by_level"]["T+1:L2"]["sample_count"], 15)
            self.assertEqual(r2_15["by_level"]["T+1:L2"]["hit_rate"], "0.0000")

    def test_concurrent_settle_crash_recovery_tamper_rejection_and_cli_e2e(self):
        with tempfile.TemporaryDirectory() as tmp:
            v3_root = Path(tmp) / "v3"
            anchor_td = "2026-12-08"
            anchor_ts = "2026-12-08T08:00:00Z"
            mro, ero, codes = _seed_signal_history(v3_root, anchor_date=anchor_td, anchor_received=anchor_ts)
            mro.close()
            ero.close()

            cal = build_builtin_v3_calendar()
            future = sorted(d for d in cal.trading_days if d > anchor_td)[:5]
            with V3MarketStore(v3_root / "v3_market.sqlite3", clock=lambda: instant("2026-12-18T10:00:00Z")) as mw:
                for fd in future:
                    _ingest_market_day(
                        mw,
                        trade_date=fd,
                        received_at=f"{fd}T08:00:00Z",
                        bench_close="3400",
                        sector_closes={codes[0]: "1150", codes[1]: "1200"},
                    )

            # Subprocess CLI: shadow
            p_sh = subprocess.run(
                [
                    _python_exe(),
                    "-B",
                    "-m",
                    "market_intelligence.v3_evaluation",
                    "--root",
                    str(v3_root),
                    "shadow",
                    "--run-id",
                    "cli-demo",
                    "--trade-date",
                    anchor_td,
                    "--as-of-utc",
                    anchor_ts,
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(p_sh.returncode, 0, p_sh.stderr)
            sh_json = json.loads(p_sh.stdout)
            eval_path = Path(sh_json["eval_json_path"])
            outcomes_path = Path(sh_json["outcomes_json_path"])

            # Simulate abrupt OS kill (os._exit(1)) while holding _eval_advisory_lock after SQLite commit & corrupting JSON,
            # then race 2 concurrent settle processes to prove OS-released lock prevents permanent deadlock!
            crash_script = (
                "import os; from pathlib import Path; "
                "from market_intelligence.v3_evaluation import _eval_advisory_lock, _eval_lock_path; "
                f"lp = _eval_lock_path(Path({str(v3_root)!r}), 'shadow', 'cli-demo'); "
                "ctx = _eval_advisory_lock(lp); ctx.__enter__(); "
                f"Path({str(outcomes_path)!r}).write_text('{{corrupt', encoding='utf-8'); "
                "os._exit(1)"
            )
            crashed = subprocess.run([_python_exe(), "-B", "-c", crash_script], capture_output=True, text=True, check=False)
            self.assertEqual(crashed.returncode, 1)
            self.assertEqual(outcomes_path.read_text(encoding="utf-8"), "{corrupt")
            settle_cmd = [
                _python_exe(),
                "-B",
                "-m",
                "market_intelligence.v3_evaluation",
                "--root",
                str(v3_root),
                "settle",
                "--kind",
                "shadow",
                "--run-id",
                "cli-demo",
                "--as-of-utc",
                f"{future[-1]}T09:00:00Z",
            ]
            proc1 = subprocess.Popen(settle_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            proc2 = subprocess.Popen(settle_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            out1, err1 = proc1.communicate(timeout=30)
            out2, err2 = proc2.communicate(timeout=30)
            self.assertEqual(proc1.returncode, 0, err1)
            self.assertEqual(proc2.returncode, 0, err2)

            recovered = json.loads(outcomes_path.read_text(encoding="utf-8"))
            self.assertEqual(recovered["summary"]["arms"]["v2_baseline"]["horizons"]["T+5"]["settled_count"], 31)

            # Tampering immutable run.eval.json MUST fail closed!
            orig_bytes = eval_path.read_bytes()
            eval_path.write_bytes(orig_bytes + b" ")
            p_fail = subprocess.run(settle_cmd, capture_output=True, text=True, check=False)
            self.assertEqual(p_fail.returncode, 1)
            self.assertIn("eval_artifact_tampered_or_conflict", p_fail.stderr)
            eval_path.write_bytes(orig_bytes)

            # Missing run.eval.json recovers deterministically from authoritative SQLite
            eval_path.unlink()
            p_rec = subprocess.run(settle_cmd, capture_output=True, text=True, check=False)
            self.assertEqual(p_rec.returncode, 0, p_rec.stderr)
            self.assertEqual(hashlib.sha256(eval_path.read_bytes()).hexdigest(), hashlib.sha256(orig_bytes).hexdigest())

            # Report & Role2 summary CLIs
            p_rep = subprocess.run(
                [_python_exe(), "-B", "-m", "market_intelligence.v3_evaluation", "--root", str(v3_root), "report", "--kind", "shadow", "--run-id", "cli-demo"],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(p_rep.returncode, 0, p_rep.stderr)
            self.assertEqual(json.loads(p_rep.stdout)["llm_posts_used"], 0)

            p_r2 = subprocess.run(
                [_python_exe(), "-B", "-m", "market_intelligence.v3_evaluation", "--root", str(v3_root), "role2-summary", "--as-of-utc", f"{future[-1]}T09:00:00Z"],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(p_r2.returncode, 0, p_r2.stderr)
            self.assertEqual(json.loads(p_r2.stdout)["total_dedup_samples"], 0)

            # Storage pragmas & clean read-only sidecar invariance check on closed v3_evaluation.sqlite3
            eval_db_file = v3_root / "v3_evaluation.sqlite3"
            for suf in ("-wal", "-shm"):
                self.assertFalse(Path(str(eval_db_file) + suf).exists())
            eval_dir_before = sorted(p.name for p in v3_root.iterdir())
            with V3EvaluationStore.open_readonly(eval_db_file) as evro:
                st = evro.storage_stats()
                self.assertEqual(st["max_db_bytes"], DATABASE_LIMIT)
                self.assertEqual(st["max_page_count"], MAX_PAGE_COUNT)
            self.assertEqual(sorted(p.name for p in v3_root.iterdir()), eval_dir_before)

            # Frozen V1/V2 zero regression assertions
            validate_v2_contracts()
            validate_v3_contracts()
            with self.assertRaises(Invalid):
                research.safe_text("建议买入", "claim")
