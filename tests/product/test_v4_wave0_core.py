"""Offline unit & adversarial negative tests for V4 Wave 0 Part 1 (PR #49).

Covers:
- Isolated V4 external directory & read-only V3 overlay (zero writes / zero schema collision)
- N01/N02/N03: fabricated citations, dual-timestamp PIT cutoff, post-close intraday ban, 7-field claim & no L1-L5
- N04: 4D license permission fail-closed (empty set, unknown license, purpose non-transferability)
- 31-sector multi-horizon rotation (R1/R5/R20), 60-session Z (excl. current day), 4-state hysteresis & missing-data streak reset
- Wave 0 3 anomaly divergences (turnover surge + stalled return, strength + 3d shrinking turnover, benchmark up + breadth drop >=6)
- N06: 6D event scoring (C/T/A/N/P/B), 373d overseas vs 2d domestic contract, long-holiday T+1 disablement,
       cross-bucket date_range pending, A=0 exclusion, C<2 no auto-upgrade, no N=3 without benchmark, 4-tuple non-empty report_period dedup
- Judgment verification ledger (<=3/day, 4-state auto-settlement, price != logic, conflict anti-cherry-picking, no indefinite extension)
- N09: M3 supersedes append-only chain with fork prohibition and immutable originals
- Watchlist (<=10 active tracked events) & 10-second feedback immutability
- Zero-LLM replay CLI, CI fail-closed collect gate, and BLS macro routing strictly into v4/market.sqlite3
"""

from __future__ import annotations

from contextlib import redirect_stdout
from decimal import Decimal
import hashlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from market_intelligence import (
    research,
    v2_contracts,
    v3_contracts,
    v4_contracts,
    v4_daily,
    v4_events,
    v4_ledger,
    v4_market,
    v4_snapshot,
)
from market_intelligence.models import Invalid, instant
from market_intelligence.v2_contracts import load_v2_taxonomy
from market_intelligence.v3_calendar import build_builtin_v3_calendar
from market_intelligence.v3_event_store import V3EventStore
from market_intelligence.v3_market_store import V3MarketStore
from market_intelligence.v3_sources import normalize_to_v3_event


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _make_benchmarks(pct: str = "0.50", close: str = "3400") -> list[dict]:
    return [
        {
            "symbol": sym,
            "open": "3380",
            "high": "3420",
            "low": "3370",
            "close": close,
            "prev_close": "3383",
            "pct_change": pct,
            "turnover_cny": "350000000000",
            "volume_shares": "10000000000",
            "ohlc_status": "obtained",
        }
        for sym in ("000001.SH", "399001.SZ", "399006.SZ")
    ]


def _make_sectors(
    *,
    default_pct: str = "0.50",
    default_turnover: str = "30000000000",
    overrides: dict[str, dict[str, str]] | None = None,
    invalid_codes: set[str] | None = None,
) -> list[dict]:
    tax = load_v2_taxonomy()
    ov = overrides or {}
    inv = invalid_codes or set()
    rows: list[dict] = []
    for s in tax.sectors:
        sc = s.sector_code
        custom = ov.get(sc, {})
        is_valid = sc not in inv
        rows.append(
            {
                "sector_code": sc,
                "open": "1980",
                "high": "2020",
                "low": "1970",
                "close": custom.get("close", "2000"),
                "prev_close": "1990",
                "pct_change": None if not is_valid else custom.get("pct_change", default_pct),
                "turnover_cny": None if not is_valid else custom.get("turnover_cny", default_turnover),
                "volume_shares": "500000000",
                "pe_ttm": "25.0",
                "pb": "2.2",
                "ohlc_status": "obtained",
                "valuation_status": "obtained",
                "is_valid_for_coverage": is_valid,
                "missing_reason_code": None if is_valid else "missing_sector_data",
            }
        )
    return rows


def _ingest_market_day(
    store: V3MarketStore,
    *,
    trade_date: str,
    received_at: str,
    run_id: str,
    origin_kind: str = "live_capture",
    record_kind: str = "formal",
    bench_pct: str = "0.50",
    default_sector_pct: str = "0.50",
    default_turnover: str = "30000000000",
    sector_overrides: dict[str, dict[str, str]] | None = None,
    invalid_codes: set[str] | None = None,
    total_turnover_cny: str = "930000000000",
) -> None:
    store.ingest_domain_batch(
        {
            "run_id": run_id,
            "record_kind": record_kind,
            "origin_kind": origin_kind,
            "domain": "core_daily",
            "provider_id": "v2_public",
            "source_id": "v3_bundle",
            "source_license": "v2_public_market_bundle",
            "trade_date": trade_date,
            "received_at": received_at,
            "market_summary": {
                "market_scope": "SSE_SZSE",
                "total_turnover_cny": total_turnover_cny,
                "total_volume_shares": "50000000000",
                "turnover_status": "obtained",
            },
            "benchmarks": _make_benchmarks(pct=bench_pct),
            "sectors": _make_sectors(
                default_pct=default_sector_pct,
                default_turnover=default_turnover,
                overrides=sector_overrides,
                invalid_codes=invalid_codes,
            ),
        }
    )


def _make_event_candidate(
    *,
    source_id: str,
    source_tier: str,
    source_license: str,
    locator: str,
    title: str,
    summary: str,
    published_at: str,
    received_at: str,
    run_id: str,
    event_date: str | None,
    event_date_end: str | None = None,
    date_precision: str = "exact_day",
    impact_sectors: list[str] | None = None,
    impact_level: str = "high",
    direction: str = "positive",
    subject: str | None = None,
    action: str | None = None,
    object_name: str | None = None,
    report_period: str | None = None,
    has_occurrence_cue: bool = False,
    is_official_reschedule: bool = False,
    record_kind: str = "formal",
) -> dict:
    return normalize_to_v3_event(
        source_id=source_id,
        source_tier=source_tier,
        source_license=source_license,
        locator=locator,
        title=title,
        summary=summary,
        published_at=published_at,
        received_at=received_at,
        run_id=run_id,
        source_timezone="Asia/Shanghai",
        subject=subject,
        action=action,
        object_name=object_name,
        report_period=report_period,
        raw_time_span=event_date,
        event_date=event_date,
        event_date_end=event_date_end,
        date_precision=date_precision,
        impact_sectors=impact_sectors or [],
        impact_level=impact_level,
        direction=direction,
        has_occurrence_cue=has_occurrence_cue,
        is_official_reschedule=is_official_reschedule,
        record_kind=record_kind,
        taxonomy=load_v2_taxonomy(),
    )


class V4Wave0CoreTest(unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name).resolve()
        self.v3_dir = self.root / "v3_ro"
        self.v4_dir = self.root / "v4_work"
        self.v3_dir.mkdir(parents=True, exist_ok=True)
        self.v4_dir.mkdir(parents=True, exist_ok=True)

    def tearDown(self):
        self.temp.cleanup()
        super().tearDown()

    # 1. Directory isolation, V3 read-only overlay & N01/N02/N03/N04 checks
    def test_v4_directory_isolation_v3_readonly_overlay_and_permissions_n01_n04(self):
        # Overlapping V3/V2/V1 marker must be rejected
        bad_dir = self.root / "overlap_v3"
        bad_dir.mkdir()
        (bad_dir / "v3_market.sqlite3").write_bytes(b"placeholder")
        with self.assertRaises(Invalid):
            v4_snapshot.external_v4_dir(bad_dir)

        # Populate a sealed read-only V3 store with market + 2 events (one valid, one published_at time-travel)
        v3_mkt_path = self.v3_dir / "v3_market.sqlite3"
        v3_ev_path = self.v3_dir / "v3_events.sqlite3"
        with V3MarketStore(v3_mkt_path) as ms:
            _ingest_market_day(
                ms,
                trade_date="2026-12-22",
                received_at="2026-12-22T08:00:00Z",
                run_id="v3-1222",
                bench_pct="0.50",
            )
        with V3EventStore(v3_ev_path) as es:
            es.ingest_normalized_events(
                [
                    _make_event_candidate(
                        source_id="cninfo_disclosure",
                        source_tier="tier_a_official",
                        source_license="cninfo_public_disclosure",
                        locator="https://www.cninfo.com.cn/mock/1",
                        title="[688001 半导体设备龙头] 关于签署重大光刻设备采购合同的公告",
                        summary="预计交付周期在2026-12-24完成验收",
                        published_at="2026-12-22T06:30:00Z",
                        received_at="2026-12-22T07:30:00Z",
                        run_id="v3-ev-1",
                        event_date="2026-12-24",
                        impact_sectors=["SW_ELECTRONICS"],
                    ),
                    _make_event_candidate(
                        source_id="fed_press",
                        source_tier="tier_a_official",
                        source_license="fed_public_official",
                        locator="https://www.federalreserve.gov/mock/future_pub",
                        title="FOMC future published release",
                        summary="Interest rate decision",
                        published_at="2026-12-22T07:50:00Z",
                        received_at="2026-12-22T08:00:00Z",
                        run_id="v3-ev-2",
                        event_date="2026-12-25",
                    ),
                ],
                record_kind="formal",
            )
            # Simulate a tampered/clock-skewed legacy row with published_at_utc > cutoff while received_at_utc <= cutoff
            es.db.execute(
                "UPDATE v3_event_evidence SET published_at = ?, published_at_utc = ? WHERE locator = ?",
                (
                    "2026-12-22T12:00:00Z",
                    "2026-12-22T12:00:00.000000Z",
                    "https://www.federalreserve.gov/mock/future_pub",
                ),
            )
            es.db.commit()

        # Record exact V3 file bytes and file listing before V4 overlay reads
        v3_files_before = sorted(p.name for p in self.v3_dir.iterdir())
        v3_mkt_hash_before = _sha256_file(v3_mkt_path)
        v3_ev_hash_before = _sha256_file(v3_ev_path)

        with v4_snapshot.V4DualSourceReader(v4_data_dir=self.v4_dir, v3_data_dir=self.v3_dir) as reader:
            snap = reader.load_market_snapshot_as_of("2026-12-22", "2026-12-22T08:30:00Z", record_kind="formal")
            self.assertIsNotNone(snap)
            self.assertEqual(snap["store_origin"], "v3_market_readonly")
            events, stats = reader.load_events_as_of("2026-12-22T08:30:00Z", record_kind="formal")
            self.assertEqual(len(events), 1)
            self.assertEqual(stats["time_travel_evidence_filtered"], 1)
            self.assertEqual(stats["time_travel_events_dropped"], 1)

        # Verify V3 directory remained 100% untouched byte-for-byte with zero new sidecars
        self.assertEqual(sorted(p.name for p in self.v3_dir.iterdir()), v3_files_before)
        self.assertEqual(_sha256_file(v3_mkt_path), v3_mkt_hash_before)
        self.assertEqual(_sha256_file(v3_ev_path), v3_ev_hash_before)

        # Backfill-assisted replay semantics: post-cutoff historical_backfill visible ONLY when allow_backfill_replay=True
        # and strictly marked eligible_for_forward_stats=False; future live_capture stays blocked.
        with V3MarketStore(v3_mkt_path) as ms:
            _ingest_market_day(
                ms,
                trade_date="2026-12-21",
                received_at="2026-12-26T15:00:00Z",
                run_id="v3-bf-1221",
                origin_kind="historical_backfill",
                bench_pct="0.20",
            )
        with v4_snapshot.V4DualSourceReader(v4_data_dir=self.v4_dir, v3_data_dir=self.v3_dir) as reader:
            self.assertIsNone(
                reader.load_market_snapshot_as_of(
                    "2026-12-21", "2026-12-21T09:00:00Z", record_kind="formal", allow_backfill_replay=False
                )
            )
            bf_snap = reader.load_market_snapshot_as_of(
                "2026-12-21", "2026-12-21T09:00:00Z", record_kind="formal", allow_backfill_replay=True
            )
            self.assertIsNotNone(bf_snap)
            self.assertEqual(bf_snap["replay_tag"], "backfill_assisted_replay")
            self.assertFalse(bf_snap["eligible_for_forward_stats"])

        # N04: 4D permission fail-closed checks
        self.assertFalse(v4_snapshot.evaluate_license_permissions([], "local_storage")["allowed"])
        self.assertFalse(v4_snapshot.evaluate_license_permissions(["unknown_vendor_x"], "personal_display")["allowed"])
        self.assertTrue(v4_snapshot.evaluate_license_permissions(["storage_only_local"], "local_storage")["allowed"])
        self.assertFalse(v4_snapshot.evaluate_license_permissions(["storage_only_local"], "personal_display")["allowed"])
        self.assertFalse(v4_snapshot.evaluate_license_permissions(["display_only_local"], "model_outbound")["allowed"])
        self.assertFalse(
            v4_snapshot.evaluate_license_permissions(["cninfo_public_disclosure"], "external_redistribution")["allowed"]
        )
        self.assertTrue(
            v4_snapshot.evaluate_license_permissions(["cninfo_public_disclosure"], "model_outbound")["allowed"]
        )

        # N01/N02/N03: ResearchClaim validation (forbid L1-L5, fabricated ref, empty invalidation, post-close intraday attribution)
        ev_reg = {
            "ev:post_close_news": {
                "evidence_ref": "ev:post_close_news",
                "evidence_kind": "event",
                "published_at_utc": "2026-12-22T09:30:00.000000Z",  # 17:30 CST (after 15:00 close = 07:00Z)
                "received_at_utc": "2026-12-22T09:31:00.000000Z",
            },
            "ev:intraday_news": {
                "evidence_ref": "ev:intraday_news",
                "evidence_kind": "event",
                "published_at_utc": "2026-12-22T05:00:00.000000Z",  # 13:00 CST (before close)
                "received_at_utc": "2026-12-22T05:05:00.000000Z",
            },
        }
        # L1-L5 forbidden in claim grade
        with self.assertRaises(Invalid):
            v4_snapshot.build_research_claim(
                kind="fact",
                subject_id="SW_ELECTRONICS",
                time_window="post_close",
                statement="半导体走强",
                evidence_refs=["ev:intraday_news"],
                grade="L1",
                invalidation="失效条件",
            )
        # Fabricated citation rejected
        bad_ref_claim = v4_snapshot.build_research_claim(
            kind="fact",
            subject_id="SW_ELECTRONICS",
            time_window="post_close",
            statement="半导体走强",
            evidence_refs=["ev:nonexistent"],
            grade="verified_fact",
            invalidation="失效条件",
        )
        with self.assertRaises(Invalid):
            v4_snapshot.validate_research_claim(
                bad_ref_claim, evidence_registry=ev_reg, as_of_utc="2026-12-22T10:00:00Z", trade_date="2026-12-22"
            )
        # Post-close news cannot explain pre_close intraday attribution (N02)
        post_close_attr = v4_snapshot.build_research_claim(
            kind="attribution",
            subject_id="SW_ELECTRONICS",
            time_window="pre_close",
            statement="盘中大涨源于晚间公告",
            evidence_refs=["ev:post_close_news"],
            grade="reasonable_inference",
            invalidation="若证据早于盘中则不适用",
        )
        with self.assertRaises(Invalid):
            v4_snapshot.validate_research_claim(
                post_close_attr, evidence_registry=ev_reg, as_of_utc="2026-12-22T10:00:00Z", trade_date="2026-12-22"
            )
        # Verify V4 rejects placing data_dir inside a subdirectory of V3 historical root (P0-02)
        with self.assertRaises(Invalid):
            v4_snapshot.v4_paths(self.v3_dir / "runs" / "side", v3_data_dir=self.v3_dir)
        with self.assertRaises(Invalid):
            v4_snapshot.external_v4_dir(bad_dir / "nested" / "sub")

        # Post-close mixed-reference bypass attempt must be blocked (P0-05)
        mixed_attr = v4_snapshot.build_research_claim(
            kind="attribution",
            subject_id="SW_ELECTRONICS",
            time_window="pre_close",
            statement="盘中大涨源于晚间公告（混入一条盘中引用企图绕过）",
            evidence_refs=["ev:intraday_news", "ev:post_close_news"],
            grade="reasonable_inference",
            invalidation="若证据晚于收盘则失效",
        )
        with self.assertRaises(Invalid):
            v4_snapshot.validate_research_claim(
                mixed_attr, evidence_registry=ev_reg, as_of_utc="2026-12-22T10:00:00Z", trade_date="2026-12-22"
            )

        # Pre-close news explaining pre_close attribution passes
        valid_attr = v4_snapshot.build_research_claim(
            kind="attribution",
            subject_id="SW_ELECTRONICS",
            time_window="pre_close",
            statement="午后走强与盘中正式披露一致",
            evidence_refs=["ev:intraday_news"],
            grade="reasonable_inference",
            invalidation="若后续订单证伪则失效",
        )
        checked = v4_snapshot.validate_research_claim(
            valid_attr, evidence_registry=ev_reg, as_of_utc="2026-12-22T10:00:00Z", trade_date="2026-12-22"
        )
        self.assertEqual(checked["grade"], "reasonable_inference")

    # 2. 4-state hysteresis, missing-data streak break, immediate downgrade, 60d Z & Wave 0 3 anomalies
    def test_hysteresis_missing_data_break_immediate_downgrade_z60_and_wave0_anomalies(self):
        # Hysteresis unit verification
        # Cold start: Day 1 R5=1.2, delta_R5=+0.4 -> candidate sustained_strong, streak=1, still unconfirmed
        s1 = v4_market.evaluate_sector_hysteresis_state(
            prior_state=None,
            r1_pct=Decimal("0.6"),
            r5_pct=Decimal("1.2"),
            delta_r5_pct=Decimal("0.4"),
            z_score=None,
        )
        self.assertFalse(s1["is_confirmed"])
        self.assertIsNone(s1["confirmed_state"])
        self.assertEqual(s1["pending_candidate_state"], "sustained_strong")
        self.assertEqual(s1["pending_streak"], 1)

        # Missing data interrupts streak back to 0!
        s_miss = v4_market.evaluate_sector_hysteresis_state(
            prior_state=s1,
            r1_pct=None,
            r5_pct=None,
            delta_r5_pct=None,
            z_score=None,
        )
        self.assertTrue(s_miss["missing_data_broke_streak"])
        self.assertEqual(s_miss["pending_streak"], 0)
        self.assertIsNone(s_miss["confirmed_state"])

        # Two consecutive valid sessions confirm sustained_strong
        c1 = v4_market.evaluate_sector_hysteresis_state(
            prior_state=s_miss,
            r1_pct=Decimal("0.8"),
            r5_pct=Decimal("1.5"),
            delta_r5_pct=Decimal("0.3"),
            z_score=None,
        )
        c2 = v4_market.evaluate_sector_hysteresis_state(
            prior_state=c1,
            r1_pct=Decimal("0.5"),
            r5_pct=Decimal("1.8"),
            delta_r5_pct=Decimal("0.3"),
            z_score=None,
        )
        self.assertTrue(c2["is_confirmed"])
        self.assertEqual(c2["confirmed_state"], "sustained_strong")
        self.assertEqual(c2["confirmed_group"], "strong")

        # Mid-band 0 < R5 < 1 holds prior strong group
        mid = v4_market.evaluate_sector_hysteresis_state(
            prior_state=c2,
            r1_pct=Decimal("-0.2"),
            r5_pct=Decimal("0.6"),
            delta_r5_pct=Decimal("-0.2"),
            z_score=None,
        )
        self.assertEqual(mid["confirmed_state"], "sustained_strong")
        self.assertEqual(mid["confirmed_group"], "strong")

        # Immediate downgrade on R1 <= -2.0 while R5 > 0 -> strength_weakening & non_strong; recovery requires 2 sessions
        down = v4_market.evaluate_sector_hysteresis_state(
            prior_state=mid,
            r1_pct=Decimal("-2.3"),
            r5_pct=Decimal("0.4"),
            delta_r5_pct=Decimal("-0.9"),
            z_score=None,
        )
        self.assertTrue(down["immediate_downgraded"])
        self.assertEqual(down["confirmed_state"], "strength_weakening")
        self.assertEqual(down["confirmed_group"], "non_strong")
        rec1 = v4_market.evaluate_sector_hysteresis_state(
            prior_state=down,
            r1_pct=Decimal("1.2"),
            r5_pct=Decimal("1.3"),
            delta_r5_pct=Decimal("0.9"),
            z_score=None,
        )
        self.assertEqual(rec1["confirmed_state"], "strength_weakening")  # 1 session NOT enough to recover
        self.assertEqual(rec1["pending_streak"], 1)
        rec2 = v4_market.evaluate_sector_hysteresis_state(
            prior_state=rec1,
            r1_pct=Decimal("0.9"),
            r5_pct=Decimal("1.7"),
            delta_r5_pct=Decimal("0.4"),
            z_score=None,
        )
        self.assertEqual(rec2["confirmed_state"], "sustained_strong")  # 2nd consecutive session recovers

        # 60-day Z checks: <60 -> None, zero std -> None, 60 prior sessions -> exact Z excluding current day
        z_short, st_short = v4_market._compute_z_score_prior_60([Decimal("0.5")] * 59, Decimal("3.0"))
        self.assertIsNone(z_short)
        self.assertIn("insufficient_history", st_short)
        z_zero, st_zero = v4_market._compute_z_score_prior_60([Decimal("1.0")] * 60, Decimal("3.0"))
        self.assertIsNone(z_zero)
        self.assertEqual(st_zero, "zero_std")
        # 30 values of -1 and 30 values of +1 -> mean=0, std=1; current=2.5 -> Z=+2.5000
        z_ok, st_ok = v4_market._compute_z_score_prior_60([Decimal("-1")] * 30 + [Decimal("1")] * 30, Decimal("2.5"))
        self.assertEqual(st_ok, "computed")
        self.assertEqual(z_ok, Decimal("2.5"))

        # Multi-session market analysis triggering all 3 Wave 0 anomalies cleanly
        dates = ["2026-12-15", "2026-12-16", "2026-12-17", "2026-12-18", "2026-12-21", "2026-12-22"]
        mkt_db = self.v4_dir / "market.sqlite3"
        with V3MarketStore(mkt_db) as ms:
            for idx, d in enumerate(dates):
                overrides: dict[str, dict[str, str]] = {}
                # SW_ELECTRONICS: R5 <= 0 (pct=0.0 vs bench=0.5), turnover surges +50% on final day -> Anomaly 1
                overrides["SW_ELECTRONICS"] = {
                    "pct_change": "0.00",
                    "turnover_cny": "60000000000" if idx == 5 else "30000000000",
                }
                # SW_BANK: R5 >= 1.0 (pct=1.2 vs bench=0.5), turnover shrinks 3 consecutive days (idx 2->3->4->5) -> Anomaly 2
                bank_turns = ["40000000000", "40000000000", "45000000000", "38000000000", "30000000000", "22000000000"]
                overrides["SW_BANK"] = {
                    "pct_change": "1.20",
                    "turnover_cny": bank_turns[idx],
                }
                # On final day (idx==5): benchmark up (+0.80), drop 12 sectors from +0.80 to -0.50 -> Anomaly 3
                if idx == 5:
                    for sc in (
                        "SW_MACHINERY",
                        "SW_COMPUTER",
                        "SW_AUTO",
                        "SW_UTILITIES",
                        "SW_POWER_EQUIP",
                        "SW_COAL",
                        "SW_PETROCHEM",
                        "SW_MEDIA",
                        "SW_COMM",
                        "SW_STEEL",
                        "SW_NONFERROUS",
                        "SW_CHEMICAL",
                    ):
                        overrides[sc] = {"pct_change": "-0.50", "turnover_cny": "30000000000"}
                _ingest_market_day(
                    ms,
                    trade_date=d,
                    received_at=f"{d}T08:00:00Z",
                    run_id=f"m-{d}",
                    bench_pct="0.80" if idx == 5 else "0.50",
                    default_sector_pct="0.90",
                    sector_overrides=overrides,
                )
            snaps = [
                ms.load_market_snapshot_as_of(d, "2026-12-22T09:00:00Z", record_kind="formal") for d in dates
            ]

        analysis = v4_market.analyze_market_window(snapshots_asc=[s for s in snaps if s is not None])
        anom_types = {a["anomaly_type"] for a in analysis["anomalies"]}
        self.assertIn("turnover_surge_stalled_return", anom_types)
        self.assertIn("price_strength_shrinking_turnover", anom_types)
        self.assertIn("benchmark_up_breadth_contraction", anom_types)
        # R20 and Z60 must report insufficient_history (never zero-filled!)
        elec = next(s for s in analysis["sectors"] if s["sector_code"] == "SW_ELECTRONICS")
        self.assertIsNone(elec["r20_pct"])
        self.assertEqual(elec["r20_status"], "insufficient_history")
        self.assertIsNone(elec["z_score_60d"])
        self.assertIn("insufficient_history", elec["z_status"])
        self.assertTrue(elec["turnover_share_is_activity_proxy_only"])

        # Incomplete 31-sector denominator must suppress breadth contraction anomaly (fail-closed)
        broken_last = json.loads(json.dumps(snaps[-1]))
        broken_last["valid_sector_count"] = 30
        broken_last["sectors"][0]["is_valid_for_coverage"] = False
        broken_last["sectors"][0]["pct_change"] = None
        broken_analysis = v4_market.analyze_market_window(
            snapshots_asc=[s for s in snaps[:-1] if s is not None] + [broken_last]
        )
        self.assertNotIn("benchmark_up_breadth_contraction", {a["anomaly_type"] for a in broken_analysis["anomalies"]})

    # 3. N06: 6D events model, 373d vs 2d regression, long-holiday T+1 disable, A=0/C<2/benchmark/4-tuple
    def test_events_6d_373d_vs_2d_long_holiday_a0_c_low_and_4tuple_dedup(self):
        cal = build_builtin_v3_calendar()
        trade_date = "2026-12-23"

        def _ev(eid: str, **kw) -> dict:
            base = {
                "event_id": eid,
                "canonical_key": kw.pop("canonical_key", eid),
                "title": kw.pop("title", "测试事件"),
                "summary": kw.pop("summary", ""),
                "source_tier": kw.pop("source_tier", "tier_a_official"),
                "impact_sectors": kw.pop("impact_sectors", []),
                "effective_status": kw.pop("effective_status", "upcoming"),
                "effective_event_date": kw.pop("effective_event_date", "2026-12-25"),
                "event_date_end": kw.pop("event_date_end", None),
                "actual_event_date": kw.pop("actual_event_date", None),
                "effective_date_precision": kw.pop("effective_date_precision", "exact_day"),
                "revision": kw.pop("revision", 1),
                "subject": kw.pop("subject", None),
                "action": kw.pop("action", None),
                "object_name": kw.pop("object_name", None),
                "report_period": kw.pop("report_period", None),
                "evidence": kw.pop(
                    "evidence",
                    [
                        {
                            "evidence_id": f"evid_{eid}",
                            "source_id": kw.pop("source_id", "cninfo_disclosure"),
                            "source_tier": "tier_a_official",
                            "source_license": "cninfo_public_disclosure",
                            "has_rumor_cue": kw.pop("has_rumor_cue", False),
                            "published_at_utc": "2026-12-23T06:00:00.000000Z",
                            "received_at_utc": "2026-12-23T06:10:00.000000Z",
                        }
                    ],
                ),
            }
            base.update(kw)
            return base

        # Core V3 pain-point regression: 373d Fed overseas regulatory item vs 2d domestic major contract
        overseas_373d = _ev(
            "ev_fed_373d",
            title="Federal Reserve Board announces 2027 FOMC interest rate framework review",
            summary="Long-term interest rate schedule in 2027",
            effective_event_date="2027-12-31",  # 373 days ahead!
            source_id="fed_press",
            impact_sectors=["SW_BANK"],
        )
        domestic_2d = _ev(
            "ev_cn_2d",
            title="[688012 中微半导体] 关于签署重大半导体刻蚀设备采购合同的公告",
            summary="重大合同金额超15亿元，预计2026-12-25正式签约生效",
            effective_event_date="2026-12-25",  # 2 days ahead!
            source_id="cninfo_disclosure",
            impact_sectors=["SW_ELECTRONICS"],
        )
        no_a_share_overseas = _ev(
            "ev_fed_cra",
            title="Federal Reserve Board approves application under Community Reinvestment Act for local bank holding company",
            summary="Routine state member bank supervisory enforcement action",
            effective_event_date="2026-12-24",
            source_id="fed_press",
            impact_sectors=[],
        )
        unverified_rumor = _ev(
            "ev_rumor_t1",
            title="市场传闻某机器人巨头明日发布新品",
            summary="未核实小道消息",
            source_tier="tier_b_fast_news",
            effective_event_date="2026-12-24",
            source_id="sina_7x24_finance",
            has_rumor_cue=True,
            impact_sectors=["SW_MACHINERY"],
        )
        routine_gov_noise = _ev(
            "ev_cninfo_board",
            title="[000999 某公司] 关于选举董事长及董事会专门委员会委员的公告",
            summary="常规治理换届会议",
            effective_event_date="2026-12-24",
            source_id="cninfo_disclosure",
            impact_sectors=["SW_NONBANK_FIN"],
        )
        cross_bucket_range = _ev(
            "ev_cross_range",
            title="[600900 某电力公司] 关于重大电站投产验收窗口的提示公告",
            summary="验收窗口跨7日界线",
            effective_event_date="2026-12-25",
            event_date_end="2027-01-05",
            effective_date_precision="date_range",
            source_id="cninfo_disclosure",
            impact_sectors=["SW_UTILITIES"],
        )

        res = v4_events.evaluate_events_6d_and_radar(
            events=[overseas_373d, domestic_2d, no_a_share_overseas, unverified_rumor, routine_gov_noise, cross_bucket_range],
            trade_date=trade_date,
            calendar=cal,
        )
        # Only domestic_2d qualifies for the 7-day radar!
        self.assertEqual([e["event_id"] for e in res["selected_radar"]], ["ev_cn_2d"])
        by_id = {e["event_id"]: e for e in res["all_candidates"]}
        self.assertEqual(by_id["ev_fed_373d"]["time_bucket"], "LONG_TERM_CALENDAR")
        self.assertEqual(by_id["ev_fed_373d"]["decision"], "long_term_calendar")
        self.assertEqual(by_id["ev_fed_cra"]["scores_6d"]["A"], 0)
        self.assertEqual(by_id["ev_fed_cra"]["decision"], "source_index_only")
        self.assertEqual(by_id["ev_rumor_t1"]["scores_6d"]["C"], 0)
        self.assertEqual(by_id["ev_rumor_t1"]["decision"], "unverified_queue")
        self.assertEqual(by_id["ev_cninfo_board"]["decision"], "filtered_noise")
        self.assertEqual(by_id["ev_cross_range"]["time_bucket"], "UNCERTAIN_DATE")
        self.assertEqual(by_id["ev_cross_range"]["decision"], "uncertain_date_pending")
        # Full denominator preserved (all 6 candidates retained)
        self.assertEqual(res["total_evaluated_candidates"], 6)

        # Without expectation benchmark, N cannot reach 3; with verified PIT benchmark deviation, N=3
        self.assertLess(by_id["ev_cn_2d"]["scores_6d"]["N"], 3)
        res_bm = v4_events.evaluate_events_6d_and_radar(
            events=[domestic_2d],
            trade_date=trade_date,
            as_of_utc="2026-12-23T09:00:00Z",
            expectation_benchmarks={
                "ev_cn_2d": {
                    "benchmark_type": "official_or_company_guidance",
                    "verified": True,
                    "frozen_at_utc": "2026-12-22T09:00:00Z",
                    "source_ref": "ev:guidance_2026q4",
                    "material_deviation": True,
                }
            },
            calendar=cal,
        )
        self.assertEqual(res_bm["selected_radar"][0]["scores_6d"]["N"], 3)

        # P1-13: Unverified or future-frozen benchmark MUST NOT earn N=3
        res_bm_bad = v4_events.evaluate_events_6d_and_radar(
            events=[domestic_2d],
            trade_date=trade_date,
            as_of_utc="2026-12-23T09:00:00Z",
            expectation_benchmarks={
                "ev_cn_2d": {
                    "benchmark_type": "verified_consensus",
                    "verified": False,
                    "frozen_at_utc": "2027-01-01T00:00:00Z",
                    "source_ref": "ev:future",
                    "material_deviation": True,
                }
            },
            calendar=cal,
        )
        self.assertLess(res_bm_bad["selected_radar"][0]["scores_6d"]["N"], 3)
        self.assertFalse(res_bm_bad["selected_radar"][0]["has_verified_expectation_benchmark"])

        # Long holiday rule: 2026-02-13 (last trading day before Spring Festival; next trading day 2026-02-24 is 11d away > 7d)
        b_hol_3d = v4_events.classify_event_time_bucket(
            trade_date="2026-02-13",
            event_date="2026-02-15",
            date_precision="exact_day",
            effective_status="upcoming",
            actual_event_date=None,
            calendar=cal,
        )
        self.assertFalse(b_hol_3d["t_plus_1_enabled"])
        self.assertEqual(b_hol_3d["time_bucket"], "WITHIN_3D")
        b_hol_8d = v4_events.classify_event_time_bucket(
            trade_date="2026-02-13",
            event_date="2026-02-24",
            date_precision="exact_day",
            effective_status="upcoming",
            actual_event_date=None,
            calendar=cal,
        )
        self.assertEqual(b_hol_8d["time_bucket"], "LONG_TERM_CALENDAR")

        # 4-tuple dedup requires non-empty report_period for cross-period merge
        dup_a = _ev("e1", subject="国电南瑞", action="发布财报", object_name="净利润", report_period="2026Q3")
        dup_b = _ev("e2", subject="国电南瑞", action="发布财报", object_name="净利润", report_period="2026Q3")
        empty_a = _ev("e3", subject="国电南瑞", action="签署合同", object_name="电网订单", report_period="")
        empty_b = _ev("e4", subject="国电南瑞", action="签署合同", object_name="电网订单", report_period="")
        deduped, merged_cnt = v4_events.deduplicate_v4_events([dup_a, dup_b, empty_a, empty_b])
        self.assertEqual(merged_cnt, 1)
        self.assertEqual(len(deduped), 3)

    # 4. Judgment ledger, price!=logic separation, M3 supersedes anti-fork (N09), watchlist & feedback immutability
    def test_ledger_judgments_settlement_m3_antifork_watchlist_and_feedback(self):
        with v4_ledger.V4ResearchLedger(self.v4_dir) as ledger:
            self.assertEqual(ledger.verify_integrity(), "ok")

            # Register 3 core judgments on 2026-12-22; 4th must fail
            j1 = ledger.register_judgment(
                record_kind="formal",
                trade_date="2026-12-22",
                created_at_utc="2026-12-22T08:30:00Z",
                judgment_type="sector_performance",
                subject_id="SW_ELECTRONICS",
                statement="半导体5日相对超额收益突破+2%",
                evidence_refs=["mkt:2026-12-22:b1"],
                counter_evidence="高成交拥挤下可能冲高回落",
                direction_hypothesis="相对走强",
                watch_indicators=["SW_ELECTRONICS R5"],
                realization_condition="R5 >= 2.0",
                invalidation_condition="R5 <= -1.0",
                verification_deadline="2026-12-25",
                settlement_rule={
                    "sector_code": "SW_ELECTRONICS",
                    "metric": "r5_pct",
                    "realize_op": ">=",
                    "realize_threshold": "2.0",
                    "invalidate_op": "<=",
                    "invalidate_threshold": "-1.0",
                },
            )
            j2 = ledger.register_judgment(
                record_kind="formal",
                trade_date="2026-12-22",
                created_at_utc="2026-12-22T08:31:00Z",
                judgment_type="fundamental_realization",
                subject_id="SW_POWER_EQUIP",
                statement="特高压招标订单同比改善",
                evidence_refs=["ev:1"],
                counter_evidence="电网资本开支节奏延后",
                direction_hypothesis="基本面兑现",
                watch_indicators=["国网中标金额"],
                realization_condition="官方披露中标额增长",
                invalidation_condition="中标额下滑或延期",
                verification_deadline="2026-12-24",
                settlement_rule={"fact_key": "uhv_orders_2026q4"},
            )
            j3 = ledger.register_judgment(
                record_kind="formal",
                trade_date="2026-12-22",
                created_at_utc="2026-12-22T08:32:00Z",
                judgment_type="sector_performance",
                subject_id="SW_BANK",
                statement="冲突裁决测试判断",
                evidence_refs=["mkt:2026-12-22:b1"],
                counter_evidence="反方证据",
                direction_hypothesis="冲突测试",
                watch_indicators=["SW_BANK R5"],
                realization_condition="R5 >= 0.0",
                invalidation_condition="R5 <= 1.0",
                verification_deadline="2026-12-25",
                settlement_rule={
                    "sector_code": "SW_BANK",
                    "metric": "r5_pct",
                    "realize_op": ">=",
                    "realize_threshold": "0.0",
                    "invalidate_op": "<=",
                    "invalidate_threshold": "1.0",
                },
            )
            with self.assertRaises(Invalid):
                ledger.register_judgment(
                    record_kind="formal",
                    trade_date="2026-12-22",
                    created_at_utc="2026-12-22T08:33:00Z",
                    judgment_type="sector_performance",
                    subject_id="SW_COAL",
                    statement="第4条判断应被拒绝",
                    evidence_refs=["mkt:2026-12-22:b1"],
                    counter_evidence="反方",
                    direction_hypothesis="测试",
                    watch_indicators=["R5"],
                    realization_condition="R5 >= 1",
                    invalidation_condition="R5 <= -1",
                    verification_deadline="2026-12-25",
                    settlement_rule={"sector_code": "SW_COAL", "metric": "r5_pct"},
                )

            # Settle on 2026-12-24: SW_ELECTRONICS R5=2.5 (realized), SW_POWER_EQUIP R5=+8.0 (price surge CANNOT realize fundamental -> expires on deadline!),
            # SW_BANK R5=0.5 triggers BOTH realize & invalidate -> conflict forbids cherry-picking -> invalidated!
            settled = ledger.settle_due_judgments(
                trade_date="2026-12-24",
                as_of_utc="2026-12-24T08:00:00Z",
                market_analysis={
                    "market_evidence_ref": "mkt:2026-12-24:b2",
                    "sectors": [
                        {"sector_code": "SW_ELECTRONICS", "r5_pct": "2.5000"},
                        {"sector_code": "SW_POWER_EQUIP", "r5_pct": "8.0000"},
                        {"sector_code": "SW_BANK", "r5_pct": "0.5000"},
                    ],
                },
                events_analysis={"all_candidates": []},
                record_kind="formal",
            )
            by_jid = {s["judgment_id"]: s for s in settled}
            self.assertEqual(by_jid[j1["judgment_id"]]["new_status"], "realized")
            self.assertEqual(by_jid[j2["judgment_id"]]["new_status"], "expired_insufficient_evidence")
            self.assertEqual(by_jid[j3["judgment_id"]]["new_status"], "invalidated")

            # Followup judgment preserves original expired judgment and links parent_judgment_id
            j2_follow = ledger.register_judgment(
                record_kind="formal",
                trade_date="2026-12-25",
                created_at_utc="2026-12-25T08:00:00Z",
                judgment_type="fundamental_realization",
                subject_id="SW_POWER_EQUIP",
                statement="延续跟踪特高压招标订单",
                evidence_refs=["ev:1"],
                counter_evidence="节奏仍可能滞后",
                direction_hypothesis="基本面兑现",
                watch_indicators=["国网中标金额"],
                realization_condition="官方中标公告",
                invalidation_condition="招标取消",
                verification_deadline="2027-01-10",
                settlement_rule={"fact_key": "uhv_orders_2027q1"},
                parent_judgment_id=j2["judgment_id"],
            )
            self.assertEqual(j2_follow["parent_judgment_id"], j2["judgment_id"])

            # N09: M3 supersedes chain + fork prohibition + immutable original judgment
            c1 = ledger.record_m3_correction(
                record_kind="formal",
                target_kind="judgment",
                root_id=j1["judgment_id"],
                supersedes_id=j1["judgment_id"],
                created_at_utc="2026-12-25T09:00:00Z",
                error_reason="原始证据时间口径更正",
                affected_objects=[j1["judgment_id"]],
                evidence_changes=["新增官方复核披露 ev:2"],
                corrected_summary="维持原判断记录不变，追加口径勘误",
            )
            self.assertTrue(c1["skip_reminder_ack"])
            # Forking from root_id again must be rejected
            with self.assertRaises(Invalid):
                ledger.record_m3_correction(
                    record_kind="formal",
                    target_kind="judgment",
                    root_id=j1["judgment_id"],
                    supersedes_id=j1["judgment_id"],
                    created_at_utc="2026-12-25T09:05:00Z",
                    error_reason="非法分叉",
                    affected_objects=[j1["judgment_id"]],
                    evidence_changes=["ev:3"],
                    corrected_summary="不应成功",
                )
            # Linear continuation from c1 succeeds
            c2 = ledger.record_m3_correction(
                record_kind="formal",
                target_kind="judgment",
                root_id=j1["judgment_id"],
                supersedes_id=c1["correction_id"],
                created_at_utc="2026-12-25T09:10:00Z",
                error_reason="补充最终统计口径",
                affected_objects=[j1["judgment_id"]],
                evidence_changes=["补充 ev:4"],
                corrected_summary="二次勘误完成",
            )
            self.assertEqual(len(ledger.list_corrections(record_kind="formal", root_id=j1["judgment_id"])), 2)
            self.assertEqual(c2["supersedes_id"], c1["correction_id"])

            # Watchlist <= 10 active tracked events
            for i in range(10):
                ledger.add_tracked_event(
                    theme_id="semiconductor" if i % 3 == 0 else ("robotics" if i % 3 == 1 else "power_energy"),
                    title=f"长期跟踪事件{i}",
                    reason="核心产业验证节点",
                    key_variables=f"变量{i},国产替代",
                    next_verification_node="2027Q1披露",
                    created_at_utc=f"2026-12-22T08:0{i}:00Z",
                )
            with self.assertRaises(Invalid):
                ledger.add_tracked_event(
                    theme_id="semiconductor",
                    title="第11条应超限拒绝",
                    reason="测试上限",
                    key_variables="变量11",
                    next_verification_node="2027Q1",
                    created_at_utc="2026-12-22T09:00:00Z",
                )

            # 10-second feedback append-only & never mutates judgment digest/status
            before_j1 = next(x for x in ledger.list_judgments(record_kind="formal") if x["judgment_id"] == j1["judgment_id"])
            fb = ledger.record_feedback(
                record_kind="formal",
                target_kind="judgment",
                target_id=j1["judgment_id"],
                action="questionable",
                created_at_utc="2026-12-25T10:00:00Z",
                note="样本偏短需继续观察",
            )
            self.assertFalse(fb["mutated_historical_records"])
            after_j1 = next(x for x in ledger.list_judgments(record_kind="formal") if x["judgment_id"] == j1["judgment_id"])
            self.assertEqual(before_j1["judgment_digest"], after_j1["judgment_digest"])
            self.assertEqual(before_j1["status"], after_j1["status"])
            with self.assertRaises(Invalid):
                ledger.record_feedback(
                    record_kind="formal",
                    target_kind="judgment",
                    target_id=j1["judgment_id"],
                    action="force_upgrade_l1",
                    created_at_utc="2026-12-25T10:01:00Z",
                )

    # 5. End-to-end zero-LLM replay CLI, CI collect gate, BLS routing to v4/market.sqlite3 & V1/V2/V3 isolation
    def test_zero_llm_replay_cli_ci_collect_gate_and_bls_routing(self):
        # Populate read-only V3 with 6 trading days + 1 event + 1 tracked event -> run replay across 2 days for Deltas
        dates = ["2026-12-16", "2026-12-17", "2026-12-18", "2026-12-21", "2026-12-22", "2026-12-23"]
        v3_mkt = self.v3_dir / "v3_market.sqlite3"
        v3_ev = self.v3_dir / "v3_events.sqlite3"
        with V3MarketStore(v3_mkt) as ms:
            for d in dates:
                _ingest_market_day(
                    ms,
                    trade_date=d,
                    received_at=f"{d}T08:00:00Z",
                    run_id=f"r-{d}",
                    bench_pct="0.30",
                    default_sector_pct="0.40",
                    sector_overrides={"SW_ELECTRONICS": {"pct_change": "1.60", "turnover_cny": "45000000000"}},
                )
        with V3EventStore(v3_ev) as es:
            es.ingest_normalized_events(
                [
                    _make_event_candidate(
                        source_id="cninfo_disclosure",
                        source_tier="tier_a_official",
                        source_license="cninfo_public_disclosure",
                        locator="https://www.cninfo.com.cn/mock/chip-order",
                        title="[688012 中微公司] 关于签署重大半导体光刻设备订单合同的公告",
                        summary="预计2026-12-25正式交付",
                        published_at="2026-12-22T06:00:00Z",
                        received_at="2026-12-22T07:30:00Z",
                        run_id="r-ev-1222",
                        event_date="2026-12-25",
                        impact_sectors=["SW_ELECTRONICS"],
                    )
                ],
                record_kind="formal",
            )

        with v4_ledger.V4ResearchLedger(self.v4_dir) as ledger:
            ledger.add_tracked_event(
                theme_id="semiconductor",
                title="半导体光刻设备订单",
                reason="关注国产设备订单兑现",
                key_variables="光刻设备,订单合同",
                next_verification_node="2026-12-25交付",
                created_at_utc="2026-12-22T01:00:00Z",
            )

        # Replay Day 1 (2026-12-22) and Day 2 (2026-12-23) via CLI --json
        buf1 = io.StringIO()
        with redirect_stdout(buf1):
            rc1 = v4_daily.main(
                [
                    "replay",
                    "--trade-date",
                    "2026-12-22",
                    "--as-of-utc",
                    "2026-12-22T09:00:00Z",
                    "--v4-data-dir",
                    str(self.v4_dir),
                    "--v3-data-dir",
                    str(self.v3_dir),
                    "--record-kind",
                    "replay",
                    "--json",
                ]
            )
        self.assertEqual(rc1, 0)
        d1 = json.loads(buf1.getvalue())
        self.assertEqual(d1["status"], "OK")
        self.assertEqual(d1["llm_posts_used"], 0)
        self.assertEqual(d1["radar_count"], 1)

        buf2 = io.StringIO()
        with redirect_stdout(buf2):
            rc2 = v4_daily.main(
                [
                    "replay",
                    "--trade-date",
                    "2026-12-23",
                    "--as-of-utc",
                    "2026-12-23T09:00:00Z",
                    "--v4-data-dir",
                    str(self.v4_dir),
                    "--v3-data-dir",
                    str(self.v3_dir),
                    "--record-kind",
                    "replay",
                    "--json",
                ]
            )
        self.assertEqual(rc2, 0)
        d2 = json.loads(buf2.getvalue())
        self.assertEqual(d2["status"], "OK")
        self.assertEqual(d2["llm_posts_used"], 0)
        self.assertGreaterEqual(d2["claim_count"], 2)
        self.assertIn("r20_insufficient_history:6/20_sessions", d2["coverage_gaps"])

        # Immutable snapshot tamper conflict must fail
        with v4_ledger.V4ResearchLedger(self.v4_dir) as ledger:
            orig_snap = ledger.get_snapshot(d2["snapshot_id"], record_kind="replay")
            self.assertIsNotNone(orig_snap)
            tampered = dict(orig_snap)  # type: ignore[arg-type]
            tampered["snapshot_digest"] = "0" * 64
            with self.assertRaises(Invalid):
                ledger.save_snapshot(tampered)

        # CI fail-closed guard on collect_v4_day(allow_network=True)
        with patch.dict(os.environ, {"CI": "true", "GITHUB_ACTIONS": "true"}):
            with self.assertRaises(Invalid):
                v4_daily.collect_v4_day(
                    trade_date="2026-12-24",
                    run_id="ci-blocked-run",
                    as_of_utc="2026-12-24T08:00:00Z",
                    v4_data_dir=self.v4_dir,
                    allow_network=True,
                )

        # Offline collect routing check: BLS macro from collect_v3_sources goes strictly to v4/market.sqlite3 (never v3/)
        bls_body = json.dumps(
            {
                "status": "REQUEST_SUCCEEDED",
                "Results": {
                    "series": [
                        {
                            "seriesID": "CUUR0000SA0",
                            "data": [{"year": "2026", "period": "M11", "value": "315.4"}],
                        }
                    ]
                },
            }
        ).encode("utf-8")

        def _mock_source_transport(req: dict):
            if req.get("host") == "api.bls.gov":
                return 200, {}, bls_body
            raise Invalid("mock_source_unavailable")

        v3_mkt_hash = _sha256_file(v3_mkt)
        v3_ev_hash = _sha256_file(v3_ev)
        col_res = v4_daily.collect_v4_day(
            trade_date="2026-12-24",
            run_id="v4-offline-bls",
            as_of_utc="2026-12-24T08:00:00Z",
            v4_data_dir=self.v4_dir,
            allow_network=False,
            include_market=False,
            include_events=True,
            include_official=True,
            include_fast_news=False,
            source_transport=_mock_source_transport,
            clock=lambda: instant("2026-12-24T08:00:00Z"),
        )
        self.assertEqual(col_res["status"], "OK")
        with V3MarketStore.open_readonly(self.v4_dir / "market.sqlite3") as v4_ms:
            macro_rows = v4_ms.load_macro_series_as_of("2026-12-24T09:00:00Z", record_kind="formal")
            self.assertGreaterEqual(len(macro_rows), 1)
        # V3 stores untouched!
        self.assertEqual(_sha256_file(v3_mkt), v3_mkt_hash)
        self.assertEqual(_sha256_file(v3_ev), v3_ev_hash)

        # Upstream V1/V2/V3/V4 invariants remain completely intact
        self.assertEqual(v2_contracts.validate_v2_contracts()["contract_version"], "v2.0")
        self.assertEqual(v3_contracts.validate_v3_contracts()["contract_version"], "v3.0")
        self.assertEqual(v4_contracts.validate_v4_contracts()["contract_version"], "v4.0")
        with self.assertRaises(Invalid):
            research.safe_text("建议买入", "claim")

    # 6. Dedicated adversarial regression suite covering ALL Codex R1 P0-01..P0-07, P1-01..P1-15 & P2-1..P2-2
    def test_codex_r1_adversarial_regressions_all_p0_p1_p2(self):
        cal = build_builtin_v3_calendar()

        # P0-01: Backfill in rolling history propagates to replay_tag/eligible=False & suppresses formal settlement;
        #        formal run strictly forbids non-formal input_record_kind.
        v3_m = self.v3_dir / "v3_market.sqlite3"
        with V3MarketStore(v3_m) as ms:
            _ingest_market_day(
                ms,
                trade_date="2026-12-22",
                received_at="2026-12-26T15:00:00Z",
                run_id="bf-1222",
                origin_kind="historical_backfill",
                bench_pct="0.00",
                default_sector_pct="0.00",
            )
            _ingest_market_day(
                ms,
                trade_date="2026-12-23",
                received_at="2026-12-23T08:00:00Z",
                run_id="live-1223",
                origin_kind="live_capture",
                bench_pct="0.00",
                default_sector_pct="0.00",
                sector_overrides={"SW_ELECTRONICS": {"pct_change": "3.00", "turnover_cny": "30000000000"}},
            )
        with self.assertRaises(Invalid):
            v4_daily.replay_v4_day(
                trade_date="2026-12-23",
                as_of_utc="2026-12-23T09:00:00Z",
                v4_data_dir=self.v4_dir,
                v3_data_dir=self.v3_dir,
                record_kind="formal",
                input_record_kind="drill",
                persist=False,
            )
        # P2-2: persist=False on empty v4_dir must NOT create research.sqlite3 or WAL files
        ro_dir = self.root / "v4_ro_never_created"
        res_bf_prop = v4_daily.replay_v4_day(
            trade_date="2026-12-23",
            as_of_utc="2026-12-23T09:00:00Z",
            v4_data_dir=ro_dir,
            v3_data_dir=self.v3_dir,
            record_kind="formal",
            input_record_kind="formal",
            allow_backfill_replay=True,
            persist=False,
        )
        self.assertEqual(res_bf_prop["replay_tag"], "backfill_assisted_replay")
        self.assertFalse(res_bf_prop["eligible_for_forward_stats"])
        self.assertFalse(ro_dir.exists())

        # P0-03 & P0-04: Unknown-license events stripped before persistence; missing market domain license denied;
        #                filtered future Tier A evidence MUST NOT leak title or tier_a_official onto surviving Tier B!
        v3_ev = self.v3_dir / "v3_events.sqlite3"
        with V3EventStore(v3_ev) as es:
            es.ingest_normalized_events(
                [
                    _make_event_candidate(
                        source_id="cninfo_disclosure",
                        source_tier="tier_a_official",
                        source_license="unknown_forbidden_license",
                        locator="https://www.cninfo.com.cn/mock/unlic",
                        title="[688001 某公司] 关于签署重大半导体采购合同的公告",
                        summary="未知许可不应落盘",
                        published_at="2026-12-23T06:00:00Z",
                        received_at="2026-12-23T07:00:00Z",
                        run_id="unlic-1",
                        event_date="2026-12-25",
                        impact_sectors=["SW_ELECTRONICS"],
                    ),
                    _make_event_candidate(
                        source_id="sina_7x24_finance",
                        source_tier="tier_b_fast_news",
                        source_license="sina_finance_public_feed",
                        locator="https://finance.sina.com.cn/mock/mix1",
                        title="快讯：某半导体厂扩产进展跟踪",
                        summary="快讯转述",
                        published_at="2026-12-23T06:00:00Z",
                        received_at="2026-12-23T06:10:00Z",
                        run_id="mix-1",
                        event_date="2026-12-25",
                        subject="某晶圆厂",
                        action="扩产",
                        object_name="晶圆产线",
                        report_period="2026Q4",
                        impact_sectors=["SW_ELECTRONICS"],
                    ),
                    _make_event_candidate(
                        source_id="cninfo_disclosure",
                        source_tier="tier_a_official",
                        source_license="cninfo_public_disclosure",
                        locator="https://www.cninfo.com.cn/mock/mix2",
                        title="官方公告：某晶圆厂正式确认重大扩产项目",
                        summary="官方确认",
                        published_at="2026-12-23T06:20:00Z",
                        received_at="2026-12-23T06:25:00Z",
                        run_id="mix-2",
                        event_date="2026-12-25",
                        subject="某晶圆厂",
                        action="扩产",
                        object_name="晶圆产线",
                        report_period="2026Q4",
                        impact_sectors=["SW_ELECTRONICS"],
                    ),
                ],
                record_kind="formal",
            )
            # Push the Tier A evidence's published_at_utc AFTER cutoff 09:00Z while received_at_utc <= cutoff
            es.db.execute(
                "UPDATE v3_event_evidence SET published_at = ?, published_at_utc = ? WHERE locator = ?",
                (
                    "2026-12-23T12:00:00Z",
                    "2026-12-23T12:00:00.000000Z",
                    "https://www.cninfo.com.cn/mock/mix2",
                ),
            )
            es.db.commit()

        perm_dir = self.root / "v4_perm_test"
        res_perm = v4_daily.replay_v4_day(
            trade_date="2026-12-23",
            as_of_utc="2026-12-23T09:00:00Z",
            v4_data_dir=perm_dir,
            v3_data_dir=self.v3_dir,
            record_kind="replay",
            allow_backfill_replay=True,
            persist=True,
        )
        # Unknown license event MUST be dropped completely (never in snapshot/candidates/claims!)
        snap_stored = res_perm["snapshot"]
        all_titles = [c["title"] for c in snap_stored["events_analysis"]["all_candidates"]]
        self.assertFalse(any("未知许可" in t or "688001" in t for t in all_titles))
        self.assertEqual(res_perm["permission_filter_stats"]["permission_denied_events_dropped"], 1)
        # Mixed Tier B + future Tier A must rebuild strictly from surviving Tier B (tier_b_fast_news, C=1, NOT in radar!)
        self.assertEqual(len(snap_stored["events_analysis"]["all_candidates"]), 1)
        surviving = snap_stored["events_analysis"]["all_candidates"][0]
        self.assertEqual(surviving["source_tier"], "tier_b_fast_news")
        self.assertNotIn("官方公告", surviving["title"])
        self.assertEqual(surviving["scores_6d"]["C"], 1)
        self.assertEqual(surviving["decision"], "unverified_queue")

        # Market snapshot with one missing domain license MUST be denied (P0-03)
        with self.assertRaises(Invalid):
            v4_snapshot.assert_market_snapshots_permitted(
                [
                    {
                        "domains": {
                            "core_daily": {"source_license": "public_official"},
                            "flow": {"source_license": ""},
                        }
                    }
                ],
                purpose="local_storage",
            )
        # Market domain with explicit future published_at_utc MUST raise time-travel error (P0-04)
        with self.assertRaises(Invalid):
            v4_snapshot.build_evidence_registry(
                market_snapshot={
                    "trade_date": "2026-12-23",
                    "core_batch_id": "b1",
                    "replay_tag": "point_in_time",
                    "domains": {
                        "core_daily": {
                            "source_id": "s1",
                            "source_license": "public_official",
                            "published_at_utc": "2026-12-24T08:00:00Z",
                            "received_at_utc": "2026-12-23T08:00:00Z",
                        }
                    },
                },
                events=[],
                as_of_utc="2026-12-23T09:00:00Z",
            )

        # P0-06 & P1-15: Future watchlist items invisible to earlier PIT replay; prior_snapshot bounded by as_of_utc <= cutoff;
        #                sector states read from SAME prior snapshot_id (saving older cutoff later never corrupts states!)
        with v4_ledger.V4ResearchLedger(perm_dir) as ledger:
            ledger.add_tracked_event(
                theme_id="semiconductor",
                title="晶圆产线扩产",
                reason="12-26才新增的关注",
                key_variables="晶圆厂,扩产",
                next_verification_node="2027Q1",
                created_at_utc="2026-12-26T08:00:00Z",
            )
            self.assertEqual(len(ledger.list_tracked_events_as_of("2026-12-23T09:00:00Z")), 0)
            self.assertEqual(len(ledger.list_tracked_events_as_of("2026-12-26T09:00:00Z")), 1)

            # Save a snapshot for 2026-12-22 with future as_of_utc=2026-12-30; query at 2026-12-24 MUST NOT pick it
            fut_snap = v4_snapshot.build_research_snapshot(
                trade_date="2026-12-22",
                as_of_utc="2026-12-30T09:00:00Z",
                record_kind="replay",
                market_snapshot=None,
                market_analysis={"market_evidence_ref": "mkt:2026-12-22:x", "sectors": [], "anomalies": [], "market_state_3d": {}},
                events_analysis={"all_candidates": [], "selected_radar": [], "total_evaluated_candidates": 0},
                judgment_settlements=[],
                tracked_changes=[],
                scenarios=[],
                claims=[],
                evidence_registry={},
            )
            ledger.save_snapshot(fut_snap)
            self.assertIsNone(ledger.load_latest_snapshot_before("2026-12-23", "2026-12-23T09:00:00Z", record_kind="replay"))

            # P1-04: Modifying snapshot payload while keeping old digest/id MUST be rejected by save_snapshot!
            tampered_body = json.loads(json.dumps(snap_stored))
            tampered_body["claims"][0]["statement"] = "正文被静默篡改"
            with self.assertRaises(Invalid):
                ledger.save_snapshot(tampered_body)

        # P0-07, P1-01, P1-02, P1-03, P1-09, P2-1: Judgment creation PIT, fundamental evidence check, event conflict/future date,
        # overdue deadline, exact Decimal threshold (1.999957 < 2.0), atomic commit & M3 timestamp monotonicity
        j_dir = self.root / "v4_judg_adv"
        with v4_ledger.V4ResearchLedger(j_dir) as ledger:
            j_sec = ledger.register_judgment(
                record_kind="formal",
                trade_date="2026-12-22",
                created_at_utc="2026-12-22T08:30:00Z",
                judgment_type="sector_performance",
                subject_id="SW_ELECTRONICS",
                statement="R5>=2临界值测试",
                evidence_refs=["mkt:2026-12-22:b1"],
                counter_evidence="反方",
                direction_hypothesis="走强",
                watch_indicators=["R5"],
                realization_condition="R5>=2.0",
                invalidation_condition="R5<=-1.0",
                verification_deadline="2026-12-24",
                settlement_rule={
                    "sector_code": "SW_ELECTRONICS",
                    "metric": "r5_pct",
                    "realize_op": ">=",
                    "realize_threshold": "2.0",
                },
            )
            # P0-07: Cannot settle BEFORE created_at_utc (08:00Z < 08:30Z)
            early = ledger.evaluate_due_judgments(
                trade_date="2026-12-22",
                as_of_utc="2026-12-22T08:00:00Z",
                market_analysis={"sectors": [{"sector_code": "SW_ELECTRONICS", "r5_pct": "3.0000", "r5_pct_exact": "3.0"}]},
                events_analysis={"all_candidates": []},
                record_kind="formal",
            )
            self.assertEqual(early, [])

            # P1-09: Exact Decimal 1.9999570304 (< 2.0) whose display string rounds to "2.0000" MUST NOT settle realized!
            near_miss = ledger.evaluate_due_judgments(
                trade_date="2026-12-23",
                as_of_utc="2026-12-23T08:00:00Z",
                market_analysis={
                    "market_evidence_ref": "mkt:2026-12-23:b",
                    "sectors": [{"sector_code": "SW_ELECTRONICS", "r5_pct": "2.0000", "r5_pct_exact": "1.9999570304"}],
                },
                events_analysis={"all_candidates": []},
                record_kind="formal",
            )
            self.assertEqual(near_miss, [])

            # P1-02: Skipping deadline 12-24 and running on 12-25 with R5=2.5 MUST expire (NEVER realize from overdue data!)
            overdue = ledger.evaluate_due_judgments(
                trade_date="2026-12-25",
                as_of_utc="2026-12-25T08:00:00Z",
                market_analysis={
                    "market_evidence_ref": "mkt:2026-12-25:b",
                    "sectors": [{"sector_code": "SW_ELECTRONICS", "r5_pct": "2.5000", "r5_pct_exact": "2.5"}],
                },
                events_analysis={"all_candidates": []},
                record_kind="formal",
            )
            self.assertEqual(len(overdue), 1)
            self.assertEqual(overdue[0]["new_status"], "expired_insufficient_evidence")

            # P0-07: Future / evidenceless fundamental fact MUST NOT realize fundamental judgment
            j_fund = ledger.register_judgment(
                record_kind="formal",
                trade_date="2026-12-22",
                created_at_utc="2026-12-22T08:35:00Z",
                judgment_type="fundamental_realization",
                subject_id="SW_POWER_EQUIP",
                statement="订单兑现",
                evidence_refs=["ev:1"],
                counter_evidence="反方",
                direction_hypothesis="兑现",
                watch_indicators=["订单"],
                realization_condition="官方披露",
                invalidation_condition="取消",
                verification_deadline="2026-12-25",
                settlement_rule={"fact_key": "orders_q4"},
            )
            bad_fund = ledger.evaluate_due_judgments(
                trade_date="2026-12-23",
                as_of_utc="2026-12-23T08:00:00Z",
                market_analysis={"sectors": []},
                events_analysis={"all_candidates": []},
                verified_fundamental_facts={
                    "orders_q4": {"outcome": "realized", "published_at_utc": "2026-12-31T00:00:00Z", "received_at_utc": "2026-12-31T00:00:00Z"}
                },
                record_kind="formal",
            )
            self.assertEqual([x for x in bad_fund if x["judgment_id"] == j_fund["judgment_id"]], [])

            # P1-01: Event conflict_policy=invalidate honored & future actual_event_date confirmed CANNOT realize or enter radar
            j_ev = ledger.register_judgment(
                record_kind="formal",
                trade_date="2026-12-22",
                created_at_utc="2026-12-22T08:40:00Z",
                judgment_type="event_realization",
                subject_id="ev_conf",
                statement="政策落地",
                evidence_refs=["ev:1"],
                counter_evidence="反方",
                direction_hypothesis="落地",
                watch_indicators=["官方文件"],
                realization_condition="官方确认",
                invalidation_condition="证据冲突或取消",
                verification_deadline="2026-12-25",
                settlement_rule={"event_id": "ev_conf", "conflict_policy": "invalidate"},
            )
            ev_conflict_eval = v4_events.evaluate_events_6d_and_radar(
                events=[
                    {
                        "event_id": "ev_conf",
                        "canonical_key": "ev_conf",
                        "title": "工信部产业政策正式发布",
                        "summary": "冲突测试",
                        "source_tier": "tier_a_official",
                        "impact_sectors": ["SW_ELECTRONICS"],
                        "effective_status": "confirmed",
                        "effective_conflict": True,
                        "effective_event_date": "2026-12-23",
                        "actual_event_date": "2026-12-23",
                        "effective_date_precision": "exact_day",
                        "evidence": [
                            {
                                "evidence_id": "e_c1",
                                "source_id": "cninfo_disclosure",
                                "source_tier": "tier_a_official",
                                "source_license": "cninfo_public_disclosure",
                                "published_at_utc": "2026-12-23T06:00:00.000000Z",
                                "received_at_utc": "2026-12-23T06:05:00.000000Z",
                            }
                        ],
                    }
                ],
                trade_date="2026-12-23",
                calendar=cal,
            )
            ev_settled = ledger.evaluate_due_judgments(
                trade_date="2026-12-23",
                as_of_utc="2026-12-23T09:00:00Z",
                market_analysis={"sectors": []},
                events_analysis=ev_conflict_eval,
                record_kind="formal",
            )
            self.assertEqual(next(x for x in ev_settled if x["judgment_id"] == j_ev["judgment_id"])["new_status"], "invalidated")

            # P2-1: M3 correction timestamp monotonicity (child timestamp < parent timestamp MUST fail)
            mc1 = ledger.record_m3_correction(
                record_kind="formal",
                target_kind="judgment",
                root_id=j_sec["judgment_id"],
                supersedes_id=j_sec["judgment_id"],
                created_at_utc="2026-12-23T10:00:00Z",
                error_reason="首次更正",
                affected_objects=[j_sec["judgment_id"]],
                evidence_changes=["ev:1"],
                corrected_summary="首次勘误",
            )
            with self.assertRaises(Invalid):
                ledger.record_m3_correction(
                    record_kind="formal",
                    target_kind="judgment",
                    root_id=j_sec["judgment_id"],
                    supersedes_id=mc1["correction_id"],
                    created_at_utc="2026-12-23T09:00:00Z",  # Earlier than parent 10:00Z!
                    error_reason="时间倒流更正",
                    affected_objects=[j_sec["judgment_id"]],
                    evidence_changes=["ev:2"],
                    corrected_summary="应被拒绝",
                )

        # P1-07: After immediate downgrade (non_strong/strength_weakening), same-name candidate strength_weakening in strong group
        #        MUST NOT restore strong group in 1 day (must re-accumulate 2 consecutive sessions!)
        down_st = {
            "confirmed_group": "non_strong",
            "confirmed_state": "strength_weakening",
            "pending_candidate_state": None,
            "pending_streak": 0,
        }
        next_day = v4_market.evaluate_sector_hysteresis_state(
            prior_state=down_st,
            r1_pct=Decimal("0.0"),
            r5_pct=Decimal("1.4"),
            delta_r5_pct=Decimal("-0.6"),
            z_score=None,
        )
        self.assertEqual(next_day["confirmed_group"], "non_strong")
        self.assertEqual(next_day["pending_streak"], 1)

        # P1-10: Order-independent 4-tuple dedup (later cancelled version always beats earlier upcoming regardless of order)
        ev_old = {
            "event_id": "ev_up",
            "subject": "中微",
            "action": "定增",
            "object_name": "扩产项目",
            "report_period": "2026Q4",
            "revision": 1,
            "effective_status": "upcoming",
            "effective_event_date": "2026-12-25",
            "latest_received_at_utc": "2026-12-22T08:00:00.000000Z",
            "evidence": [{"evidence_id": "e1", "source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "source_license": "cninfo_public_disclosure", "published_at_utc": "2026-12-22T07:00:00.000000Z", "received_at_utc": "2026-12-22T08:00:00.000000Z"}],
        }
        ev_cancel = {
            "event_id": "ev_can",
            "subject": "中微",
            "action": "定增",
            "object_name": "扩产项目",
            "report_period": "2026Q4",
            "revision": 2,
            "effective_status": "cancelled",
            "effective_event_date": "2026-12-25",
            "latest_received_at_utc": "2026-12-23T08:00:00.000000Z",
            "evidence": [{"evidence_id": "e2", "source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "source_license": "cninfo_public_disclosure", "published_at_utc": "2026-12-23T07:00:00.000000Z", "received_at_utc": "2026-12-23T08:00:00.000000Z"}],
        }
        d_fwd, _ = v4_events.deduplicate_v4_events([ev_old, ev_cancel])
        d_rev, _ = v4_events.deduplicate_v4_events([ev_cancel, ev_old])
        self.assertEqual(d_fwd[0]["effective_status"], "cancelled")
        self.assertEqual(d_rev[0]["effective_status"], "cancelled")

        # P1-11 & P1-12: Incomplete date_range (end=None) -> UNCERTAIN_DATE; stale 2025 event NOT in today_catalysts;
        #                "Chair speaks on community reinvestment" MUST NOT match "AI" -> A=0!
        b_missing_end = v4_events.classify_event_time_bucket(
            trade_date="2026-12-23",
            event_date="2026-12-24",
            event_date_end=None,
            date_precision="date_range",
            effective_status="upcoming",
            actual_event_date=None,
            calendar=cal,
        )
        self.assertEqual(b_missing_end["time_bucket"], "UNCERTAIN_DATE")

        ev_chair_and_stale = v4_events.evaluate_events_6d_and_radar(
            events=[
                {
                    "event_id": "ev_chair",
                    "canonical_key": "ev_chair",
                    "title": "Chair speaks on community reinvestment",
                    "summary": "Local bank supervisory remarks",
                    "source_tier": "tier_a_official",
                    "impact_sectors": [],
                    "effective_status": "upcoming",
                    "effective_event_date": "2026-12-24",
                    "effective_date_precision": "exact_day",
                    "evidence": [{"evidence_id": "ec1", "source_id": "fed_press", "source_tier": "tier_a_official", "source_license": "fed_public_official", "published_at_utc": "2026-12-23T06:00:00.000000Z", "received_at_utc": "2026-12-23T06:05:00.000000Z"}],
                },
                {
                    "event_id": "ev_stale_2025",
                    "canonical_key": "ev_stale_2025",
                    "title": "2025年旧产业政策落地",
                    "summary": "旧闻",
                    "source_tier": "tier_a_official",
                    "impact_sectors": ["SW_ELECTRONICS"],
                    "effective_status": "confirmed",
                    "effective_event_date": "2025-12-16",
                    "actual_event_date": "2025-12-16",
                    "effective_date_precision": "exact_day",
                    "evidence": [{"evidence_id": "es1", "source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "source_license": "cninfo_public_disclosure", "published_at_utc": "2025-12-16T06:00:00.000000Z", "received_at_utc": "2025-12-16T06:05:00.000000Z"}],
                },
            ],
            trade_date="2026-12-23",
            calendar=cal,
        )
        chair_row = next(e for e in ev_chair_and_stale["all_candidates"] if e["event_id"] == "ev_chair")
        self.assertEqual(chair_row["scores_6d"]["A"], 0)
        self.assertEqual(chair_row["decision"], "source_index_only")
        self.assertEqual(ev_chair_and_stale["today_catalysts"], [])

        # P1-14: Unchanged revision=2 event across consecutive days gets N=0 on day 2
        prior_ev = {
            "event_id": "ev_r2",
            "effective_status": "upcoming",
            "effective_event_date": "2026-12-25",
            "revision": 2,
            "evidence_refs": ["ev:r2_1"],
        }
        unchanged = v4_events.score_event_6d(
            {
                "event_id": "ev_r2",
                "title": "[688012 中微] 关于签署重大半导体采购合同的公告",
                "summary": "无变化",
                "source_tier": "tier_a_official",
                "impact_sectors": ["SW_ELECTRONICS"],
                "effective_status": "upcoming",
                "effective_event_date": "2026-12-25",
                "effective_date_precision": "exact_day",
                "revision": 2,
                "evidence": [{"evidence_id": "r2_1", "source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "source_license": "cninfo_public_disclosure", "published_at_utc": "2026-12-22T06:00:00.000000Z", "received_at_utc": "2026-12-22T06:05:00.000000Z"}],
            },
            trade_date="2026-12-23",
            prior_events_by_id={"ev_r2": prior_ev},
            calendar=cal,
        )
        self.assertEqual(unchanged["scores_6d"]["N"], 0)
        self.assertFalse(unchanged["changed_since_prior"])

        # P1-03: Idempotent retry returns identical frozen snapshot & settlements; failed build writes zero settlements
        idem_dir = self.root / "v4_idem_test"
        with v4_ledger.V4ResearchLedger(idem_dir) as ledger:
            ledger.register_judgment(
                record_kind="replay",
                trade_date="2026-12-23",
                created_at_utc="2026-12-23T08:00:00Z",
                judgment_type="sector_performance",
                subject_id="SW_ELECTRONICS",
                statement="R1>=2测试",
                evidence_refs=["mkt:2026-12-23:x"],
                counter_evidence="反方",
                direction_hypothesis="走强",
                watch_indicators=["R1"],
                realization_condition="R1>=2.0",
                invalidation_condition="R1<=-2.0",
                verification_deadline="2026-12-25",
                settlement_rule={"sector_code": "SW_ELECTRONICS", "metric": "r1_pct", "realize_op": ">=", "realize_threshold": "2.0"},
            )
        # First force an error during build_evidence_registry -> judgment MUST stay pending and snapshot count MUST be 0!
        with patch.object(v4_daily, "build_evidence_registry", side_effect=Invalid("injected_failure")):
            with self.assertRaises(Invalid):
                v4_daily.replay_v4_day(
                    trade_date="2026-12-23",
                    as_of_utc="2026-12-23T09:00:00Z",
                    v4_data_dir=idem_dir,
                    v3_data_dir=self.v3_dir,
                    record_kind="replay",
                    allow_backfill_replay=True,
                    persist=True,
                )
        with v4_ledger.V4ResearchLedger.open_readonly(idem_dir) as ledger:
            self.assertEqual(ledger.list_judgments(record_kind="replay")[0]["status"], "pending")
            self.assertIsNone(ledger.get_snapshot_by_date_and_cutoff("2026-12-23", "2026-12-23T09:00:00Z", record_kind="replay"))

        # Now succeed once, then retry with identical params -> MUST be idempotent!
        run_a = v4_daily.replay_v4_day(
            trade_date="2026-12-23",
            as_of_utc="2026-12-23T09:00:00Z",
            v4_data_dir=idem_dir,
            v3_data_dir=self.v3_dir,
            record_kind="replay",
            allow_backfill_replay=True,
            persist=True,
        )
        run_b = v4_daily.replay_v4_day(
            trade_date="2026-12-23",
            as_of_utc="2026-12-23T09:00:00Z",
            v4_data_dir=idem_dir,
            v3_data_dir=self.v3_dir,
            record_kind="replay",
            allow_backfill_replay=True,
            persist=True,
        )
        self.assertEqual(run_a["judgment_settlements_count"], 1)
        self.assertTrue(run_b["idempotent_hit"])
        self.assertEqual(run_a["snapshot_id"], run_b["snapshot_id"])
        self.assertEqual(run_a["snapshot_digest"], run_b["snapshot_digest"])
        self.assertEqual(run_b["judgment_settlements_count"], 1)

        # P1-05 & P1-06: SSE_SZSE turnover denominator exactness (121/3127 vs 100/3100 = 19.9552% < 20%),
        #                zero market total stops anomaly, actual missing pct_change stops breadth anomaly, calendar gap stops R5!
        p105_dates = ["2026-12-15", "2026-12-16", "2026-12-17", "2026-12-18", "2026-12-21", "2026-12-22"]
        p105_db = self.root / "v4_p105_mkt.sqlite3"
        with V3MarketStore(p105_db) as ms:
            for idx, d in enumerate(p105_dates):
                is_last = idx == 5
                _ingest_market_day(
                    ms,
                    trade_date=d,
                    received_at=f"{d}T08:00:00Z",
                    run_id=f"p105-{d}",
                    bench_pct="0.50",
                    default_sector_pct="0.50",
                    default_turnover="100",
                    total_turnover_cny="3127" if is_last else "3100",
                    sector_overrides={"SW_ELECTRONICS": {"pct_change": "0.50", "turnover_cny": "121" if is_last else "100"}},
                )
            p105_snaps = [ms.load_market_snapshot_as_of(d, "2026-12-22T09:00:00Z", record_kind="formal") for d in p105_dates]
        p105_res = v4_market.analyze_market_window(snapshots_asc=[s for s in p105_snaps if s is not None], calendar=cal)
        self.assertNotIn("turnover_surge_stalled_return", {a["anomaly_type"] for a in p105_res["anomalies"]})
        # Spoofed valid_sector_count=31 with missing pct_change on 7 sectors MUST NOT trigger breadth contraction
        spoof_last = json.loads(json.dumps(p105_snaps[-1]))
        spoof_last["valid_sector_count"] = 31
        for row in spoof_last["sectors"][:7]:
            row["pct_change"] = None
        spoof_res = v4_market.analyze_market_window(
            snapshots_asc=[s for s in p105_snaps[:-1] if s is not None] + [spoof_last], calendar=cal
        )
        self.assertIsNone(spoof_res["up_sector_count"])
        self.assertNotIn("benchmark_up_breadth_contraction", {a["anomaly_type"] for a in spoof_res["anomalies"]})

        gap_dates = ["2026-12-14", "2026-12-15", "2026-12-16", "2026-12-17", "2026-12-18", "2026-12-22"]  # Missing 12-21!
        gap_db = self.root / "v4_gap_mkt.sqlite3"
        with V3MarketStore(gap_db) as ms:
            for d in gap_dates:
                _ingest_market_day(
                    ms,
                    trade_date=d,
                    received_at=f"{d}T08:00:00Z",
                    run_id=f"g-{d}",
                    bench_pct="0.50",
                    default_sector_pct="0.50",
                    sector_overrides={"SW_ELECTRONICS": {"pct_change": "0.00", "turnover_cny": "60000000000" if d == "2026-12-22" else "30000000000"}},
                )
            gap_snaps = [ms.load_market_snapshot_as_of(d, "2026-12-22T09:00:00Z", record_kind="formal") for d in gap_dates]
        gap_res = v4_market.analyze_market_window(snapshots_asc=[s for s in gap_snaps if s is not None], calendar=cal)
        elec_gap = next(s for s in gap_res["sectors"] if s["sector_code"] == "SW_ELECTRONICS")
        self.assertIsNone(elec_gap["r5_pct"])
        self.assertEqual(gap_res["anomalies"], [])

    # 7. Dedicated adversarial regression suite covering ALL Codex R2 4 P0s, 12 P1s & P2-2 WAL readonly check
    def test_codex_r2_adversarial_regressions_all_p0_p1_p2(self):
        cal = build_builtin_v3_calendar()

        # R2 P0-01: Direct build_research_snapshot with formal + drill market / replay prior / historical_backfill domain
        with self.assertRaises(Invalid):
            v4_snapshot.build_research_snapshot(
                trade_date="2026-12-23",
                as_of_utc="2026-12-23T09:00:00Z",
                record_kind="formal",
                market_snapshot={"record_kind": "drill", "replay_tag": "point_in_time", "eligible_for_forward_stats": True, "domains": {}},
                market_analysis={"market_evidence_ref": "mkt:1", "sectors": [], "anomalies": [], "market_state_3d": {}},
                events_analysis={"all_candidates": [], "selected_radar": [], "total_evaluated_candidates": 0},
                judgment_settlements=[],
                tracked_changes=[],
                scenarios=[],
                claims=[],
                evidence_registry={},
            )
        bf_domain_snap = v4_snapshot.build_research_snapshot(
            trade_date="2026-12-23",
            as_of_utc="2026-12-23T09:00:00Z",
            record_kind="formal",
            market_snapshot={
                "record_kind": "formal",
                "replay_tag": "point_in_time",
                "eligible_for_forward_stats": True,
                "domains": {"core_daily": {"origin_kind": "historical_backfill"}},
            },
            market_analysis={"market_evidence_ref": "mkt:1", "sectors": [], "anomalies": [], "market_state_3d": {}},
            events_analysis={"all_candidates": [], "selected_radar": [], "total_evaluated_candidates": 0},
            judgment_settlements=[],
            tracked_changes=[],
            scenarios=[],
            claims=[],
            evidence_registry={},
        )
        self.assertEqual(bf_domain_snap["replay_tag"], "backfill_assisted_replay")
        self.assertFalse(bf_domain_snap["eligible_for_forward_stats"])

        # R2 P0-01/P0-07/P1-03 + P1-04: commit_snapshot_and_settlements enforces snapshot binding, rejects backfill formal settlements,
        # rejects unhashed extra keys on snapshot, and rejects fundamental settlement citing mkt: or unregistered denied evidence
        r2_dir = self.root / "v4_r2_ledger"
        with v4_ledger.V4ResearchLedger(r2_dir) as ledger:
            j_f = ledger.register_judgment(
                record_kind="formal",
                trade_date="2026-12-23",
                created_at_utc="2026-12-23T09:00:00Z",
                judgment_type="fundamental_realization",
                subject_id="SW_ELECTRONICS",
                statement="财报验证",
                evidence_refs=["ev:1"],
                counter_evidence="反方",
                direction_hypothesis="改善",
                watch_indicators=["营收"],
                realization_condition="官方披露",
                invalidation_condition="证伪",
                verification_deadline="2026-12-25",
                settlement_rule={"fact_key": "rev_q4"},
            )
            # Mismatched out-of-band settlement rejected
            with self.assertRaises(Invalid):
                ledger.commit_snapshot_and_settlements(
                    bf_domain_snap,
                    [{"judgment_id": j_f["judgment_id"], "new_status": "realized", "settled_trade_date": "2026-12-23", "settled_at_utc": "2026-12-23T08:00:00Z", "evidence_refs": ["mkt:x"]}],
                )
            # Extra unhashed key rejected (P1-04)
            extra_snap = dict(bf_domain_snap)
            extra_snap["extra_payload"] = "unhashed"
            with self.assertRaises(Invalid):
                ledger.save_snapshot(extra_snap)
            # Denied / unregistered evidence in verified_fundamental_facts rejected (P0-03/P0-07)
            eval_denied_f = ledger.evaluate_due_judgments(
                trade_date="2026-12-23",
                as_of_utc="2026-12-23T10:00:00Z",
                market_analysis={"sectors": []},
                events_analysis={"all_candidates": []},
                evidence_registry={"mkt:2026-12-23:b": {"permissions": {"local_storage": True}, "published_at_utc": "2026-12-23T08:00:00Z", "received_at_utc": "2026-12-23T08:00:00Z"}},
                verified_fundamental_facts={
                    "rev_q4": {
                        "outcome": "realized",
                        "evidence_refs": ["ev:denied"],
                        "local_storage": False,
                        "published_at_utc": "2026-12-23T09:30:00Z",
                        "received_at_utc": "2026-12-23T09:35:00Z",
                    }
                },
                record_kind="formal",
            )
            self.assertEqual(eval_denied_f, [])

            # P1-01a: Tier B confirmed event (has_tier_a_evidence=False) MUST NOT earn C=2 or realize event_realization judgment
            j_ev_tb = ledger.register_judgment(
                record_kind="formal",
                trade_date="2026-12-23",
                created_at_utc="2026-12-23T08:00:00Z",
                judgment_type="event_realization",
                subject_id="ev_tb_only",
                statement="仅B级确认不应兑现",
                evidence_refs=["ev:1"],
                counter_evidence="反方",
                direction_hypothesis="落地",
                watch_indicators=["一手公告"],
                realization_condition="官方确认",
                invalidation_condition="证伪",
                verification_deadline="2026-12-25",
                settlement_rule={"event_id": "ev_tb_only"},
            )
            tb_scored = v4_events.evaluate_events_6d_and_radar(
                events=[
                    {
                        "event_id": "ev_tb_only",
                        "canonical_key": "ev_tb_only",
                        "title": "快讯称某政策今日落地",
                        "summary": "转述",
                        "source_tier": "tier_b_fast_news",
                        "impact_sectors": ["SW_ELECTRONICS"],
                        "effective_status": "confirmed",
                        "actual_event_date": "2026-12-23",
                        "confirmed_anchor_utc": "2026-12-23T06:00:00.000000Z",
                        "effective_event_date": "2026-12-23",
                        "effective_date_precision": "exact_day",
                        "evidence": [{"evidence_id": "tb1", "source_id": "sina_7x24_finance", "source_tier": "tier_b_fast_news", "source_license": "sina_finance_public_feed", "published_at_utc": "2026-12-23T06:00:00.000000Z", "received_at_utc": "2026-12-23T06:05:00.000000Z"}],
                    }
                ],
                trade_date="2026-12-23",
                calendar=cal,
            )
            self.assertEqual(tb_scored["all_candidates"][0]["scores_6d"]["C"], 1)
            self.assertFalse(tb_scored["all_candidates"][0]["has_tier_a_evidence"])
            tb_settle = ledger.evaluate_due_judgments(
                trade_date="2026-12-23",
                as_of_utc="2026-12-23T10:00:00Z",
                market_analysis={"sectors": []},
                events_analysis=tb_scored,
                record_kind="formal",
            )
            self.assertEqual([x for x in tb_settle if x["judgment_id"] == j_ev_tb["judgment_id"]], [])

            # P1-10: Judgment bound to old ev_up settles invalidated when 4-tuple dedup merges it into later cancelled ev_can
            j_ev_merge = ledger.register_judgment(
                record_kind="formal",
                trade_date="2026-12-22",
                created_at_utc="2026-12-22T08:00:00Z",
                judgment_type="event_realization",
                subject_id="ev_up",
                statement="定增落地",
                evidence_refs=["ev:1"],
                counter_evidence="反方",
                direction_hypothesis="落地",
                watch_indicators=["公告"],
                realization_condition="官方确认",
                invalidation_condition="官方取消",
                verification_deadline="2026-12-25",
                settlement_rule={"event_id": "ev_up"},
            )
            merged_eval = v4_events.evaluate_events_6d_and_radar(
                events=[
                    {
                        "event_id": "ev_up",
                        "subject": "中微",
                        "action": "定增",
                        "object_name": "扩产",
                        "report_period": "2026Q4",
                        "revision": 1,
                        "effective_status": "upcoming",
                        "effective_event_date": "2026-12-25",
                        "effective_date_precision": "exact_day",
                        "latest_received_at_utc": "2026-12-22T08:00:00.000000Z",
                        "evidence": [{"evidence_id": "m1", "source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "source_license": "cninfo_public_disclosure", "published_at_utc": "2026-12-22T07:00:00.000000Z", "received_at_utc": "2026-12-22T08:00:00.000000Z"}],
                    },
                    {
                        "event_id": "ev_can",
                        "subject": "中微",
                        "action": "定增",
                        "object_name": "扩产",
                        "report_period": "2026Q4",
                        "revision": 2,
                        "effective_status": "cancelled",
                        "effective_event_date": "2026-12-25",
                        "effective_date_precision": "exact_day",
                        "latest_received_at_utc": "2026-12-23T08:00:00.000000Z",
                        "evidence": [{"evidence_id": "m2", "source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "source_license": "cninfo_public_disclosure", "published_at_utc": "2026-12-23T07:00:00.000000Z", "received_at_utc": "2026-12-23T08:00:00.000000Z"}],
                    },
                ],
                trade_date="2026-12-23",
                calendar=cal,
            )
            m_settle = ledger.evaluate_due_judgments(
                trade_date="2026-12-23",
                as_of_utc="2026-12-23T10:00:00Z",
                market_analysis={"sectors": []},
                events_analysis=merged_eval,
                record_kind="formal",
            )
            self.assertEqual(next(x for x in m_settle if x["judgment_id"] == j_ev_merge["judgment_id"])["new_status"], "invalidated")

            # P1-09: Exact turnover_share 9999/100000 (displays 0.1000) MUST NOT realize turnover_share >= 0.1!
            j_share = ledger.register_judgment(
                record_kind="formal",
                trade_date="2026-12-23",
                created_at_utc="2026-12-23T08:00:00Z",
                judgment_type="sector_performance",
                subject_id="SW_ELECTRONICS",
                statement="成交占比>=10%",
                evidence_refs=["mkt:2026-12-23:x"],
                counter_evidence="反方",
                direction_hypothesis="放量",
                watch_indicators=["turnover_share"],
                realization_condition="turnover_share >= 0.1",
                invalidation_condition="turnover_share <= 0.05",
                verification_deadline="2026-12-25",
                settlement_rule={"sector_code": "SW_ELECTRONICS", "metric": "turnover_share", "realize_op": ">=", "realize_threshold": "0.1"},
            )
            sh_settle = ledger.evaluate_due_judgments(
                trade_date="2026-12-23",
                as_of_utc="2026-12-23T10:00:00Z",
                market_analysis={
                    "market_evidence_ref": "mkt:2026-12-23:x",
                    "sectors": [{"sector_code": "SW_ELECTRONICS", "turnover_share": "0.1000", "turnover_share_exact": "9999/100000"}],
                },
                events_analysis={"all_candidates": []},
                record_kind="formal",
            )
            self.assertEqual([x for x in sh_settle if x["judgment_id"] == j_share["judgment_id"]], [])

        # R2 P0-04: Filtered future Tier A confirmation MUST NOT leave confirmed/actual_event_date on surviving Tier A schedule!
        rebuilt_ev = v4_snapshot._rebuild_event_from_valid_evidence(
            {
                "event_id": "ev_p04",
                "effective_status": "confirmed",
                "actual_event_date": "2026-12-23",
                "confirmed_anchor_utc": "2026-12-23T07:00:00.000000Z",
                "effective_conflict": True,
            },
            [
                {
                    "evidence_id": "sched_1",
                    "source_id": "cninfo_disclosure",
                    "source_tier": "tier_a_official",
                    "source_license": "cninfo_public_disclosure",
                    "title": "官方排期预告",
                    "summary": "排期",
                    "parsed_event_date": "2026-12-25",
                    "parsed_date_precision": "exact_day",
                    "parsed_direction": "positive",
                    "has_occurrence_cue": False,
                    "is_official_reschedule": False,
                    "published_at_utc": "2026-12-23T07:30:00.000000Z",
                    "received_at_utc": "2026-12-23T08:00:00.000000Z",
                }
            ],
        )
        self.assertEqual(rebuilt_ev["effective_status"], "upcoming")
        self.assertIsNone(rebuilt_ev["actual_event_date"])
        self.assertFalse(rebuilt_ev["effective_conflict"])

        # R2 P1-05a/b & P1-06a: Exact Fraction 100->120/3500 hits >=20% anomaly; SSE_SZSE_BSE does NOT trigger overheated;
        #                       Saturday 2026-12-26 fails calendar trading-day check (R5=None)!
        exact_dates = ["2026-12-15", "2026-12-16", "2026-12-17", "2026-12-18", "2026-12-21", "2026-12-22"]
        ex_db = self.root / "v4_r2_exact_mkt.sqlite3"
        with V3MarketStore(ex_db) as ms:
            for idx, d in enumerate(exact_dates):
                _ingest_market_day(
                    ms,
                    trade_date=d,
                    received_at=f"{d}T08:00:00Z",
                    run_id=f"ex-{d}",
                    bench_pct="0.50",
                    default_sector_pct="0.50",
                    default_turnover="100",
                    total_turnover_cny="3500",
                    sector_overrides={"SW_ELECTRONICS": {"pct_change": "0.50", "turnover_cny": "120" if idx == 5 else "100"}},
                )
            ex_snaps = [ms.load_market_snapshot_as_of(d, "2026-12-22T09:00:00Z", record_kind="formal") for d in exact_dates]
        ex_res = v4_market.analyze_market_window(snapshots_asc=[s for s in ex_snaps if s is not None], calendar=cal)
        self.assertIn("turnover_surge_stalled_return", {a["anomaly_type"] for a in ex_res["anomalies"]})

        # SSE_SZSE_BSE total=10500 MUST NOT produce 3.0000x ratio or overheated flag
        bse_last = json.loads(json.dumps(ex_snaps[-1]))
        bse_last["market_summary"]["market_scope"] = "SSE_SZSE_BSE"
        bse_last["market_summary"]["total_turnover_cny"] = "10500"
        bse_res = v4_market.analyze_market_window(
            snapshots_asc=[s for s in ex_snaps[:-1] if s is not None] + [bse_last], calendar=cal
        )
        self.assertNotIn("overheated", bse_res["market_state_3d"]["extreme_flags"])

        # Saturday 2026-12-26 MUST NOT compute R5!
        sat_snaps = [json.loads(json.dumps(ex_snaps[-1])) for _ in range(6)]
        for snap_i, d_str in zip(sat_snaps, ["2026-12-21", "2026-12-22", "2026-12-23", "2026-12-24", "2026-12-25", "2026-12-26"]):
            snap_i["trade_date"] = d_str
        sat_res = v4_market.analyze_market_window(snapshots_asc=sat_snaps, calendar=cal)
        self.assertIsNone(sat_res["sectors"][0]["r5_pct"])

        # R2 P1-11 & P1-13 & P1-14: Confirmed on 12-22 (planned 12-23) NOT in 12-23 today_catalysts;
        #                            benchmark missing subject/report_period rejected when event has them;
        #                            confirmed with future actual_event_date=12-24 NEVER emits realized Delta!
        ev_r2_checks = v4_events.evaluate_events_6d_and_radar(
            events=[
                {
                    "event_id": "ev_old_conf",
                    "canonical_key": "ev_old_conf",
                    "title": "提前一天确认的公告",
                    "summary": "已确认",
                    "source_tier": "tier_a_official",
                    "impact_sectors": ["SW_ELECTRONICS"],
                    "effective_status": "confirmed",
                    "actual_event_date": "2026-12-22",
                    "effective_event_date": "2026-12-23",
                    "effective_date_precision": "exact_day",
                    "evidence": [{"evidence_id": "oc1", "source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "source_license": "cninfo_public_disclosure", "published_at_utc": "2026-12-22T06:00:00.000000Z", "received_at_utc": "2026-12-22T06:05:00.000000Z"}],
                },
                {
                    "event_id": "ev_bm_subj",
                    "canonical_key": "ev_bm_subj",
                    "subject": "公司A",
                    "report_period": "2026Q4",
                    "title": "[688001 公司A] 关于签署重大半导体采购合同的公告",
                    "summary": "合同",
                    "source_tier": "tier_a_official",
                    "impact_sectors": ["SW_ELECTRONICS"],
                    "effective_status": "upcoming",
                    "effective_event_date": "2026-12-25",
                    "effective_date_precision": "exact_day",
                    "evidence": [{"evidence_id": "bs1", "source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "source_license": "cninfo_public_disclosure", "published_at_utc": "2026-12-23T06:00:00.000000Z", "received_at_utc": "2026-12-23T06:05:00.000000Z"}],
                },
                {
                    "event_id": "ev_fut_conf",
                    "canonical_key": "ev_fut_conf",
                    "title": "矛盾的未来已确认事件",
                    "summary": "测试",
                    "source_tier": "tier_a_official",
                    "impact_sectors": ["SW_ELECTRONICS"],
                    "effective_status": "confirmed",
                    "actual_event_date": "2026-12-24",
                    "effective_event_date": "2026-12-24",
                    "effective_date_precision": "exact_day",
                    "evidence": [{"evidence_id": "fc1", "source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "source_license": "cninfo_public_disclosure", "published_at_utc": "2026-12-23T06:00:00.000000Z", "received_at_utc": "2026-12-23T06:05:00.000000Z"}],
                },
            ],
            trade_date="2026-12-23",
            as_of_utc="2026-12-23T09:00:00Z",
            prior_events_by_id={
                "ev_old_conf": {"event_id": "ev_old_conf", "effective_status": "confirmed", "effective_event_date": "2026-12-23", "revision": 1, "evidence_refs": ["ev:oc1"]},
                "ev_fut_conf": {"event_id": "ev_fut_conf", "effective_status": "upcoming", "effective_event_date": "2026-12-24", "revision": 1, "evidence_refs": ["ev:fc1"]},
            },
            expectation_benchmarks={
                "ev_bm_subj": {
                    "benchmark_type": "verified_consensus",
                    "verified": True,
                    "frozen_at_utc": "2026-12-22T09:00:00Z",
                    "source_ref": "ev:cons1",
                    "material_deviation": True,
                    # Intentionally omitting subject & report_period!
                }
            },
            calendar=cal,
        )
        self.assertEqual(ev_r2_checks["today_catalysts"], [])
        bm_row = next(e for e in ev_r2_checks["all_candidates"] if e["event_id"] == "ev_bm_subj")
        self.assertFalse(bm_row["has_verified_expectation_benchmark"])
        self.assertLess(bm_row["scores_6d"]["N"], 3)
        deltas_fut = v4_snapshot.compute_snapshot_deltas(
            prior_snapshot={
                "events_analysis": {
                    "all_candidates": [
                        {"event_id": "ev_fut_conf", "effective_status": "upcoming", "effective_event_date": "2026-12-24", "revision": 1}
                    ]
                }
            },
            market_analysis={"market_evidence_ref": "mkt:1", "sectors": [], "anomalies": []},
            events_analysis=ev_r2_checks,
            judgment_settlements=[],
            tracked_changes=[],
        )
        fut_d = [d for d in deltas_fut if d["subject_id"] == "ev_fut_conf"]
        self.assertTrue(fut_d and all(d["delta_type"] != "realized" for d in fut_d))

        # R2 P2-2: Existing closed WAL ledger with zero sidecars stays byte-identical with zero new files under persist=False!
        wal_dir = self.root / "v4_wal_ro_check"
        with v4_ledger.V4ResearchLedger(wal_dir) as ledger:
            ledger.db.execute("PRAGMA wal_checkpoint(TRUNCATE);")
        # Remove empty sidecars if closed cleanly, verify none exist, then open_readonly and verify exact directory & bytes
        for ext in ("-wal", "-shm"):
            p_side = Path(str(wal_dir / "research.sqlite3") + ext)
            if p_side.exists():
                p_side.unlink()
        files_before = sorted(p.name for p in wal_dir.iterdir())
        hash_before = _sha256_file(wal_dir / "research.sqlite3")
        with v4_ledger.V4ResearchLedger.open_readonly(wal_dir) as ro_ledger:
            self.assertEqual(ro_ledger.list_judgments(record_kind="formal"), [])
            self.assertEqual(ro_ledger.list_tracked_events_as_of("2026-12-23T09:00:00Z"), [])
        self.assertEqual(sorted(p.name for p in wal_dir.iterdir()), files_before)
        self.assertEqual(_sha256_file(wal_dir / "research.sqlite3"), hash_before)

    # 8. Dedicated adversarial regression suite covering ALL Codex R3 3 P0s, 7 P1s & P2-01 full replay persist=False check
    def test_codex_r3_adversarial_regressions_all_p0_p1_p2(self):
        cal = build_builtin_v3_calendar()
        tax = load_v2_taxonomy()

        # R3-P0-01: Formal build_research_snapshot rejects missing or None record_kind on market_snapshot or prior_snapshot
        for bad_mkt in (
            {"record_kind": None, "replay_tag": "point_in_time", "eligible_for_forward_stats": True, "domains": {}},
            {"replay_tag": "point_in_time", "eligible_for_forward_stats": True, "domains": {}},
        ):
            with self.assertRaises(Invalid):
                v4_snapshot.build_research_snapshot(
                    trade_date="2026-12-23",
                    as_of_utc="2026-12-23T09:00:00Z",
                    record_kind="formal",
                    market_snapshot=bad_mkt,
                    market_analysis={"market_evidence_ref": "mkt:1", "sectors": [], "anomalies": [], "market_state_3d": {}},
                    events_analysis={"all_candidates": [], "selected_radar": [], "total_evaluated_candidates": 0},
                    judgment_settlements=[],
                    tracked_changes=[],
                    scenarios=[],
                    claims=[],
                    evidence_registry={},
                )
        good_mkt = {"record_kind": "formal", "replay_tag": "point_in_time", "eligible_for_forward_stats": True, "domains": {}}
        for bad_prior in (
            {"snapshot_id": "snap_prev", "record_kind": None},
            {"snapshot_id": "snap_prev"},
        ):
            with self.assertRaises(Invalid):
                v4_snapshot.build_research_snapshot(
                    trade_date="2026-12-23",
                    as_of_utc="2026-12-23T09:00:00Z",
                    record_kind="formal",
                    market_snapshot=good_mkt,
                    prior_snapshot=bad_prior,
                    market_analysis={"market_evidence_ref": "mkt:1", "sectors": [], "anomalies": [], "market_state_3d": {}},
                    events_analysis={"all_candidates": [], "selected_radar": [], "total_evaluated_candidates": 0},
                    judgment_settlements=[],
                    tracked_changes=[],
                    scenarios=[],
                    claims=[],
                    evidence_registry={},
                )

        # R3-P0-02, R3-P0-03, R3-P1-01 & R3-P1-02 (commit side):
        r3_dir = self.root / "v4_r3_ledger"
        with v4_ledger.V4ResearchLedger(r3_dir) as ledger:
            j_f = ledger.register_judgment(
                record_kind="formal",
                trade_date="2026-12-23",
                created_at_utc="2026-12-23T09:00:00Z",
                judgment_type="fundamental_realization",
                subject_id="SW_ELECTRONICS",
                statement="订单实证验证",
                evidence_refs=["ev:seed"],
                counter_evidence="反方",
                direction_hypothesis="改善",
                watch_indicators=["营收"],
                realization_condition="官方披露",
                invalidation_condition="证伪",
                verification_deadline="2026-12-25",
                settlement_rule={"fact_key": "orders_r3"},
            )
            # R3-P0-02: Omitting evidence_registry MUST NOT bypass registry/permission check in evaluate or settle!
            omitted_eval = ledger.evaluate_due_judgments(
                trade_date="2026-12-23",
                as_of_utc="2026-12-23T10:00:00Z",
                market_analysis={"sectors": []},
                events_analysis={"all_candidates": []},
                verified_fundamental_facts={
                    "orders_r3": {
                        "outcome": "realized",
                        "evidence_refs": ["ev:missing"],
                        "published_at_utc": "2026-12-23T09:10:00Z",
                        "received_at_utc": "2026-12-23T09:15:00Z",
                    }
                },
                record_kind="formal",
            )
            self.assertEqual(omitted_eval, [])
            omitted_settle = ledger.settle_due_judgments(
                trade_date="2026-12-23",
                as_of_utc="2026-12-23T10:00:00Z",
                market_analysis={"sectors": []},
                events_analysis={"all_candidates": []},
                verified_fundamental_facts={
                    "orders_r3": {
                        "outcome": "realized",
                        "evidence_refs": ["ev:missing"],
                        "published_at_utc": "2026-12-23T09:10:00Z",
                        "received_at_utc": "2026-12-23T09:15:00Z",
                    }
                },
                record_kind="formal",
            )
            self.assertEqual(omitted_settle, [])

            # Helper to build signed snapshot with arbitrary registry / settlement payload for direct commit testing
            def _make_signed_snap(*, ev_reg: Any, settlements: list[dict[str, Any]], events_cands: list[dict[str, Any]] = ()):
                snap = v4_snapshot.build_research_snapshot(
                    trade_date="2026-12-23",
                    as_of_utc="2026-12-23T10:00:00Z",
                    record_kind="formal",
                    market_snapshot=good_mkt,
                    market_analysis={"market_evidence_ref": "mkt:2026-12-23:b1", "sectors": [], "anomalies": [], "market_state_3d": {}},
                    events_analysis={"all_candidates": list(events_cands), "selected_radar": [], "total_evaluated_candidates": len(events_cands)},
                    judgment_settlements=settlements,
                    tracked_changes=[],
                    scenarios=[],
                    claims=[],
                    evidence_registry={},
                )
                snap["evidence_registry"] = ev_reg
                sid, sdig = v4_snapshot.recompute_snapshot_identity(snap)
                snap["snapshot_id"] = sid
                snap["snapshot_digest"] = sdig
                return snap

            base_f_st = {
                "judgment_id": j_f["judgment_id"],
                "judgment_type": "fundamental_realization",
                "subject_id": "SW_ELECTRONICS",
                "statement": j_f["statement"],
                "prior_status": "pending",
                "new_status": "realized",
                "settled_trade_date": "2026-12-23",
                "settled_at_utc": "2026-12-23T09:30:00Z",
                "error_reason": None,
                "evidence_refs": ["ev:f1"],
                "detail": {},
            }
            # R3-P0-03: Future received_at_utc, missing timestamps, and non-mapping evidence_registry ['bad'] MUST ALL fail!
            for bad_reg in (
                {"ev:f1": {"permissions": {"local_storage": True}, "published_at_utc": "2026-12-23T09:10:00Z", "received_at_utc": "2026-12-23T11:00:00Z"}},
                {"ev:f1": {"permissions": {"local_storage": True}}},
                ["bad"],
            ):
                with self.assertRaises(Invalid):
                    ledger.commit_snapshot_and_settlements(_make_signed_snap(ev_reg=bad_reg, settlements=[base_f_st]))

            # R3-P1-01: settled_trade_date before created_trade_date (12-22) or settled_at_utc after snapshot as_of (11:00Z) MUST fail!
            valid_f_reg = {
                "ev:f1": {"permissions": {"local_storage": True}, "published_at_utc": "2026-12-23T09:10:00Z", "received_at_utc": "2026-12-23T09:15:00Z"}
            }
            with self.assertRaises(Invalid):
                ledger.commit_snapshot_and_settlements(
                    _make_signed_snap(ev_reg=valid_f_reg, settlements=[{**base_f_st, "settled_trade_date": "2026-12-22"}])
                )
            with self.assertRaises(Invalid):
                ledger.commit_snapshot_and_settlements(
                    _make_signed_snap(ev_reg=valid_f_reg, settlements=[{**base_f_st, "settled_at_utc": "2026-12-23T11:00:00Z"}])
                )

            # R3-P1-02 (commit side): Direct commit of realized settlement bound to pure Tier B unverified event MUST fail!
            j_tb = ledger.register_judgment(
                record_kind="formal",
                trade_date="2026-12-23",
                created_at_utc="2026-12-23T09:00:00Z",
                judgment_type="event_realization",
                subject_id="ev_pure_tb",
                statement="纯快讯事件不得直接commit兑现",
                evidence_refs=["ev:tb1"],
                counter_evidence="反方",
                direction_hypothesis="兑现",
                watch_indicators=["公告"],
                realization_condition="一手公告",
                invalidation_condition="取消",
                verification_deadline="2026-12-25",
                settlement_rule={"event_id": "ev_pure_tb"},
            )
            tb_scored_ev = v4_events.score_event_6d(
                {
                    "event_id": "ev_pure_tb",
                    "canonical_key": "ev_pure_tb",
                    "title": "快讯称某芯片项目落地",
                    "summary": "纯TierB",
                    "source_tier": "tier_b_fast_news",
                    "impact_sectors": ["SW_ELECTRONICS"],
                    "effective_status": "confirmed",
                    "actual_event_date": "2026-12-23",
                    "effective_date_precision": "exact_day",
                    "evidence": [{"evidence_id": "tb1", "source_id": "sina_7x24_finance", "source_tier": "tier_b_fast_news", "source_license": "sina_finance_public_feed", "published_at_utc": "2026-12-23T09:05:00Z", "received_at_utc": "2026-12-23T09:06:00Z"}],
                },
                trade_date="2026-12-23",
                calendar=cal,
            )
            self.assertEqual(tb_scored_ev["decision"], "unverified_queue")
            self.assertFalse(tb_scored_ev["has_tier_a_confirmation"])
            tb_reg = {"ev:tb1": {"permissions": {"local_storage": True}, "published_at_utc": "2026-12-23T09:05:00Z", "received_at_utc": "2026-12-23T09:06:00Z"}}
            forged_tb_st = {
                "judgment_id": j_tb["judgment_id"],
                "judgment_type": "event_realization",
                "subject_id": "ev_pure_tb",
                "statement": j_tb["statement"],
                "prior_status": "pending",
                "new_status": "realized",
                "settled_trade_date": "2026-12-23",
                "settled_at_utc": "2026-12-23T09:30:00Z",
                "error_reason": None,
                "evidence_refs": ["ev:tb1"],
                "detail": {},
            }
            with self.assertRaises(Invalid):
                ledger.commit_snapshot_and_settlements(
                    _make_signed_snap(ev_reg=tb_reg, settlements=[forged_tb_st], events_cands=[tb_scored_ev])
                )

            # R3-P1-02 (mixed Tier A upcoming + Tier B confirmed) & R3-P1-07 (Tier A rumor unverified_queue):
            j_mixed = ledger.register_judgment(
                record_kind="formal",
                trade_date="2026-12-22",
                created_at_utc="2026-12-22T09:00:00Z",
                judgment_type="event_realization",
                subject_id="ev_mix_a",
                statement="旧排期不可替快讯确认背书",
                evidence_refs=["ev:ma1"],
                counter_evidence="反方",
                direction_hypothesis="兑现",
                watch_indicators=["官方公告"],
                realization_condition="一手确认",
                invalidation_condition="取消",
                verification_deadline="2026-12-25",
                settlement_rule={"event_id": "ev_mix_a"},
            )
            mixed_eval = v4_events.evaluate_events_6d_and_radar(
                events=[
                    {
                        "event_id": "ev_mix_a",
                        "canonical_key": "k_mix_a",
                        "subject": "工信部",
                        "action": "发布",
                        "object_name": "算力标准",
                        "report_period": "2026Q4",
                        "title": "工信部拟于12月23日发布算力标准",
                        "summary": "官方排期",
                        "source_tier": "tier_a_official",
                        "impact_sectors": ["SW_ELECTRONICS"],
                        "effective_status": "upcoming",
                        "effective_event_date": "2026-12-23",
                        "actual_event_date": None,
                        "effective_date_precision": "exact_day",
                        "evidence": [{"evidence_id": "ma1", "source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "source_license": "cninfo_public_disclosure", "has_occurrence_cue": False, "published_at_utc": "2026-12-22T06:00:00Z", "received_at_utc": "2026-12-22T06:05:00Z"}],
                    },
                    {
                        "event_id": "ev_mix_b",
                        "canonical_key": "k_mix_b",
                        "subject": "工信部",
                        "action": "发布",
                        "object_name": "算力标准",
                        "report_period": "2026Q4",
                        "title": "快讯称算力标准已正式发布",
                        "summary": "快讯声称已发布",
                        "source_tier": "tier_b_fast_news",
                        "impact_sectors": ["SW_ELECTRONICS"],
                        "effective_status": "confirmed",
                        "effective_event_date": "2026-12-23",
                        "actual_event_date": "2026-12-23",
                        "effective_date_precision": "exact_day",
                        "evidence": [{"evidence_id": "mb1", "source_id": "sina_7x24_finance", "source_tier": "tier_b_fast_news", "source_license": "sina_finance_public_feed", "has_occurrence_cue": True, "published_at_utc": "2026-12-23T06:00:00Z", "received_at_utc": "2026-12-23T06:05:00Z"}],
                    },
                ],
                trade_date="2026-12-23",
                calendar=cal,
            )
            self.assertEqual(len(mixed_eval["all_candidates"]), 1)
            mix_cand = mixed_eval["all_candidates"][0]
            self.assertFalse(mix_cand["has_tier_a_confirmation"])
            self.assertEqual(mix_cand["scores_6d"]["C"], 1)
            self.assertEqual(mix_cand["decision"], "unverified_queue")
            self.assertEqual(mixed_eval["today_catalysts"], [])
            mix_settle = ledger.evaluate_due_judgments(
                trade_date="2026-12-23",
                as_of_utc="2026-12-23T10:00:00Z",
                market_analysis={"sectors": []},
                events_analysis=mixed_eval,
                record_kind="formal",
            )
            self.assertEqual([s for s in mix_settle if s["judgment_id"] == j_mixed["judgment_id"]], [])

            # R3-P1-07: Tier A rumor event gets C=0, decision=unverified_queue, and MUST NOT realize event judgment!
            j_rumor = ledger.register_judgment(
                record_kind="formal",
                trade_date="2026-12-22",
                created_at_utc="2026-12-22T09:05:00Z",
                judgment_type="event_realization",
                subject_id="ev_pmi_rumor",
                statement="传闻事件不得结算兑现",
                evidence_refs=["ev:pr1"],
                counter_evidence="反方",
                direction_hypothesis="兑现",
                watch_indicators=["官方数据"],
                realization_condition="官方确认",
                invalidation_condition="证伪",
                verification_deadline="2026-12-25",
                settlement_rule={"event_id": "ev_pmi_rumor"},
            )
            rumor_eval = v4_events.evaluate_events_6d_and_radar(
                events=[
                    {
                        "event_id": "ev_pmi_rumor",
                        "canonical_key": "ev_pmi_rumor",
                        "title": "PMI rumor circulated ahead of release",
                        "summary": "rumor test",
                        "source_tier": "tier_a_official",
                        "impact_sectors": ["SW_ELECTRONICS"],
                        "effective_status": "confirmed",
                        "effective_event_date": "2026-12-23",
                        "actual_event_date": "2026-12-23",
                        "effective_date_precision": "exact_day",
                        "evidence": [{"evidence_id": "pr1", "source_id": "bls_macro", "source_tier": "tier_a_official", "source_license": "bls_public_official", "published_at_utc": "2026-12-23T06:00:00Z", "received_at_utc": "2026-12-23T06:05:00Z"}],
                    }
                ],
                trade_date="2026-12-23",
                calendar=cal,
            )
            self.assertEqual(rumor_eval["all_candidates"][0]["scores_6d"]["C"], 0)
            self.assertEqual(rumor_eval["all_candidates"][0]["decision"], "unverified_queue")
            rumor_settle = ledger.evaluate_due_judgments(
                trade_date="2026-12-23",
                as_of_utc="2026-12-23T10:00:00Z",
                market_analysis={"sectors": []},
                events_analysis=rumor_eval,
                record_kind="formal",
            )
            self.assertEqual([s for s in rumor_settle if s["judgment_id"] == j_rumor["judgment_id"]], [])

        # R3-P1-03: Missing / None / empty turnover_status or legacy turnover_scope without market_scope MUST fail closed!
        t_dates = ["2026-12-16", "2026-12-17", "2026-12-18", "2026-12-21", "2026-12-22", "2026-12-23"]
        for bad_ms in (
            {"market_scope": "SSE_SZSE", "total_turnover_cny": "10500"},  # missing turnover_status
            {"market_scope": "SSE_SZSE", "turnover_status": None, "total_turnover_cny": "10500"},
            {"market_scope": "SSE_SZSE", "turnover_status": "", "total_turnover_cny": "10500"},
            {"turnover_scope": "SSE_SZSE", "turnover_status": "obtained", "total_turnover_cny": "10500"},  # missing market_scope
        ):
            snaps_ts = []
            for idx_d, d_str in enumerate(t_dates):
                ms_obj = (
                    {"market_scope": "SSE_SZSE", "turnover_status": "obtained", "total_turnover_cny": "3500"}
                    if idx_d < 5
                    else dict(bad_ms)
                )
                snaps_ts.append(
                    {
                        "trade_date": d_str,
                        "core_batch_id": f"b_{d_str}",
                        "market_summary": ms_obj,
                        "benchmarks": [{"symbol": "000001.SH", "pct_change": "0.5"}],
                        "sectors": [
                            {"sector_code": s.sector_code, "pct_change": "1.0", "turnover_cny": "100", "is_valid_for_coverage": True}
                            for s in tax.sectors
                        ],
                    }
                )
            ts_res = v4_market.analyze_market_window(snapshots_asc=snaps_ts, taxonomy=tax, calendar=cal)
            self.assertNotIn("overheated", ts_res["market_state_3d"]["extreme_flags"])
            liq_dim = next(d for d in ts_res["market_state_3d"]["dimensions_5"] if d["dimension"] == "市场流动性")
            self.assertIn("insufficient_history", liq_dim["direction"])
            self.assertIsNone(ts_res["sectors"][0]["turnover_share"])

        # R3-P1-04: Non-trading day (Saturday 2026-12-26) inserted among 59 valid trading days MUST NOT compute Z60!
        valid_before_1228 = sorted(d for d in cal.trading_days if d < "2026-12-28")[-59:]
        self.assertEqual(len(valid_before_1228), 59)
        z_dates = valid_before_1228 + ["2026-12-26", "2026-12-28"]
        z_snaps = []
        for idx_z, d_str in enumerate(z_dates):
            if d_str == "2026-12-28":
                elec_pct = "-0.4"
            elif d_str == "2026-12-26":
                elec_pct = "0.1"
            else:
                elec_pct = "-0.1" if idx_z % 2 == 0 else "0.1"
            z_snaps.append(
                {
                    "trade_date": d_str,
                    "core_batch_id": f"bz_{d_str}",
                    "market_summary": {"market_scope": "SSE_SZSE", "turnover_status": "obtained", "total_turnover_cny": "3100"},
                    "benchmarks": [{"symbol": "000001.SH", "pct_change": "0.0"}],
                    "sectors": [
                        {
                            "sector_code": s.sector_code,
                            "pct_change": elec_pct if s.sector_code == "SW_ELECTRONICS" else "0.0",
                            "turnover_cny": "100",
                            "is_valid_for_coverage": True,
                        }
                        for s in tax.sectors
                    ],
                }
            )
        z_res = v4_market.analyze_market_window(snapshots_asc=z_snaps, taxonomy=tax, calendar=cal)
        elec_z = next(s for s in z_res["sectors"] if s["sector_code"] == "SW_ELECTRONICS")
        self.assertEqual(elec_z["z_status"], "insufficient_history(59/60)")
        self.assertIsNone(elec_z["z_score_60d"])
        self.assertFalse(elec_z["immediate_downgraded"])
        self.assertFalse(elec_z["triggers_forced_dual_review_numeric"])

        # R3-P1-05: Secondary 4-tuple dedup MUST preserve upstream cross-store merged_event_ids ['x', 'y'] -> ['x', 'y', 'z']!
        dedup_chain = v4_events.evaluate_events_6d_and_radar(
            events=[
                {
                    "event_id": "y",
                    "merged_event_ids": ["x", "y"],
                    "canonical_key": "ck_xy",
                    "subject": "工信部",
                    "action": "发布",
                    "object_name": "机器标准",
                    "report_period": "2026Q4",
                    "title": "工信部机器标准计划",
                    "summary": "计划",
                    "source_tier": "tier_a_official",
                    "impact_sectors": ["SW_MACHINERY"],
                    "effective_status": "upcoming",
                    "effective_event_date": "2026-12-25",
                    "effective_date_precision": "exact_day",
                    "latest_received_at_utc": "2026-12-22T08:00:00Z",
                    "evidence": [{"evidence_id": "exy", "source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "source_license": "cninfo_public_disclosure", "published_at_utc": "2026-12-22T07:00:00Z", "received_at_utc": "2026-12-22T08:00:00Z"}],
                },
                {
                    "event_id": "z",
                    "canonical_key": "ck_z",
                    "subject": "工信部",
                    "action": "发布",
                    "object_name": "机器标准",
                    "report_period": "2026Q4",
                    "title": "工信部机器标准取消发布",
                    "summary": "取消",
                    "source_tier": "tier_a_official",
                    "impact_sectors": ["SW_MACHINERY"],
                    "effective_status": "cancelled",
                    "effective_event_date": "2026-12-25",
                    "effective_date_precision": "exact_day",
                    "latest_received_at_utc": "2026-12-23T08:00:00Z",
                    "evidence": [{"evidence_id": "ez1", "source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "source_license": "cninfo_public_disclosure", "published_at_utc": "2026-12-23T07:00:00Z", "received_at_utc": "2026-12-23T08:00:00Z"}],
                },
            ],
            trade_date="2026-12-23",
            calendar=cal,
        )
        self.assertEqual(dedup_chain["all_candidates"][0]["merged_event_ids"], ["x", "y", "z"])
        with v4_ledger.V4ResearchLedger(self.root / "v4_r3_p1_05") as l5:
            jx = l5.register_judgment(
                record_kind="formal",
                trade_date="2026-12-22",
                created_at_utc="2026-12-22T09:00:00Z",
                judgment_type="event_realization",
                subject_id="x",
                statement="绑定早期跨库ID x",
                evidence_refs=["ev:exy"],
                counter_evidence="反方",
                direction_hypothesis="兑现",
                watch_indicators=["公告"],
                realization_condition="确认",
                invalidation_condition="取消",
                verification_deadline="2026-12-25",
                settlement_rule={"event_id": "x"},
            )
            jy = l5.register_judgment(
                record_kind="formal",
                trade_date="2026-12-22",
                created_at_utc="2026-12-22T09:01:00Z",
                judgment_type="event_realization",
                subject_id="y",
                statement="绑定跨库ID y",
                evidence_refs=["ev:exy"],
                counter_evidence="反方",
                direction_hypothesis="兑现",
                watch_indicators=["公告"],
                realization_condition="确认",
                invalidation_condition="取消",
                verification_deadline="2026-12-25",
                settlement_rule={"event_id": "y"},
            )
            s5 = l5.evaluate_due_judgments(
                trade_date="2026-12-23",
                as_of_utc="2026-12-23T09:00:00Z",
                market_analysis={"sectors": []},
                events_analysis=dedup_chain,
                record_kind="formal",
            )
            by_j5 = {x["judgment_id"]: x["new_status"] for x in s5}
            self.assertEqual(by_j5[jx["judgment_id"]], "invalidated")
            self.assertEqual(by_j5[jy["judgment_id"]], "invalidated")

        # R3-P1-06: (a) Identical-content Tier B reprint does NOT trigger changed_since_prior or today_catalysts;
        # (b) confirmed with actual_event_date=None does NOT enter today_catalysts or emit event/realized!
        day1_tier_a = v4_events.score_event_6d(
            {
                "event_id": "ev_rep",
                "canonical_key": "ev_rep",
                "title": "[688012 中微] 关于签署重大半导体采购合同的公告",
                "summary": "已于12月22日正式签署生效",
                "source_tier": "tier_a_official",
                "impact_sectors": ["SW_ELECTRONICS"],
                "effective_status": "confirmed",
                "effective_event_date": "2026-12-22",
                "actual_event_date": "2026-12-22",
                "effective_date_precision": "exact_day",
                "revision": 1,
                "evidence": [{"evidence_id": "rep_a", "source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "source_license": "cninfo_public_disclosure", "published_at_utc": "2026-12-22T06:00:00Z", "received_at_utc": "2026-12-22T06:05:00Z"}],
            },
            trade_date="2026-12-22",
            calendar=cal,
        )
        day2_reprint_and_no_actual = v4_events.evaluate_events_6d_and_radar(
            events=[
                {
                    "event_id": "ev_rep",
                    "canonical_key": "ev_rep",
                    "title": "[688012 中微] 关于签署重大半导体采购合同的公告",
                    "summary": "已于12月22日正式签署生效",
                    "source_tier": "tier_a_official",
                    "impact_sectors": ["SW_ELECTRONICS"],
                    "effective_status": "confirmed",
                    "effective_event_date": "2026-12-22",
                    "actual_event_date": "2026-12-22",
                    "effective_date_precision": "exact_day",
                    "revision": 1,
                    "evidence": [
                        {"evidence_id": "rep_a", "source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "source_license": "cninfo_public_disclosure", "published_at_utc": "2026-12-22T06:00:00Z", "received_at_utc": "2026-12-22T06:05:00Z"},
                        {"evidence_id": "rep_b", "source_id": "sina_7x24_finance", "source_tier": "tier_b_fast_news", "source_license": "sina_finance_public_feed", "published_at_utc": "2026-12-23T02:00:00Z", "received_at_utc": "2026-12-23T02:01:00Z"},
                    ],
                },
                {
                    "event_id": "ev_no_actual",
                    "canonical_key": "ev_no_actual",
                    "title": "[688012 中微] 关于签署重大半导体订单合同的公告",
                    "summary": "缺少实际发生日期",
                    "source_tier": "tier_a_official",
                    "impact_sectors": ["SW_ELECTRONICS"],
                    "effective_status": "confirmed",
                    "effective_event_date": "2026-12-23",
                    "actual_event_date": None,
                    "effective_date_precision": "exact_day",
                    "revision": 1,
                    "evidence": [{"evidence_id": "na1", "source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "source_license": "cninfo_public_disclosure", "published_at_utc": "2026-12-22T06:00:00Z", "received_at_utc": "2026-12-22T06:05:00Z"}],
                },
            ],
            trade_date="2026-12-23",
            prior_events_by_id={"ev_rep": day1_tier_a},
            calendar=cal,
        )
        rep_row = next(e for e in day2_reprint_and_no_actual["all_candidates"] if e["event_id"] == "ev_rep")
        self.assertFalse(rep_row["changed_since_prior"])
        self.assertEqual(rep_row["scores_6d"]["N"], 0)
        self.assertFalse(rep_row["is_today_material_event"])
        na_row = next(e for e in day2_reprint_and_no_actual["all_candidates"] if e["event_id"] == "ev_no_actual")
        self.assertEqual(na_row["decision"], "unverified_queue")
        self.assertFalse(na_row["is_today_material_event"])
        self.assertEqual(day2_reprint_and_no_actual["today_catalysts"], [])
        na_deltas = v4_snapshot.compute_snapshot_deltas(
            prior_snapshot=None,
            market_analysis={"market_evidence_ref": "mkt:1", "sectors": [], "anomalies": []},
            events_analysis=day2_reprint_and_no_actual,
            judgment_settlements=[],
            tracked_changes=[],
        )
        self.assertTrue(all(not (d["subject_id"] == "ev_no_actual" and d["delta_type"] == "realized") for d in na_deltas))

        # R3-P2-01: Full replay_v4_day(persist=False) on an EXISTING populated V4 directory (closed WAL DBs, zero sidecars)
        # preserves EVERY relative path and EVERY file's SHA-256 byte-identically!
        ro_v3_dir = self.root / "v3_ro_full_p2"
        ro_v4_dir = self.root / "v4_ro_full_p2"
        ro_v3_dir.mkdir(parents=True, exist_ok=True)
        with V3MarketStore(ro_v3_dir / "v3_market.sqlite3", taxonomy=tax) as ms:
            _ingest_market_day(
                ms,
                trade_date="2026-12-23",
                received_at="2026-12-23T08:00:00Z",
                run_id="r3_p2_seed",
                bench_pct="0.50",
                sector_overrides={"SW_ELECTRONICS": {"pct_change": "1.20"}},
                origin_kind="live_capture",
                record_kind="formal",
            )
            ms.db.execute("PRAGMA wal_checkpoint(TRUNCATE);")
        # First persist a real formal snapshot into ro_v4_dir, checkpoint and close cleanly with zero WAL sidecars
        persisted_res = v4_daily.replay_v4_day(
            trade_date="2026-12-23",
            as_of_utc="2026-12-23T09:00:00Z",
            v4_data_dir=ro_v4_dir,
            v3_data_dir=ro_v3_dir,
            record_kind="formal",
            persist=True,
        )
        with v4_ledger.V4ResearchLedger(ro_v4_dir) as l_clean:
            l_clean.db.execute("PRAGMA wal_checkpoint(TRUNCATE);")
        for db_dir in (ro_v4_dir, ro_v3_dir):
            for p_side in list(db_dir.glob("*-wal")) + list(db_dir.glob("*-shm")):
                p_side.unlink()

        def _dir_manifest(root_d: Path) -> dict[str, str]:
            return {
                str(p.relative_to(root_d)).replace("\\", "/"): _sha256_file(p)
                for p in sorted(root_d.rglob("*"))
                if p.is_file()
            }

        v4_manifest_before = _dir_manifest(ro_v4_dir)
        v3_manifest_before = _dir_manifest(ro_v3_dir)
        ro_replay_res = v4_daily.replay_v4_day(
            trade_date="2026-12-23",
            as_of_utc="2026-12-23T09:00:00Z",
            v4_data_dir=ro_v4_dir,
            v3_data_dir=ro_v3_dir,
            record_kind="formal",
            persist=False,
        )
        self.assertFalse(ro_replay_res["idempotent_hit"])
        self.assertEqual(ro_replay_res["snapshot_digest"], persisted_res["snapshot_digest"])
        # Also run persist=False on a new cutoff against existing populated DBs!
        ro_replay_new = v4_daily.replay_v4_day(
            trade_date="2026-12-23",
            as_of_utc="2026-12-23T09:30:00Z",
            v4_data_dir=ro_v4_dir,
            v3_data_dir=ro_v3_dir,
            record_kind="formal",
            persist=False,
        )
        self.assertFalse(ro_replay_new["idempotent_hit"])
        self.assertEqual(_dir_manifest(ro_v4_dir), v4_manifest_before)
        self.assertEqual(_dir_manifest(ro_v3_dir), v3_manifest_before)

    # 9. Dedicated adversarial regression suite covering ALL Codex R4 1 P0 & 4 P1s
    def test_codex_r4_adversarial_regressions_all_p0_p1(self):
        cal = build_builtin_v3_calendar()
        tax = load_v2_taxonomy()
        good_mkt = {"record_kind": "formal", "replay_tag": "point_in_time", "eligible_for_forward_stats": True, "domains": {}}

        # R4-P0-01: Event invalidated/expired & fundamental expired MUST NOT bypass registry/backfill checks!
        r4_dir = self.root / "v4_r4_ledger"
        with v4_ledger.V4ResearchLedger(r4_dir) as ledger:
            j_ev_r = ledger.register_judgment(
                record_kind="replay",
                trade_date="2026-12-23",
                created_at_utc="2026-12-23T09:00:00Z",
                judgment_type="event_realization",
                subject_id="ev_r4_1",
                statement="事件回填拦截",
                evidence_refs=["ev:seed1"],
                counter_evidence="反方",
                direction_hypothesis="测试",
                watch_indicators=["公告"],
                realization_condition="确认",
                invalidation_condition="取消",
                verification_deadline="2026-12-25",
                settlement_rule={"event_id": "ev_r4_1"},
            )
            j_fn_r = ledger.register_judgment(
                record_kind="replay",
                trade_date="2026-12-23",
                created_at_utc="2026-12-23T09:00:00Z",
                judgment_type="fundamental_realization",
                subject_id="SW_ELECTRONICS",
                statement="基本面回填拦截",
                evidence_refs=["ev:seed2"],
                counter_evidence="反方",
                direction_hypothesis="测试",
                watch_indicators=["营收"],
                realization_condition="公告",
                invalidation_condition="证伪",
                verification_deadline="2026-12-25",
                settlement_rule={"fact_key": "rev_r4"},
            )
            j_ev_f = ledger.register_judgment(
                record_kind="formal",
                trade_date="2026-12-23",
                created_at_utc="2026-12-23T09:00:00Z",
                judgment_type="event_realization",
                subject_id="ev_r4_f",
                statement="正式事件缺失证据拦截",
                evidence_refs=["ev:seed3"],
                counter_evidence="反方",
                direction_hypothesis="测试",
                watch_indicators=["公告"],
                realization_condition="确认",
                invalidation_condition="取消",
                verification_deadline="2026-12-25",
                settlement_rule={"event_id": "ev_r4_f"},
            )

            def _make_r4_snap(*, rk: str, ev_reg: dict, settlements: list, events_cands: list = (), replay_tag_bf: bool = False):
                mkt = (
                    {"record_kind": rk, "replay_tag": "backfill_assisted_replay", "eligible_for_forward_stats": False, "domains": {}}
                    if replay_tag_bf
                    else {"record_kind": rk, "replay_tag": "point_in_time", "eligible_for_forward_stats": rk == "formal", "domains": {}}
                )
                snap = v4_snapshot.build_research_snapshot(
                    trade_date="2026-12-23",
                    as_of_utc="2026-12-23T10:00:00Z",
                    record_kind=rk,
                    market_snapshot=mkt,
                    market_analysis={"market_evidence_ref": "mkt:1", "sectors": [], "anomalies": [], "market_state_3d": {}},
                    events_analysis={"all_candidates": list(events_cands), "selected_radar": [], "total_evaluated_candidates": len(events_cands)},
                    judgment_settlements=settlements,
                    tracked_changes=[],
                    scenarios=[],
                    claims=[],
                    evidence_registry={},
                )
                snap["evidence_registry"] = ev_reg
                sid, sdig = v4_snapshot.recompute_snapshot_identity(snap)
                snap["snapshot_id"] = sid
                snap["snapshot_digest"] = sdig
                return snap

            bf_mkt_reg = {
                "mkt:1": {
                    "evidence_kind": "market",
                    "backfill_assisted": True,
                    "has_explicit_published_at": False,
                    "permissions": {"local_storage": True},
                    "published_at_utc": "2026-12-23T11:00:00Z",
                    "received_at_utc": "2026-12-23T11:00:00Z",
                }
            }
            for j_obj, st_name in (
                (j_ev_r, "invalidated"),
                (j_ev_r, "expired_insufficient_evidence"),
                (j_fn_r, "expired_insufficient_evidence"),
            ):
                bad_st = {
                    "judgment_id": j_obj["judgment_id"],
                    "judgment_type": j_obj["judgment_type"],
                    "subject_id": j_obj["subject_id"],
                    "statement": j_obj["statement"],
                    "prior_status": "pending",
                    "new_status": st_name,
                    "settled_trade_date": "2026-12-23",
                    "settled_at_utc": "2026-12-23T09:30:00Z",
                    "error_reason": "test",
                    "evidence_refs": ["mkt:1"],
                    "detail": {},
                }
                with self.assertRaises(Invalid):
                    ledger.commit_snapshot_and_settlements(
                        _make_r4_snap(rk="replay", ev_reg=bf_mkt_reg, settlements=[bad_st], replay_tag_bf=True)
                    )
            # Formal event invalidated citing missing ev:missing with empty registry MUST fail!
            missing_inv_st = {
                "judgment_id": j_ev_f["judgment_id"],
                "judgment_type": "event_realization",
                "subject_id": "ev_r4_f",
                "statement": j_ev_f["statement"],
                "prior_status": "pending",
                "new_status": "invalidated",
                "settled_trade_date": "2026-12-23",
                "settled_at_utc": "2026-12-23T09:30:00Z",
                "error_reason": "cancelled",
                "evidence_refs": ["ev:missing"],
                "detail": {},
            }
            with self.assertRaises(Invalid):
                ledger.commit_snapshot_and_settlements(
                    _make_r4_snap(rk="formal", ev_reg={}, settlements=[missing_inv_st])
                )

            # R4-P1-02: Forged derived fields on Tier B candidate OR merged A+B candidate citing only Tier B reg entry MUST fail!
            forged_tb_cand = {
                "event_id": "ev_r4_f",
                "merged_event_ids": ["ev_r4_f"],
                "canonical_key": "ev_r4_f",
                "effective_status": "confirmed",
                "decision": "today_or_past_event",
                "effective_conflict": False,
                "has_tier_a_evidence": False,
                "has_tier_a_confirmation": True,
                "actual_event_date": "2026-12-23",
                "scores_6d": {"C": 3, "T": "TODAY_OR_PAST", "A": 3, "N": 2, "P": 0, "B": 1},
                "bucket_score": 16,
                "time_bucket": "TODAY_OR_PAST",
            }
            tb_only_reg = {
                "ev:tb_only": {
                    "evidence_kind": "event",
                    "event_id": "ev_r4_f",
                    "source_tier": "tier_b_fast_news",
                    "title": "快讯",
                    "permissions": {"local_storage": True},
                    "published_at_utc": "2026-12-23T09:10:00Z",
                    "received_at_utc": "2026-12-23T09:11:00Z",
                }
            }
            forged_real_st = {
                "judgment_id": j_ev_f["judgment_id"],
                "judgment_type": "event_realization",
                "subject_id": "ev_r4_f",
                "statement": j_ev_f["statement"],
                "prior_status": "pending",
                "new_status": "realized",
                "settled_trade_date": "2026-12-23",
                "settled_at_utc": "2026-12-23T09:30:00Z",
                "error_reason": None,
                "evidence_refs": ["ev:tb_only"],
                "detail": {},
            }
            with self.assertRaises(Invalid):
                ledger.commit_snapshot_and_settlements(
                    _make_r4_snap(rk="formal", ev_reg=tb_only_reg, settlements=[forged_real_st], events_cands=[forged_tb_cand])
                )
            # Even with honest has_tier_a_evidence=True (A+B merged), citing ONLY Tier B ref in registry MUST fail!
            ab_cand = dict(forged_tb_cand, has_tier_a_evidence=True)
            with self.assertRaises(Invalid):
                ledger.commit_snapshot_and_settlements(
                    _make_r4_snap(rk="formal", ev_reg=tb_only_reg, settlements=[forged_real_st], events_cands=[ab_cand])
                )

        # R4-P1-01: Tier A confirms 2026-12-22, later Tier B claims 2026-12-21 -> MUST NOT realize deadline=2026-12-21!
        ev_a_1222 = {
            "event_id": "ev_da",
            "canonical_key": "ck_da",
            "subject": "工信部",
            "action": "发布",
            "object_name": "芯片目录",
            "report_period": "2026Q4",
            "title": "工信部正式发布芯片目录",
            "summary": "官方于12月22日发布",
            "source_tier": "tier_a_official",
            "impact_sectors": ["SW_ELECTRONICS"],
            "effective_status": "confirmed",
            "effective_event_date": "2026-12-22",
            "actual_event_date": "2026-12-22",
            "effective_date_precision": "exact_day",
            "latest_received_at_utc": "2026-12-22T08:00:00Z",
            "evidence": [{"evidence_id": "ea22", "source_id": "cninfo_disclosure", "source_tier": "tier_a_official", "source_license": "cninfo_public_disclosure", "has_occurrence_cue": 1, "published_at_utc": "2026-12-22T07:00:00Z", "received_at_utc": "2026-12-22T08:00:00Z"}],
        }
        ev_b_1221 = {
            "event_id": "ev_db",
            "canonical_key": "ck_db",
            "subject": "工信部",
            "action": "发布",
            "object_name": "芯片目录",
            "report_period": "2026Q4",
            "title": "快讯称芯片目录已于21日发布",
            "summary": "快讯写12月21日",
            "source_tier": "tier_b_fast_news",
            "impact_sectors": ["SW_ELECTRONICS"],
            "effective_status": "confirmed",
            "effective_event_date": "2026-12-21",
            "actual_event_date": "2026-12-21",
            "effective_date_precision": "exact_day",
            "latest_received_at_utc": "2026-12-23T08:00:00Z",
            "evidence": [{"evidence_id": "eb21", "source_id": "sina_7x24_finance", "source_tier": "tier_b_fast_news", "source_license": "sina_finance_public_feed", "has_occurrence_cue": 1, "published_at_utc": "2026-12-23T07:00:00Z", "received_at_utc": "2026-12-23T08:00:00Z"}],
        }
        for pair in ([ev_a_1222, ev_b_1221], [ev_b_1221, ev_a_1222]):
            res_dt = v4_events.evaluate_events_6d_and_radar(events=pair, trade_date="2026-12-23", calendar=cal)
            cand_dt = res_dt["all_candidates"][0]
            self.assertFalse(cand_dt["has_tier_a_confirmation"])
            self.assertEqual(cand_dt["decision"], "unverified_queue")
            self.assertEqual(res_dt["today_catalysts"], [])

        # R4-P1-03: SQLite integer has_occurrence_cue=1 on Tier A official evidence MUST be recognized as Tier A confirmation!
        ev_sqlite_dir = self.root / "v3_r4_sqlite_cue"
        ev_sqlite_dir.mkdir(parents=True, exist_ok=True)
        with V3EventStore(ev_sqlite_dir / "v3_events.sqlite3", taxonomy=tax) as es:
            es.ingest_normalized_events(
                [
                    _make_event_candidate(
                        source_id="cninfo_disclosure",
                        source_tier="tier_a_official",
                        source_license="cninfo_public_disclosure",
                        locator="https://example.invalid/cninfo/r4_cue",
                        title="[688012 中微] 关于签署重大半导体采购合同的公告",
                        summary="已于今日正式签署生效",
                        published_at="2026-12-23T06:00:00Z",
                        received_at="2026-12-23T06:05:00Z",
                        run_id="r4_cue_run",
                        event_date="2026-12-23",
                        impact_sectors=["SW_ELECTRONICS"],
                        has_occurrence_cue=True,
                        record_kind="formal",
                    )
                ]
            )
            loaded_evs = es.load_events_as_of("2026-12-23T09:00:00Z", record_kind="formal")
            self.assertEqual(loaded_evs[0]["evidence"][0]["has_occurrence_cue"], 1)  # SQLite int 1!
            confirmed_copy = dict(loaded_evs[0], effective_status="confirmed", actual_event_date="2026-12-23")
            scored_int1 = v4_events.score_event_6d(confirmed_copy, trade_date="2026-12-23", calendar=cal)
            self.assertTrue(scored_int1["has_tier_a_confirmation"])
            self.assertEqual(scored_int1["scores_6d"]["C"], 3)
            self.assertEqual(scored_int1["decision"], "today_or_past_event")

        # R4-P1-04: Historical backfill market snapshot without explicit published_at MUST persist cleanly in BOTH formal and replay!
        bf_v3_dir = self.root / "v3_r4_bf_persist"
        bf_v4_dir = self.root / "v4_r4_bf_persist"
        bf_v3_dir.mkdir(parents=True, exist_ok=True)
        with V3MarketStore(bf_v3_dir / "v3_market.sqlite3", taxonomy=tax) as ms:
            _ingest_market_day(
                ms,
                trade_date="2026-12-21",
                received_at="2026-12-26T15:00:00Z",
                run_id="r4_bf_seed",
                bench_pct="0.50",
                origin_kind="historical_backfill",
                record_kind="formal",
            )
        for rk_bf in ("replay", "formal"):
            bf_res = v4_daily.replay_v4_day(
                trade_date="2026-12-21",
                as_of_utc="2026-12-21T09:00:00Z",
                v4_data_dir=bf_v4_dir,
                v3_data_dir=bf_v3_dir,
                record_kind=rk_bf,
                input_record_kind="formal",
                allow_backfill_replay=True,
                persist=True,
            )
            self.assertEqual(bf_res["replay_tag"], "backfill_assisted_replay")
            self.assertFalse(bf_res["eligible_for_forward_stats"])
            self.assertEqual(bf_res["persist_result"]["status"], "saved")

        # R5-P0-01, R5-P1-01, R5-P1-02 & R5-P1-03: Aliased market/backfill entry, missing event_id binding,
        # premature expired_insufficient_evidence before deadline, and evidence received after settled_at_utc MUST fail!
        with v4_ledger.V4ResearchLedger(self.root / "v4_r5_ledger") as l5:
            j_fn5 = l5.register_judgment(
                record_kind="formal",
                trade_date="2026-12-23",
                created_at_utc="2026-12-23T09:00:00Z",
                judgment_type="fundamental_realization",
                subject_id="SW_ELECTRONICS",
                statement="R5基本面别名与时点防线",
                evidence_refs=["ev:s1"],
                counter_evidence="反方",
                direction_hypothesis="测试",
                watch_indicators=["营收"],
                realization_condition="公告",
                invalidation_condition="证伪",
                verification_deadline="2026-12-25",
                settlement_rule={"fact_key": "rev_r5"},
            )
            j_ev5 = l5.register_judgment(
                record_kind="formal",
                trade_date="2026-12-23",
                created_at_utc="2026-12-23T09:00:00Z",
                judgment_type="event_realization",
                subject_id="ev_r5_target",
                statement="R5事件绑定与到期防线",
                evidence_refs=["ev:s2"],
                counter_evidence="反方",
                direction_hypothesis="测试",
                watch_indicators=["公告"],
                realization_condition="确认",
                invalidation_condition="取消",
                verification_deadline="2026-12-25",
                settlement_rule={"event_id": "ev_r5_target"},
            )

            def _mk_r5(*, ev_reg: dict, settlements: list, cands: list = ()):
                snap = v4_snapshot.build_research_snapshot(
                    trade_date="2026-12-23",
                    as_of_utc="2026-12-23T10:00:00Z",
                    record_kind="formal",
                    market_snapshot=good_mkt,
                    market_analysis={"market_evidence_ref": "mkt:2026-12-23:b1", "sectors": [], "anomalies": [], "market_state_3d": {}},
                    events_analysis={"all_candidates": list(cands), "selected_radar": [], "total_evaluated_candidates": len(cands)},
                    judgment_settlements=settlements,
                    tracked_changes=[],
                    scenarios=[],
                    claims=[],
                    evidence_registry={},
                )
                snap["evidence_registry"] = ev_reg
                sid, sdig = v4_snapshot.recompute_snapshot_identity(snap)
                snap["snapshot_id"] = sid
                snap["snapshot_digest"] = sdig
                return snap

            # R5-P0-01: ev:alias pointing to market / backfill_assisted registry entry MUST be rejected!
            alias_reg = {
                "ev:alias": {
                    "evidence_ref": "mkt:1",
                    "evidence_kind": "market",
                    "backfill_assisted": True,
                    "has_explicit_published_at": False,
                    "permissions": {"local_storage": True},
                    "published_at_utc": "2026-12-23T09:11:00Z",
                    "received_at_utc": "2026-12-23T09:11:00Z",
                }
            }
            with self.assertRaises(Invalid):
                l5.commit_snapshot_and_settlements(
                    _mk_r5(
                        ev_reg=alias_reg,
                        settlements=[
                            {
                                "judgment_id": j_fn5["judgment_id"],
                                "judgment_type": "fundamental_realization",
                                "subject_id": "SW_ELECTRONICS",
                                "statement": j_fn5["statement"],
                                "prior_status": "pending",
                                "new_status": "realized",
                                "settled_trade_date": "2026-12-23",
                                "settled_at_utc": "2026-12-23T09:30:00Z",
                                "error_reason": None,
                                "evidence_refs": ["ev:alias"],
                                "detail": {},
                            }
                        ],
                    )
                )

            # R5-P1-01: Tier A registry entry missing event_id or event_id=None MUST be rejected!
            ev5_cand = {
                "event_id": "ev_r5_target",
                "merged_event_ids": ["ev_r5_target"],
                "canonical_key": "ev_r5_target",
                "effective_status": "confirmed",
                "decision": "today_or_past_event",
                "effective_conflict": False,
                "has_tier_a_evidence": True,
                "has_tier_a_confirmation": True,
                "actual_event_date": "2026-12-23",
                "scores_6d": {"C": 3, "T": "TODAY_OR_PAST", "A": 3, "N": 2, "P": 0, "B": 1},
                "bucket_score": 16,
                "time_bucket": "TODAY_OR_PAST",
            }
            ev5_real_st = {
                "judgment_id": j_ev5["judgment_id"],
                "judgment_type": "event_realization",
                "subject_id": "ev_r5_target",
                "statement": j_ev5["statement"],
                "prior_status": "pending",
                "new_status": "realized",
                "settled_trade_date": "2026-12-23",
                "settled_at_utc": "2026-12-23T09:30:00Z",
                "error_reason": None,
                "evidence_refs": ["ev:ta_unbound"],
                "detail": {},
            }
            for unbound_meta in (
                {"evidence_kind": "event", "source_tier": "tier_a_official", "title": "官方公告", "permissions": {"local_storage": True}, "published_at_utc": "2026-12-23T09:10:00Z", "received_at_utc": "2026-12-23T09:11:00Z"},
                {"evidence_kind": "event", "event_id": None, "source_tier": "tier_a_official", "title": "官方公告", "permissions": {"local_storage": True}, "published_at_utc": "2026-12-23T09:10:00Z", "received_at_utc": "2026-12-23T09:11:00Z"},
            ):
                with self.assertRaises(Invalid):
                    l5.commit_snapshot_and_settlements(
                        _mk_r5(ev_reg={"ev:ta_unbound": unbound_meta}, settlements=[ev5_real_st], cands=[ev5_cand])
                    )

            # R5-P1-02: Premature expired_insufficient_evidence on 2026-12-23 before deadline 2026-12-25 MUST be rejected!
            premature_exp = {
                "judgment_id": j_ev5["judgment_id"],
                "judgment_type": "event_realization",
                "subject_id": "ev_r5_target",
                "statement": j_ev5["statement"],
                "prior_status": "pending",
                "new_status": "expired_insufficient_evidence",
                "settled_trade_date": "2026-12-23",
                "settled_at_utc": "2026-12-23T09:30:00Z",
                "error_reason": None,
                "evidence_refs": [f"deadline_expired:{j_ev5['judgment_id']}:2026-12-25"],
                "detail": {},
            }
            with self.assertRaises(Invalid):
                l5.commit_snapshot_and_settlements(_mk_r5(ev_reg={}, settlements=[premature_exp]))

            # R5-P1-03: Evidence published/received at 09:44/09:45Z (> settled_at_utc 09:30Z, even though < as_of 10:00Z) MUST be rejected!
            late_meta = {
                "evidence_ref": "ev:ta_unbound",
                "evidence_kind": "event",
                "event_id": "ev_r5_target",
                "source_tier": "tier_a_official",
                "title": "官方公告",
                "permissions": {"local_storage": True},
                "published_at_utc": "2026-12-23T09:44:00Z",
                "received_at_utc": "2026-12-23T09:45:00Z",
            }
            with self.assertRaises(Invalid):
                l5.commit_snapshot_and_settlements(
                    _mk_r5(ev_reg={"ev:ta_unbound": late_meta}, settlements=[ev5_real_st], cands=[ev5_cand])
                )

            # R6 alignment: (a) explicit evidence_ref=None MUST be rejected on commit;
            # (b) evaluate_due_judgments filters out market/backfill event refs before emitting settlements!
            null_ref_meta = {
                "evidence_ref": None,
                "evidence_kind": "event",
                "event_id": "ev_r5_target",
                "source_tier": "tier_a_official",
                "title": "官方公告",
                "permissions": {"local_storage": True},
                "published_at_utc": "2026-12-23T09:10:00Z",
                "received_at_utc": "2026-12-23T09:11:00Z",
            }
            with self.assertRaises(Invalid):
                l5.commit_snapshot_and_settlements(
                    _mk_r5(ev_reg={"ev:ta_unbound": null_ref_meta}, settlements=[ev5_real_st], cands=[ev5_cand])
                )
            ev5_with_refs = dict(ev5_cand, title="官方公告", evidence_refs=["ev:ta_unbound"])
            for bad_ev_reg_entry in (
                {"evidence_kind": "market", "permissions": {"local_storage": True}, "published_at_utc": "2026-12-23T09:10:00Z", "received_at_utc": "2026-12-23T09:11:00Z"},
                {"evidence_kind": "event", "evidence_ref": "mkt:1", "permissions": {"local_storage": True}, "published_at_utc": "2026-12-23T09:10:00Z", "received_at_utc": "2026-12-23T09:11:00Z"},
                {"evidence_kind": "event", "backfill_assisted": True, "permissions": {"local_storage": True}, "published_at_utc": "2026-12-23T09:10:00Z", "received_at_utc": "2026-12-23T09:11:00Z"},
                {"evidence_kind": "event", "replay_tag": "backfill_assisted_replay", "permissions": {"local_storage": True}, "published_at_utc": "2026-12-23T09:10:00Z", "received_at_utc": "2026-12-23T09:11:00Z"},
            ):
                bad_eval = l5.evaluate_due_judgments(
                    trade_date="2026-12-23",
                    as_of_utc="2026-12-23T10:00:00Z",
                    market_analysis={"sectors": []},
                    events_analysis={"all_candidates": [ev5_with_refs]},
                    evidence_registry={"ev:ta_unbound": bad_ev_reg_entry},
                    record_kind="formal",
                )
                self.assertEqual([s for s in bad_eval if s["judgment_id"] == j_ev5["judgment_id"]], [])


if __name__ == "__main__":
    unittest.main()
