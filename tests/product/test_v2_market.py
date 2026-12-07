"""Offline tests for V2 Stage 1 daily market ingest, audit store, and CLI."""

from contextlib import redirect_stdout
import csv
from decimal import Decimal
import io
import json
from pathlib import Path
import tempfile
import unittest

from market_intelligence import research, v2_contracts, v2_market_cli, v2_market_ingest
from market_intelligence.models import Invalid
from market_intelligence.v2_market_store import V2MarketStore

ROOT = Path(__file__).resolve().parents[2]


def _build_json_payload(
    *,
    run_id: str = "run-2026-12-08-a",
    source_id: str = "local_daily_table",
    source_license: str = "personal_local_table",
    requested_date: str = "2026-12-08",
    trade_date: str = "2026-12-08",
    received_at: str = "2026-12-08T08:15:00Z",
    taxonomy_version: str = "a_share_sw_l1_v2026_01",
    sector_count: int = 31,
    market_scope: str = "A_SHARE_ALL",
    total_turnover: str | None = "18500.5",
    total_turnover_unit: str | None = "亿元",
    total_volume: str | None = "1200.25",
    total_volume_unit: str | None = "亿股",
    use_alias_electricity: bool = False,
    first_bench_close: str = "3210.50",
    first_sector_pct: str = "3.25",
    extra_top: dict | None = None,
) -> dict:
    taxonomy = v2_contracts.load_v2_taxonomy()
    benchmarks = [
        {
            "trade_date": trade_date,
            "symbol": "000001.SH",
            "close": first_bench_close,
            "prev_close": "3190.00",
            "pct_change": "0.64",
            "turnover": "7200",
            "turnover_unit": "亿元",
            "volume": "500",
            "volume_unit": "亿股",
        },
        {
            "trade_date": trade_date,
            "symbol": "399001.SZ",
            "close": "10450.20",
            "prev_close": "10380.00",
            "pct_change": "0.68",
            "turnover": None,
            "turnover_unit": None,
            "volume": None,
            "volume_unit": None,
        },
        {
            "trade_date": trade_date,
            "symbol": "399006.SZ",
            "close": "2150.80",
            "prev_close": "2120.00",
            "pct_change": "1.45",
            "turnover": None,
            "turnover_unit": None,
            "volume": None,
            "volume_unit": None,
        },
    ]

    sectors = []
    for idx, entry in enumerate(taxonomy.sectors[:sector_count]):
        label = "电力" if (use_alias_electricity and entry.sector_code == "SW_UTILITIES") else entry.name_zh
        pct = first_sector_pct if idx == 0 else str((Decimal("2.50") - Decimal(idx) * Decimal("0.10")))
        sectors.append(
            {
                "trade_date": trade_date,
                "sector": label,
                "close": str(Decimal("1000") + Decimal(idx)),
                "pct_change": pct,
                "turnover": str(Decimal("200") + Decimal(idx)),
                "turnover_unit": "亿元",
                "volume": str(Decimal("10") + Decimal(idx)),
                "volume_unit": "亿股",
            }
        )

    payload: dict = {
        "run_id": run_id,
        "source_id": source_id,
        "source_license": source_license,
        "requested_date": requested_date,
        "received_at": received_at,
        "taxonomy_version": taxonomy_version,
        "market_summary": {
            "trade_date": trade_date,
            "market_scope": market_scope,
            "turnover": total_turnover,
            "turnover_unit": total_turnover_unit,
            "volume": total_volume,
            "volume_unit": total_volume_unit,
        },
        "benchmarks": benchmarks,
        "sectors": sectors,
    }
    if extra_top:
        payload.update(extra_top)
    return payload


def _payload_to_csv_text(payload: dict) -> str:
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(v2_market_ingest.CSV_COLUMNS)
    ms = payload.get("market_summary")
    if ms is not None:
        writer.writerow([
            "market",
            "ALL",
            ms["trade_date"],
            "",
            "",
            "",
            "" if ms["turnover"] is None else ms["turnover"],
            "" if ms["turnover_unit"] is None else ms["turnover_unit"],
            "" if ms["volume"] is None else ms["volume"],
            "" if ms["volume_unit"] is None else ms["volume_unit"],
            ms["market_scope"],
        ])
    for b in payload["benchmarks"]:
        writer.writerow([
            "benchmark",
            b["symbol"],
            b["trade_date"],
            b["close"],
            "" if b["prev_close"] is None else b["prev_close"],
            b["pct_change"],
            "" if b["turnover"] is None else b["turnover"],
            "" if b["turnover_unit"] is None else b["turnover_unit"],
            "" if b["volume"] is None else b["volume"],
            "" if b["volume_unit"] is None else b["volume_unit"],
            "",
        ])
    for s in payload["sectors"]:
        writer.writerow([
            "sector",
            s["sector"],
            s["trade_date"],
            "" if s["close"] is None else s["close"],
            "",
            "" if s["pct_change"] is None else s["pct_change"],
            "" if s["turnover"] is None else s["turnover"],
            "" if s["turnover_unit"] is None else s["turnover_unit"],
            "" if s["volume"] is None else s["volume"],
            "" if s["volume_unit"] is None else s["volume_unit"],
            "",
        ])
    return buf.getvalue()


class V2MarketTest(unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.temp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self.temp.name).resolve()
        self.db_path = self.tmp_dir / "v2_market.sqlite3"

    def tearDown(self):
        self.temp.cleanup()
        super().tearDown()

    def test_csv_and_json_produce_identical_digest_and_snapshot(self):
        for count in (27, 31):
            with self.subTest(sector_count=count):
                payload = _build_json_payload(
                    run_id=f"run-json-{count}",
                    trade_date=f"2026-12-{10 + count % 10:02d}",
                    requested_date=f"2026-12-{10 + count % 10:02d}",
                    sector_count=count,
                    use_alias_electricity=True,
                )
                csv_text = _payload_to_csv_text(payload)

                batch_json = v2_market_ingest.parse_market_json(json.dumps(payload))
                batch_csv = v2_market_ingest.parse_market_csv(
                    csv_text,
                    run_id=f"run-csv-{count}",
                    source_id=payload["source_id"],
                    source_license=payload["source_license"],
                    requested_date=payload["requested_date"],
                    received_at=payload["received_at"],
                )
                self.assertEqual(batch_json.batch_digest, batch_csv.batch_digest)
                self.assertEqual(batch_json.valid_sector_count, count)
                self.assertEqual(batch_csv.valid_sector_count, count)
                self.assertTrue(batch_json.meets_coverage_floor)

                db_j = self.tmp_dir / f"db_j_{count}.sqlite3"
                db_c = self.tmp_dir / f"db_c_{count}.sqlite3"
                with V2MarketStore(db_j) as sj, V2MarketStore(db_c) as sc:
                    self.assertEqual(sj.ingest_batch(batch_json)["status"], "ACCEPTED")
                    self.assertEqual(sc.ingest_batch(batch_csv)["status"], "ACCEPTED")
                    snap_j = sj.get_daily_snapshot(payload["benchmarks"][0]["trade_date"])
                    snap_c = sc.get_daily_snapshot(payload["benchmarks"][0]["trade_date"])
                    assert snap_j is not None and snap_c is not None
                    self.assertEqual(snap_j["market_summary"], snap_c["market_summary"])
                    self.assertEqual(snap_j["benchmarks"], snap_c["benchmarks"])
                    self.assertEqual(snap_j["sectors"], snap_c["sectors"])
                    self.assertEqual(snap_j["missing_sectors"], snap_c["missing_sectors"])

    def test_coverage_guard_26_rejected_without_overwriting_and_27_accepted(self):
        good29 = v2_market_ingest.parse_market_json(json.dumps(_build_json_payload(run_id="r-29", sector_count=29)))
        bad26 = v2_market_ingest.parse_market_json(json.dumps(_build_json_payload(run_id="r-26", sector_count=26)))
        self.assertTrue(good29.meets_coverage_floor)
        self.assertFalse(bad26.meets_coverage_floor)

        with V2MarketStore(self.db_path) as store_db:
            res_29 = store_db.ingest_batch(good29)
            self.assertEqual(res_29["status"], "ACCEPTED")
            self.assertTrue(res_29["written"])

            res_26 = store_db.ingest_batch(bad26)
            self.assertEqual(res_26["status"], "REJECTED_LOW_COVERAGE")
            self.assertFalse(res_26["written"])
            self.assertEqual(res_26["valid_sector_count"], 26)

            snap = store_db.get_daily_snapshot("2026-12-08")
            assert snap is not None
            self.assertEqual(snap["batch"]["run_id"], "r-29")
            self.assertEqual(snap["batch"]["valid_sector_count"], 29)
            self.assertEqual(len(snap["sectors"]), 29)
            self.assertEqual(len(snap["missing_sectors"]), 2)
            audits = store_db.get_audit_logs("2026-12-08")
            self.assertTrue(any(a["event_type"] == "rejected_low_coverage" for a in audits))

        # 27/31 >= 0.85 succeeds and exposes exact 4 missing sectors with zero fill
        db_27 = self.tmp_dir / "db27.sqlite3"
        good27 = v2_market_ingest.parse_market_json(json.dumps(_build_json_payload(run_id="r-27", sector_count=27)))
        self.assertTrue(good27.meets_coverage_floor)
        with V2MarketStore(db_27) as store_27:
            res_27 = store_27.ingest_batch(good27)
            self.assertEqual(res_27["status"], "ACCEPTED")
            snap27 = store_27.get_daily_snapshot("2026-12-08")
            assert snap27 is not None
            self.assertEqual(len(snap27["sectors"]), 27)
            self.assertEqual(len(snap27["missing_sectors"]), 4)
            present_codes = {s["sector_code"] for s in snap27["sectors"]}
            self.assertTrue(present_codes.isdisjoint(set(snap27["missing_sectors"])))

    def test_unit_conversions_and_strict_volume_turnover_guards(self):
        # Exact Decimal scaling: 亿元 -> CNY, 手 -> SHARES
        p = _build_json_payload(
            run_id="r-units",
            total_turnover="12.3456",
            total_turnover_unit="亿元",
            total_volume="100",
            total_volume_unit="手",
        )
        batch = v2_market_ingest.parse_market_json(json.dumps(p))
        assert batch.market_summary is not None
        self.assertEqual(batch.market_summary.total_turnover_cny, Decimal("1234560000.0000"))
        self.assertEqual(batch.market_summary.total_volume_shares, Decimal("10000"))

        # Null turnover stays MISSING, never zero-filled
        p_null = _build_json_payload(run_id="r-null-turn", total_turnover=None, total_turnover_unit=None)
        b_null = v2_market_ingest.parse_market_json(json.dumps(p_null))
        assert b_null.market_summary is not None
        self.assertIsNone(b_null.market_summary.total_turnover_cny)
        self.assertEqual(b_null.market_summary.turnover_status, "MISSING")

        # Sector with volume only and null turnover stays null and excluded from coverage count
        p_vol_only = _build_json_payload(run_id="r-sec-vol-only", sector_count=27)
        p_vol_only["sectors"][0]["turnover"] = None
        p_vol_only["sectors"][0]["turnover_unit"] = None
        b_vol_only = v2_market_ingest.parse_market_json(json.dumps(p_vol_only))
        self.assertEqual(b_vol_only.valid_sector_count, 26)
        self.assertFalse(b_vol_only.meets_coverage_floor)
        first_sec = next(s for s in b_vol_only.sectors if s.sector_code == "SW_AGRI")
        self.assertIsNone(first_sec.turnover_cny)
        self.assertIsNotNone(first_sec.volume_shares)
        self.assertFalse(first_sec.is_valid_for_coverage)

        # Negative guards
        bad_volume_in_turnover = _build_json_payload(total_turnover="100", total_turnover_unit="手")
        with self.assertRaises(Invalid):
            v2_market_ingest.parse_market_json(json.dumps(bad_volume_in_turnover))

        bad_amount_in_volume = _build_json_payload(total_volume="100", total_volume_unit="万元")
        with self.assertRaises(Invalid):
            v2_market_ingest.parse_market_json(json.dumps(bad_amount_in_volume))

        bad_missing_unit = _build_json_payload(total_turnover="100", total_turnover_unit=None)
        with self.assertRaises(Invalid):
            v2_market_ingest.parse_market_json(json.dumps(bad_missing_unit))

        for bad_scope in ("INDEX_SUM", "BENCHMARKS_ONLY", ""):
            with self.subTest(scope=bad_scope):
                bad_p = _build_json_payload(market_scope=bad_scope)
                with self.assertRaises(Invalid):
                    v2_market_ingest.parse_market_json(json.dumps(bad_p))

    def test_taxonomy_disambiguation_and_cross_version_isolation(self):
        p = _build_json_payload(use_alias_electricity=True)
        batch = v2_market_ingest.parse_market_json(json.dumps(p))
        self.assertIn("SW_UTILITIES", {s.sector_code for s in batch.sectors})

        # Same batch containing both "电力" and "公用事业" collapses to SW_UTILITIES -> duplicate error
        p_dup = _build_json_payload(use_alias_electricity=True)
        p_dup["sectors"][0] = {**p_dup["sectors"][0], "sector": "公用事业"}
        with self.assertRaises(Invalid):
            v2_market_ingest.parse_market_json(json.dumps(p_dup))

        # Unmapped sector rejected
        p_unmapped = _build_json_payload()
        p_unmapped["sectors"][0]["sector"] = "完全虚构板块"
        with self.assertRaises(Invalid):
            v2_market_ingest.parse_market_json(json.dumps(p_unmapped))

        # Forbidden benchmarks KOSPI / SP500 rejected
        for sym in ("KOSPI", "SP500"):
            p_bench = _build_json_payload()
            p_bench["benchmarks"][0]["symbol"] = sym
            with self.assertRaises(Invalid):
                v2_market_ingest.parse_market_json(json.dumps(p_bench))

        # Cross-version taxonomy or explicit backfill flag rejected
        with self.assertRaises(Invalid):
            v2_market_ingest.parse_market_json(json.dumps(_build_json_payload(taxonomy_version="a_share_sw_l1_v2020_01")))
        with self.assertRaises(Invalid):
            v2_market_ingest.parse_market_json(
                json.dumps(_build_json_payload(extra_top={"backfill_with_current_constituents": True}))
            )

        # Duplicate JSON key or NaN constant rejected
        with self.assertRaises(Invalid):
            v2_market_ingest.parse_market_json('{"run_id":"a","run_id":"b"}')
        with self.assertRaises(Invalid):
            v2_market_ingest.parse_market_json('{"run_id":NaN}')

    def test_date_drift_idempotency_revision_and_cross_source_overlap(self):
        # Mixed trade dates in one batch rejected
        p_mixed = _build_json_payload()
        p_mixed["sectors"][0]["trade_date"] = "2026-12-09"
        with self.assertRaises(Invalid):
            v2_market_ingest.parse_market_json(json.dumps(p_mixed))

        with V2MarketStore(self.db_path) as store_db:
            # Date drift: requested 12-09, actual trade_date 12-08 -> stored under 12-08 with audit
            b1 = v2_market_ingest.parse_market_json(
                json.dumps(_build_json_payload(run_id="r-1", requested_date="2026-12-09", trade_date="2026-12-08"))
            )
            r1 = store_db.ingest_batch(b1)
            self.assertEqual(r1["status"], "ACCEPTED")
            self.assertIn("date_drift", r1["audit_events_recorded"])
            self.assertIsNone(store_db.get_daily_snapshot("2026-12-09"))

            # Idempotent re-import with same content & source_id
            b1_dup = v2_market_ingest.parse_market_json(
                json.dumps(_build_json_payload(run_id="r-1-dup", requested_date="2026-12-08", trade_date="2026-12-08"))
            )
            r1_dup = store_db.ingest_batch(b1_dup)
            self.assertEqual(r1_dup["status"], "IDEMPOTENT_SKIP")
            self.assertFalse(r1_dup["written"])

            # Same-source close revision supersedes active batch while preserving prior row
            b1_rev = v2_market_ingest.parse_market_json(
                json.dumps(_build_json_payload(run_id="r-1-rev", first_bench_close="3211.00"))
            )
            r1_rev = store_db.ingest_batch(b1_rev)
            self.assertEqual(r1_rev["status"], "ACCEPTED")
            self.assertEqual(r1_rev["supersedes_batch_id"], r1["batch_id"])
            self.assertIn("close_revision_drift", r1_rev["audit_events_recorded"])

            old_cnt = store_db.db.execute(
                "SELECT COUNT(*) FROM v2_sector_daily WHERE batch_id = ?",
                (r1["batch_id"],),
            ).fetchone()[0]
            self.assertEqual(old_cnt, 31)

            # Second source overlap: stays inactive by default, audits diff
            b2 = v2_market_ingest.parse_market_json(
                json.dumps(
                    _build_json_payload(
                        run_id="r-src2",
                        source_id="candidate_source_b",
                        first_sector_pct="4.10",
                    )
                )
            )
            r2 = store_db.ingest_batch(b2, promote_active=False)
            self.assertEqual(r2["status"], "ACCEPTED")
            self.assertFalse(r2["is_active"])
            self.assertIn("cross_source_overlap_diff", r2["audit_events_recorded"])
            active_now = store_db.get_daily_snapshot("2026-12-08")
            assert active_now is not None
            self.assertEqual(active_now["batch"]["source_id"], "local_daily_table")

            # Explicit promotion switches active source
            b3 = v2_market_ingest.parse_market_json(
                json.dumps(
                    _build_json_payload(
                        run_id="r-src3",
                        source_id="candidate_source_c",
                        first_sector_pct="4.20",
                    )
                )
            )
            r3 = store_db.ingest_batch(b3, promote_active=True)
            self.assertTrue(r3["is_active"])
            self.assertEqual(r3["supersedes_batch_id"], r1_rev["batch_id"])
            active_after = store_db.get_daily_snapshot("2026-12-08")
            assert active_after is not None
            self.assertEqual(active_after["batch"]["source_id"], "candidate_source_c")

    def test_cli_series_queries_checkout_guard_and_v1_isolation(self):
        # Store inside Git checkout must be rejected
        with self.assertRaises(Invalid):
            V2MarketStore(ROOT / "inside_checkout.sqlite3")

        csv_27 = self.tmp_dir / "day1.csv"
        p1 = _build_json_payload(run_id="r-d1", trade_date="2026-12-08", requested_date="2026-12-08", sector_count=27)
        csv_27.write_text(_payload_to_csv_text(p1), encoding="utf-8", newline="\n")

        json_26 = self.tmp_dir / "day1_bad.json"
        p_bad = _build_json_payload(run_id="r-d1-bad", trade_date="2026-12-08", requested_date="2026-12-08", sector_count=26)
        json_26.write_text(json.dumps(p_bad), encoding="utf-8", newline="\n")

        json_d2 = self.tmp_dir / "day2.json"
        p2 = _build_json_payload(run_id="r-d2", trade_date="2026-12-09", requested_date="2026-12-09", sector_count=31, first_bench_close="3225.00")
        json_d2.write_text(json.dumps(p2), encoding="utf-8", newline="\n")

        buf = io.StringIO()
        with redirect_stdout(buf):
            rc1 = v2_market_cli.main([
                "import",
                "--db", str(self.db_path),
                "--input", str(csv_27),
                "--run-id", "cli-r1",
                "--source-id", "local_csv",
                "--source-license", "personal_local_table",
                "--requested-date", "2026-12-08",
                "--received-at", "2026-12-08T08:30:00Z",
            ])
        self.assertEqual(rc1, 0)

        buf = io.StringIO()
        with redirect_stdout(buf):
            rc_bad = v2_market_cli.main(["import", "--db", str(self.db_path), "--input", str(json_26)])
        self.assertEqual(rc_bad, 2)

        buf = io.StringIO()
        with redirect_stdout(buf):
            rc2 = v2_market_cli.main(["import", "--db", str(self.db_path), "--input", str(json_d2)])
        self.assertEqual(rc2, 0)

        # CLI show text & JSON
        txt_buf = io.StringIO()
        with redirect_stdout(txt_buf):
            rc_show = v2_market_cli.main(["show", "--db", str(self.db_path), "--date", "2026-12-08"])
        self.assertEqual(rc_show, 0)
        self.assertIn("有效 27/31", txt_buf.getvalue())
        self.assertIn("缺失或无效板块", txt_buf.getvalue())

        json_buf = io.StringIO()
        with redirect_stdout(json_buf):
            rc_show_json = v2_market_cli.main(["show", "--db", str(self.db_path), "--date", "2026-12-09", "--json"])
        self.assertEqual(rc_show_json, 0)
        parsed = json.loads(json_buf.getvalue())
        self.assertEqual(parsed["batch"]["trade_date"], "2026-12-09")
        self.assertEqual(parsed["batch"]["valid_sector_count"], 31)

        missing_buf = io.StringIO()
        with redirect_stdout(missing_buf):
            rc_missing = v2_market_cli.main(["show", "--db", str(self.db_path), "--date", "2026-12-10"])
        self.assertEqual(rc_missing, 1)

        # S3 ascending series readers
        with V2MarketStore(self.db_path) as store_db:
            bench_series = store_db.load_benchmark_series("2026-12-09", 5, "000001.SH")
            self.assertEqual([x["trade_date"] for x in bench_series], ["2026-12-08", "2026-12-09"])
            mkt_series = store_db.load_market_series("2026-12-09", 5)
            self.assertEqual([x["trade_date"] for x in mkt_series], ["2026-12-08", "2026-12-09"])
            sec_series = store_db.load_sector_series("2026-12-09", 5, "a_share_sw_l1_v2026_01")
            self.assertEqual([x["trade_date"] for x in sec_series], ["2026-12-08", "2026-12-09"])

        # V1 legacy isolation preserved
        with self.assertRaises(Invalid):
            research.safe_text("\u4e70\u5165 100", "claim")


if __name__ == "__main__":
    unittest.main()
