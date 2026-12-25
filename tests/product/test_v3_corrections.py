"""Offline tests for V3 Stage 5b M3 `supersedes` correction ledger, immutability, anti-fork & eval separation."""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
from pathlib import Path
import tempfile
import unittest

from market_intelligence import research
from market_intelligence.models import Invalid
from market_intelligence.v2_contracts import validate_v2_contracts
from market_intelligence.v3_brief import publish_v3_brief, render_v3_brief
from market_intelligence.v3_brief_guard import V3BriefGuardFailed
from market_intelligence.v3_contracts import validate_v3_contracts
from market_intelligence.v3_corrections import (
    issue_v3_correction,
    query_correction_eval_separation,
    query_recent_corrections_as_of,
    register_v3_brief,
    verify_v3_correction_chain,
)
from market_intelligence.v3_event_store import V3EventStore
from tests.product.test_v3_brief import _run_review_for_brief, _seed_v3_brief_fixture


class V3CorrectionsTests(unittest.TestCase):
    def test_m3_chain_immutability_anti_fork_zero_ack_separated_eval_and_block7_link(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            out_dir = root / "v3_out"
            ledger_path = out_dir / "v3_corrections.sqlite3"
            m_path, e_path, b_path, cal, eval_td, as_of_utc, sc_bull, eid_cat, eid_up_high, _ = _seed_v3_brief_fixture(
                root, include_upcoming=True
            )
            rep = _run_review_for_brief(
                m_path=m_path,
                e_path=e_path,
                b_path=b_path,
                cal=cal,
                eval_td=eval_td,
                as_of_utc=as_of_utc,
                sc_bull=sc_bull,
                eid_cat=eid_cat,
                run_id="m3-formal-1",
            )
            pub = publish_v3_brief(
                review_report=rep,
                market_store=m_path,
                event_store=e_path,
                output_dir=out_dir,
                calendar=cal,
            )
            orig_brief_bytes = Path(pub["brief_path"]).read_bytes()
            orig_eval_bytes = Path(pub["eval_path"]).read_bytes()
            orig_brief_sha = hashlib.sha256(orig_brief_bytes).hexdigest()
            orig_eval_sha = hashlib.sha256(orig_eval_bytes).hexdigest()

            with V3EventStore.open_readonly(e_path) as estore_ro:
                ack_count_before = int(estore_ro.db.execute("SELECT COUNT(*) FROM v3_event_reminder_acks").fetchone()[0])
            self.assertEqual(ack_count_before, 1)

            # 1. Register immutable original root (idempotent on repeat)
            t1 = datetime(2026, 12, 11, 10, 0, 0, tzinfo=timezone.utc)
            reg = register_v3_brief(ledger_path=ledger_path, brief_run_dir=pub["run_dir"], clock=lambda: t1)
            self.assertEqual(reg["status"], "REGISTERED")
            reg_dup = register_v3_brief(ledger_path=ledger_path, brief_run_dir=pub["run_dir"], clock=lambda: t1)
            self.assertEqual(reg_dup["status"], "ALREADY_REGISTERED")
            root_id = reg["root_id"]

            # 2. Issue 1st M3 correction with separated sector eval delta
            t2 = datetime(2026, 12, 11, 10, 30, 0, tzinfo=timezone.utc)
            c1 = issue_v3_correction(
                ledger_path=ledger_path,
                root_id=root_id,
                supersedes_revision_id=root_id,
                output_dir=out_dir,
                record_kind="formal",
                public_summary_zh="核对收盘数据后修正政策覆盖口径并将强势行业临时降级观察。",
                factual_corrections=[
                    {
                        "field_zh": "政策覆盖范围",
                        "original_text": "明确全年行业补贴及产能升级路线",
                        "corrected_text": "明确试点地区产能升级路线，补贴细则待后续落地",
                        "reason_zh": "复核正式文本后收紧表述口径",
                    }
                ],
                sector_eval_revisions=[
                    {
                        "sector_code": sc_bull,
                        "corrected_final_level": "L3",
                        "correction_reason": "催化强度下修后回退至观察级别",
                    }
                ],
                clock=lambda: t2,
            )
            self.assertEqual(c1["status"], "ISSUED")
            self.assertEqual(c1["chain_seq"], 1)
            self.assertTrue(c1["skipped_reminder_ack"])
            self.assertEqual(c1["reminder_acks_written"], 0)
            # Separate correction run dir outside original brief run dir
            self.assertNotEqual(Path(c1["addendum_path"]).parent, Path(pub["brief_path"]).parent)
            self.assertIsNotNone(c1["corrected_eval_path"])

            # Original brief & original .eval.json MUST remain byte-for-byte identical!
            self.assertEqual(hashlib.sha256(Path(pub["brief_path"]).read_bytes()).hexdigest(), orig_brief_sha)
            self.assertEqual(hashlib.sha256(Path(pub["eval_path"]).read_bytes()).hexdigest(), orig_eval_sha)
            # Zero extra reminder ACKs written!
            with V3EventStore.open_readonly(e_path) as estore_ro:
                ack_count_after = int(estore_ro.db.execute("SELECT COUNT(*) FROM v3_event_reminder_acks").fetchone()[0])
            self.assertEqual(ack_count_after, ack_count_before)

            # 3. Attempting to fork by superseding root_id again MUST fail closed
            with self.assertRaises(Invalid):
                issue_v3_correction(
                    ledger_path=ledger_path,
                    root_id=root_id,
                    supersedes_revision_id=root_id,
                    output_dir=out_dir,
                    record_kind="formal",
                    public_summary_zh="非法分叉尝试。",
                    factual_corrections=[
                        {
                            "field_zh": "分叉字段",
                            "original_text": "旧文本",
                            "corrected_text": "新文本",
                            "reason_zh": "测试防分叉",
                        }
                    ],
                    clock=lambda: datetime(2026, 12, 11, 10, 45, 0, tzinfo=timezone.utc),
                )

            # 4. Issue 2nd linear correction superseding c1["revision_id"]
            t3 = datetime(2026, 12, 11, 11, 0, 0, tzinfo=timezone.utc)
            c2 = issue_v3_correction(
                ledger_path=ledger_path,
                root_id=root_id,
                supersedes_revision_id=c1["revision_id"],
                output_dir=out_dir,
                record_kind="formal",
                public_summary_zh="补充说明大盘成交额单位口径复核无误。",
                factual_corrections=[
                    {
                        "field_zh": "成交额口径",
                        "original_text": "全市场成交额约11500亿元",
                        "corrected_text": "沪深两市合计成交额11500亿元",
                        "reason_zh": "补充口径说明消除歧义",
                    }
                ],
                clock=lambda: t3,
            )
            self.assertEqual(c2["chain_seq"], 2)
            chain = verify_v3_correction_chain(ledger_path=ledger_path, root_id=root_id)
            self.assertTrue(chain["verified"])
            self.assertEqual(chain["correction_count"], 2)
            self.assertEqual(chain["leaf_revision_id"], c2["revision_id"])

            # 5. Original vs corrected evaluation separation verified
            sep = query_correction_eval_separation(ledger_path=ledger_path, root_id=root_id)
            self.assertEqual(sep["original_eval_sha256"], orig_eval_sha)
            orig_bull = next(r for r in sep["original_sector_rows_31"] if r["sector_code"] == sc_bull)
            self.assertIn(orig_bull["final_level"], ("L1", "L2"))
            self.assertEqual(len(sep["corrected_eval_deltas"]), 1)
            self.assertEqual(sep["corrected_eval_deltas"][0]["corrected_final_level"], "L3")

            # 6. PIT query for Block 7 strictly respects as_of_utc & Block 7 rejects future or cross-kind corrections
            pit_before_c2 = query_recent_corrections_as_of(
                ledger_path=ledger_path,
                as_of_utc="2026-12-11T10:40:00Z",
                record_kind="formal",
            )
            self.assertEqual(len(pit_before_c2), 1)
            self.assertEqual(pit_before_c2[0]["record_kind"], "formal")
            pit_after_c2 = query_recent_corrections_as_of(
                ledger_path=ledger_path,
                as_of_utc="2026-12-11T11:10:00Z",
                record_kind="formal",
            )
            self.assertEqual(len(pit_after_c2), 2)

            # Passing future corrections (issued 10:30/11:00 > brief as_of_utc 09:00) MUST fail closed
            with self.assertRaises(Invalid):
                render_v3_brief(
                    review_report=rep,
                    market_store=m_path,
                    event_store=e_path,
                    recent_corrections=pit_after_c2,
                    calendar=cal,
                )
            # Passing a prior-issued (<= 09:00 UTC) formal correction renders cleanly in Block 7
            prior_corr = [
                {
                    **pit_before_c2[0],
                    "issued_at_utc": "2026-12-10T10:30:00Z",
                }
            ]
            rendered_with_corr = render_v3_brief(
                review_report=rep,
                market_store=m_path,
                event_store=e_path,
                recent_corrections=prior_corr,
                calendar=cal,
            )
            self.assertIn("历史勘误", rendered_with_corr["markdown"])
            self.assertIn("核对收盘数据后修正政策覆盖口径", rendered_with_corr["markdown"])
            # Passing a drill correction or missing metadata into a formal brief MUST fail closed
            for bad_corr in (
                {**prior_corr[0], "record_kind": "drill"},
                {k: v for k, v in prior_corr[0].items() if k != "record_kind"},
                {k: v for k, v in prior_corr[0].items() if k != "issued_at_utc"},
            ):
                with self.assertRaises(Invalid):
                    render_v3_brief(
                        review_report=rep,
                        market_store=m_path,
                        event_store=e_path,
                        recent_corrections=[bad_corr],
                        calendar=cal,
                    )

            # 7. Correction CANNOT flip buy -> sell direction OR re-escalate from C1's L3 back to L2
            for bad_lvl in ("L5", "L2"):
                with self.assertRaises(Invalid):
                    issue_v3_correction(
                        ledger_path=ledger_path,
                        root_id=root_id,
                        supersedes_revision_id=c2["revision_id"],
                        output_dir=out_dir,
                        record_kind="formal",
                        public_summary_zh="尝试非法方向变更。",
                        factual_corrections=[
                            {"field_zh": "方向", "original_text": "观察", "corrected_text": "方向", "reason_zh": "测试"}
                        ],
                        sector_eval_revisions=[
                            {
                                "sector_code": sc_bull,
                                "corrected_final_level": bad_lvl,
                                "correction_reason": "非法反转或从观察重新升格",
                            }
                        ],
                        clock=lambda: datetime(2026, 12, 11, 11, 15, 0, tzinfo=timezone.utc),
                    )

    def test_addendum_zero_source_guard_and_drill_vs_formal_isolation_and_tamper_detection(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            out_dir = root / "v3_out"
            ledger_path = out_dir / "v3_corrections.sqlite3"
            m_path, e_path, b_path, cal, eval_td, as_of_utc, sc_bull, eid_cat, _, _ = _seed_v3_brief_fixture(
                root, include_upcoming=False
            )
            # Publish a formal brief and a separate drill brief
            rep_formal = _run_review_for_brief(
                m_path=m_path,
                e_path=e_path,
                b_path=b_path,
                cal=cal,
                eval_td=eval_td,
                as_of_utc=as_of_utc,
                sc_bull=sc_bull,
                eid_cat=eid_cat,
                record_kind="formal",
                run_id="formal-root-1",
            )
            pub_formal = publish_v3_brief(
                review_report=rep_formal,
                market_store=m_path,
                event_store=e_path,
                output_dir=out_dir,
                calendar=cal,
            )
            reg_formal = register_v3_brief(ledger_path=ledger_path, brief_run_dir=pub_formal["run_dir"])

            drill_budget = root / "drill_dir" / "v3_budget_drill.sqlite3"
            rep_drill = _run_review_for_brief(
                m_path=m_path,
                e_path=e_path,
                b_path=drill_budget,
                cal=cal,
                eval_td=eval_td,
                as_of_utc=as_of_utc,
                sc_bull=sc_bull,
                eid_cat=eid_cat,
                record_kind="drill",
                run_id="drill-root-1",
            )
            pub_drill = publish_v3_brief(
                review_report=rep_drill,
                market_store=m_path,
                event_store=e_path,
                output_dir=out_dir,
                calendar=cal,
            )
            reg_drill = register_v3_brief(ledger_path=ledger_path, brief_run_dir=pub_drill["run_dir"])

            # Cross-kind correction (drill on formal root) MUST be rejected
            with self.assertRaises(Invalid):
                issue_v3_correction(
                    ledger_path=ledger_path,
                    root_id=reg_formal["root_id"],
                    supersedes_revision_id=reg_formal["root_id"],
                    output_dir=out_dir,
                    record_kind="drill",
                    public_summary_zh="演练不得挂载正式原稿。",
                    factual_corrections=[
                        {"field_zh": "测试", "original_text": "甲", "corrected_text": "乙", "reason_zh": "演练"}
                    ],
                )

            # Controlled drill correction succeeds under drill and stays invisible to formal queries
            drill_c = issue_v3_correction(
                ledger_path=ledger_path,
                root_id=reg_drill["root_id"],
                supersedes_revision_id=reg_drill["root_id"],
                output_dir=out_dir,
                record_kind="drill",
                public_summary_zh="受控演练勘误测试摘要。",
                factual_corrections=[
                    {"field_zh": "演练项", "original_text": "原演练值", "corrected_text": "更正演练值", "reason_zh": "受控演练"}
                ],
                clock=lambda: datetime(2026, 12, 11, 10, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(drill_c["record_kind"], "drill")
            self.assertEqual(
                query_recent_corrections_as_of(
                    ledger_path=ledger_path,
                    as_of_utc="2026-12-11T12:00:00Z",
                    record_kind="formal",
                ),
                [],
            )
            self.assertEqual(
                len(
                    query_recent_corrections_as_of(
                        ledger_path=ledger_path,
                        as_of_utc="2026-12-11T12:00:00Z",
                        record_kind="drill",
                    )
                ),
                1,
            )

            # Zero-source addendum guard blocks English attribution, URLs, default corr-* run IDs, and 6-digit stock codes
            for bad_summary in (
                "According to Reuters, data revised.",
                "详见 https://example.com/fix 说明",
                "更正涉及个股 600519 的口径错误",
                "参考内部编号 corr-formal-formal-root-1-v1 说明",
            ):
                with self.assertRaises(V3BriefGuardFailed):
                    issue_v3_correction(
                        ledger_path=ledger_path,
                        root_id=reg_formal["root_id"],
                        supersedes_revision_id=reg_formal["root_id"],
                        output_dir=out_dir,
                        record_kind="formal",
                        public_summary_zh=bad_summary,
                        factual_corrections=[
                            {"field_zh": "口径", "original_text": "原值", "corrected_text": "新值", "reason_zh": "复核"}
                        ],
                    )
            self.assertEqual(list((out_dir / "corrections" / "formal").glob("*")) if (out_dir / "corrections" / "formal").exists() else [], [])

            # Tampering manifest record_kind (trying to register drill as formal) MUST fail closed
            import json as _json
            drill_mpath = Path(pub_drill["run_dir"]) / "publish_manifest.json"
            orig_dm = drill_mpath.read_text(encoding="utf-8")
            bad_dm = _json.loads(orig_dm)
            bad_dm["record_kind"] = "formal"
            drill_mpath.write_text(_json.dumps(bad_dm, ensure_ascii=False), encoding="utf-8")
            try:
                with self.assertRaises(Invalid):
                    register_v3_brief(ledger_path=ledger_path, brief_run_dir=pub_drill["run_dir"])
            finally:
                drill_mpath.write_text(orig_dm, encoding="utf-8")

            # Tampering with original brief file on disk is caught immediately
            Path(pub_formal["brief_path"]).write_text("tampered", encoding="utf-8")
            with self.assertRaises(Invalid):
                verify_v3_correction_chain(ledger_path=ledger_path, root_id=reg_formal["root_id"])

            # V1/V2/V3 frozen red lines remain intact
            with self.assertRaises(Invalid):
                research.safe_text("建议买入", "claim")
            validate_v2_contracts()
            validate_v3_contracts()


if __name__ == "__main__":
    unittest.main()
