"""Offline Stage 0 tests for V3 extension contract, Blueprint V3, and V1/V2 isolation."""

from __future__ import annotations

from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import re
import tempfile
import unittest

from market_intelligence import research, v2_contracts, v3_contracts
from market_intelligence.models import Invalid

ROOT = Path(__file__).resolve().parents[2]
V3_CONTRACT_PATH = ROOT / "contracts" / "v3_extension.toml"
BLUEPRINT_V3_PATH = ROOT / "BLUEPRINT_V3.md"
AGENTS_PATH = ROOT / "AGENTS.md"
DELIVERY_STATUS_PATH = ROOT / "project-state" / "DELIVERY_STATUS.md"


class V3ContractsTest(unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.temp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self.temp.name).resolve()

    def tearDown(self):
        self.temp.cleanup()
        super().tearDown()

    def _write_temp_toml(self, filename: str, content: str) -> Path:
        target = self.tmp_dir / filename
        target.write_text(content, encoding="utf-8", newline="\n")
        return target

    def test_repo_v3_contracts_blueprint_agents_and_status_are_valid(self):
        summary = v3_contracts.validate_v3_contracts()
        self.assertEqual(summary["contract_version"], "v3.0")
        self.assertEqual(summary["v2_contract_version"], "v2.0")
        self.assertEqual(summary["taxonomy_version"], "a_share_sw_l1_v2026_01")
        self.assertEqual(summary["sector_count"], 31)
        self.assertEqual(summary["v2_formula_count"], 14)
        self.assertEqual(summary["v3_extension_formula_count"], 10)
        self.assertEqual(summary["total_formula_count"], 24)
        self.assertEqual(summary["max_db_bytes"], 268435456)
        self.assertEqual(summary["brief_block_count"], 7)
        self.assertTrue(summary["watchlist_observe_only"])

        fp_1 = v3_contracts.v3_contract_fingerprint()
        fp_2 = v3_contracts.v3_contract_fingerprint()
        self.assertEqual(fp_1, fp_2)
        self.assertEqual(summary["fingerprint"], fp_1)
        self.assertRegex(fp_1, r"^[0-9a-f]{64}$")

        # Fingerprint must change when baseline_commit, V3 name_zh, or V2 definitions change
        base_v3 = V3_CONTRACT_PATH.read_text(encoding="utf-8")
        renamed_v3 = base_v3.replace('name_zh = "板块PE/PB历史分位"', 'name_zh = "板块PEPB历史分位重命名"', 1)
        v3_renamed_obj = v3_contracts.load_v3_extension_contract(
            self._write_temp_toml("v3_renamed.toml", renamed_v3)
        )
        self.assertNotEqual(
            v3_contracts.v3_contract_fingerprint(v3_contract=v3_renamed_obj),
            fp_1,
        )
        v2_con_default = v2_contracts.load_v2_contract()
        v2_mod_toml = (ROOT / "contracts" / "v2_global_contract.toml").read_text(encoding="utf-8").replace(
            'missing_reason_code = "insufficient_history"',
            'missing_reason_code = "insufficient_history_alt"',
            1,
        )
        v2_mod_obj = v2_contracts.load_v2_contract(self._write_temp_toml("v2_mod.toml", v2_mod_toml))
        self.assertNotEqual(
            v3_contracts.v3_contract_fingerprint(v2_contract=v2_mod_obj),
            fp_1,
        )
        v2_tax_default = v2_contracts.load_v2_taxonomy()
        mutated_lookup = dict(v2_tax_default.lookup_map)
        mutated_lookup["sw_bank"] = "SW_STEEL"
        from types import MappingProxyType
        v2_tax_mutated = v2_contracts.V2Taxonomy(
            schema_version=v2_tax_default.schema_version,
            taxonomy_version=v2_tax_default.taxonomy_version,
            effective_from=v2_tax_default.effective_from,
            cross_version_backfill_forbidden=v2_tax_default.cross_version_backfill_forbidden,
            unmapped_sector_action=v2_tax_default.unmapped_sector_action,
            canonical_amount_unit=v2_tax_default.canonical_amount_unit,
            canonical_volume_unit=v2_tax_default.canonical_volume_unit,
            forbid_volume_as_amount_fallback=v2_tax_default.forbid_volume_as_amount_fallback,
            required_benchmarks=v2_tax_default.required_benchmarks,
            default_market_code=v2_tax_default.default_market_code,
            style_spread_pair=v2_tax_default.style_spread_pair,
            excluded_foreign_benchmarks=v2_tax_default.excluded_foreign_benchmarks,
            sectors=v2_tax_default.sectors,
            lookup_map=MappingProxyType(mutated_lookup),
        )
        self.assertNotEqual(
            v3_contracts.v3_contract_fingerprint(v2_taxonomy=v2_tax_mutated),
            fp_1,
        )
        v3_base_obj = v3_contracts.load_v3_extension_contract()
        v3_alt_base = v3_contracts.V3ExtensionContract(
            schema_version=v3_base_obj.schema_version,
            contract_version=v3_base_obj.contract_version,
            blueprint_path=v3_base_obj.blueprint_path,
            v2_contract_path=v3_base_obj.v2_contract_path,
            v2_taxonomy_path=v3_base_obj.v2_taxonomy_path,
            baseline_commit="deadbee",
            capabilities=v3_base_obj.capabilities,
            storage=v3_base_obj.storage,
            data_sources=v3_base_obj.data_sources,
            watchlist=v3_base_obj.watchlist,
            base_v2_formula_ids=v3_base_obj.base_v2_formula_ids,
            extension_formula_ids=v3_base_obj.extension_formula_ids,
            formula_definitions=v3_base_obj.formula_definitions,
            events_and_resolution=v3_base_obj.events_and_resolution,
            evaluation=v3_base_obj.evaluation,
            outbound_policy_v3=v3_base_obj.outbound_policy_v3,
            orchestration_v3=v3_base_obj.orchestration_v3,
            brief_layout_v3=v3_base_obj.brief_layout_v3,
            corrections_m3=v3_base_obj.corrections_m3,
            acceptance=v3_base_obj.acceptance,
            stop_loss=v3_base_obj.stop_loss,
        )
        self.assertNotEqual(
            v3_contracts.v3_contract_fingerprint(v3_contract=v3_alt_base),
            fp_1,
        )
        self.assertEqual(v2_con_default.contract_version, "v2.0")

        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = v3_contracts.main(["validate", "--json"])
        self.assertEqual(rc, 0)
        cli_doc = json.loads(buf.getvalue())
        self.assertEqual(cli_doc["status"], "OK")
        self.assertEqual(cli_doc["fingerprint"], fp_1)

        ext = v3_contracts.load_v3_extension_contract()
        with self.assertRaises(TypeError):
            ext.capabilities["broker_allowed"] = True  # type: ignore[index]

        bp3_text = BLUEPRINT_V3_PATH.read_text(encoding="utf-8")
        self.assertIn("市场情报与实盘研究系统蓝图 v3", bp3_text)
        self.assertIn("## 近期追踪与更正速览", bp3_text)
        self.assertIsNone(
            re.search(r"\d+\s*(?:AI\s*)?(?:工时|人时|人日|小时)", bp3_text),
            "BLUEPRINT_V3.md must contain zero hour/effort estimates",
        )
        self.assertIsNone(
            re.search(r"5\s*[×xX*]\s*24", bp3_text),
            "BLUEPRINT_V3.md must contain zero 5x24 estimates",
        )

        agents_text = AGENTS_PATH.read_text(encoding="utf-8")
        self.assertIn("BLUEPRINT_V3.md", agents_text)
        self.assertIn("BLUEPRINT_V2.md", agents_text)
        self.assertIn("personal_graded_signals_allowed = true", agents_text)
        self.assertIn("constituent_watchlist_observe_only_allowed = true", agents_text)
        self.assertIn("Historical V1 / P4 Archive", agents_text)
        self.assertIn("Historical P4FIRSTDATA Package (Closed)", agents_text)

        status_text = DELIVERY_STATUS_PATH.read_text(encoding="utf-8")
        self.assertIn("V3 Stage Delivery Track", status_text)
        self.assertIn("V3-S0", status_text)
        self.assertIn(fp_1, status_text)

    def test_v3_contract_negative_red_lines_rejected(self):
        base_v3 = V3_CONTRACT_PATH.read_text(encoding="utf-8")
        mutations = [
            ('baseline_commit = "be968e3"', 'baseline_commit = "deadbeef"'),
            ("constituent_watchlist_observe_only_allowed = true", "constituent_watchlist_observe_only_allowed = false"),
            ("constituent_individual_signals_allowed = false", "constituent_individual_signals_allowed = true"),
            ("broker_allowed = false", "broker_allowed = true"),
            ("order_execution_allowed = false", "order_execution_allowed = true"),
            ("portfolio_control_allowed = false", "portfolio_control_allowed = true"),
            ("vps_deployment_allowed = false", "vps_deployment_allowed = true"),
            ("telegram_delivery_allowed = false", "telegram_delivery_allowed = true"),
            ("kospi_sp500_allowed = false", "kospi_sp500_allowed = true"),
            ("sec_edgar_allowed = false", "sec_edgar_allowed = true"),
            ("heavy_state_machine_allowed = false", "heavy_state_machine_allowed = true"),
            ("pdf_fulltext_scraping_allowed = false", "pdf_fulltext_scraping_allowed = true"),
            ("max_db_bytes = 268435456\nmax_page_count = 65536", "max_db_bytes = 536870912\nmax_page_count = 131072"),
            ("max_db_bytes = 268435456", "max_db_bytes = 10485760"),
            ("max_page_count = 65536", "max_page_count = 2400"),
            ("require_received_at_le_as_of_utc = true", "require_received_at_le_as_of_utc = false"),
            ("exclude_backfill_from_forward_stats = true", "exclude_backfill_from_forward_stats = false"),
            ('primary_market_provider = "tushare_pro"', 'primary_market_provider = "baostock"'),
            ('calendar_coverage_start = "2026-01-01"', 'calendar_coverage_start = "2026-06-01"'),
            ('calendar_coverage_end = "2027-12-31"', 'calendar_coverage_end = "2026-12-31"'),
            ('allowed_http_methods = ["GET", "POST"]', 'allowed_http_methods = ["GET"]'),
            ("max_stocks_per_sector = 3", "max_stocks_per_sector = 4"),
            ("min_stocks_per_sector = 1", "min_stocks_per_sector = 0"),
            ("allow_llm_stock_invention = false", "allow_llm_stock_invention = true"),
            ("exclude_st_and_suspended = true", "exclude_st_and_suspended = false"),
            ("exclude_low_liquidity = true", "exclude_low_liquidity = false"),
            ("forbid_stock_price_targets_and_sizing = true", "forbid_stock_price_targets_and_sizing = false"),
            ("tier_b_auto_confirm_forbidden = true", "tier_b_auto_confirm_forbidden = false"),
            ("require_non_empty_report_period_for_cross_period_merge = true", "require_non_empty_report_period_for_cross_period_merge = false"),
            ("require_uniform_utc_cutoff_reconstruction = true", "require_uniform_utc_cutoff_reconstruction = false"),
            ("allow_empty_license_set = false", "allow_empty_license_set = true"),
            ('default_unknown_license = "deny"', 'default_unknown_license = "allow"'),
            ("prompt_event_truncation_limit = 25", "prompt_event_truncation_limit = 100"),
            ("default_max_calls_per_day = 8", "default_max_calls_per_day = 20"),
            ("shadow_default_llm_posts = 0", "shadow_default_llm_posts = 1"),
            ("truth_buy_excess_min = 0.01", "truth_buy_excess_min = 0.5"),
            ("truth_buy_excess_min = 0.01", "truth_buy_excess_min = 0.0100000000005"),
            ("truth_sell_excess_max = -0.01", "truth_sell_excess_max = -0.5"),
            ("truth_sell_excess_max = -0.01", "truth_sell_excess_max = -0.0100000000005"),
            ("role2_min_bucket_samples_for_hit_rate = 15", "role2_min_bucket_samples_for_hit_rate = 14"),
            ("role2_formal_only = true", "role2_formal_only = false"),
            ('role2_below_min_samples_token = "insufficient_sample(n)"', 'role2_below_min_samples_token = "0%"'),
            ("require_settled_at_le_as_of_utc = true", "require_settled_at_le_as_of_utc = false"),
            ('external_subdir = "v3"', 'external_subdir = " v3 "'),
            ('record_kinds = ["formal", "shadow", "replay", "drill"]', 'record_kinds = [" formal ", "shadow", "replay", "drill"]'),
            ('tier = "event_study"\nmin_trading_days = 2', 'tier = "optional_ohlc"\nmin_trading_days = 2'),
            ('tier = "market_breadth"\nmin_trading_days = 1', 'tier = "market_breadth"\nmin_trading_days = 9999'),
            ("block_count = 7", "block_count = 5"),
            ("upfront_reserve_all_roles = true", "upfront_reserve_all_roles = false"),
            ("immutable_original_artifacts = true", "immutable_original_artifacts = false"),
            ("separate_correction_run_dir = true", "separate_correction_run_dir = false"),
            ("zero_source_addendum_required = true", "zero_source_addendum_required = false"),
            ("skip_reminder_ack = true", "skip_reminder_ack = false"),
            ("separate_original_and_corrected_eval = true", "separate_original_and_corrected_eval = false"),
            ("unique_supersedes_leaf_chain = true", "unique_supersedes_leaf_chain = false"),
            ("track1_min_consecutive_formal_dual_review_days = 5", "track1_min_consecutive_formal_dual_review_days = 3"),
            ("track1_min_controlled_m3_drills = 1", "track1_min_controlled_m3_drills = 0"),
            ("track2_min_live_days = 20", "track2_min_live_days = 5"),
            ("track2_min_dedup_matured_t5_direction_samples = 30", "track2_min_dedup_matured_t5_direction_samples = 10"),
            ("base_v2_formula_ids = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14]", "base_v2_formula_ids = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13]"),
            ("extension_formula_ids = [15, 16, 17, 18, 19, 20, 21, 22, 23, 24]", "extension_formula_ids = [14, 15, 16, 17, 18, 19, 20, 21, 22, 23]"),
            ("id = 15", "id = 14"),
            ("min_trading_days = 720", "min_trading_days = 1"),
            ('code = "sector_valuation_percentile"', 'code = "market_multi_horizon_return"'),
            ('code = "event_post_anchor_ar"', 'code = "swapped_code_ar"'),
            ('required_fields = ["confirmed_anchor_utc", "sector_return", "benchmark_return"]', 'required_fields = ["sector_return", "benchmark_return"]'),
            ('required_fields = ["point_in_time_constituents", "stock_turnover", "stock_float_mv", "stock_rs"]', 'required_fields = ["current_constituents", "stock_turnover", "stock_float_mv", "stock_rs"]'),
            ("shadow_only_until_validated = true", "shadow_only_until_validated = false"),
            (
                'code = "event_multi_day_car"\nname_zh = "事件多日累计异常收益"\ntier = "event_study"\nmin_trading_days = 4\nrequired_fields = ["confirmed_anchor_utc", "sector_return", "benchmark_return"]\nmissing_reason_code = "pending_event_car_window"\noptional = true\nshadow_only_until_validated = true\ncannot_double_count_with_f13 = true',
                'code = "event_multi_day_car"\nname_zh = "事件多日累计异常收益"\ntier = "event_study"\nmin_trading_days = 4\nrequired_fields = ["confirmed_anchor_utc", "sector_return", "benchmark_return"]\nmissing_reason_code = "pending_event_car_window"\noptional = true\nshadow_only_until_validated = true\ncannot_double_count_with_f13 = false',
            ),
            ("tier = \"market_breadth\"\nmin_trading_days = 1\nrequired_fields = [\"sector_return\", \"sector_turnover\", \"cross_section_coverage\"]\nmissing_reason_code = \"insufficient_coverage\"\noptional = false",
             "tier = \"market_breadth\"\nmin_trading_days = 1\nrequired_fields = [\"sector_return\", \"sector_turnover\", \"cross_section_coverage\"]\nmissing_reason_code = \"insufficient_coverage\"\noptional = true"),
            ("forbid_pdf_fulltext_scraping = true", "forbid_pdf_fulltext_scraping = false"),
            # bool-as-int / wrong TOML types
            ("schema_version = 1", "schema_version = true"),
            ("truth_buy_excess_min = 0.01", "truth_buy_excess_min = 1"),
        ]
        for target, replacement in mutations:
            with self.subTest(target=target[:50]):
                self.assertIn(target, base_v3)
                mutated = base_v3.replace(target, replacement, 1)
                bad_path = self._write_temp_toml("bad_v3_contract.toml", mutated)
                with self.assertRaises(Invalid):
                    v3_contracts.load_v3_extension_contract(bad_path)

        # Reject unknown top-level section AND unknown nested key inside recognized section
        ghost_path = self._write_temp_toml("ghost_v3.toml", base_v3 + "\n[unknown_ghost]\nflag = true\n")
        with self.assertRaises(Invalid):
            v3_contracts.load_v3_extension_contract(ghost_path)

        for anchor in (
            'baseline_commit = "be968e3"',
            'external_subdir = "v3"',
            'primary_market_provider = "tushare_pro"',
            'mode = "observe_only"',
            "cluster_compress_threshold = 6",
            "role2_formal_only = true",
            'default_unknown_license = "deny"',
            "upfront_reserve_all_roles = true",
            "ack_only_rendered_upcoming = true",
            "unique_supersedes_leaf_chain = true",
            "track1_exclude_degraded_observe_days = true",
            "require_shadow_ablation_before_formula_promotion = true",
        ):
            nested_extra = base_v3.replace(anchor, anchor + "\nextra_unapproved_knob = true", 1)
            self.assertNotEqual(nested_extra, base_v3)
            with self.subTest(extra_under=anchor):
                with self.assertRaises(Invalid):
                    v3_contracts.load_v3_extension_contract(self._write_temp_toml("nested_extra.toml", nested_extra))

    def test_malformed_non_utf8_missing_and_cli_error_and_v1_v2_isolation(self):
        bad_toml = self._write_temp_toml("broken.toml", "not_valid = [")
        with self.assertRaises(Invalid):
            v3_contracts.load_v3_extension_contract(bad_toml)
        with self.assertRaises(Invalid):
            v3_contracts.load_v3_extension_contract(self.tmp_dir / "missing.toml")

        non_utf8 = self.tmp_dir / "non_utf8.toml"
        non_utf8.write_bytes(b"\xff\xfe[meta]\n")
        with self.assertRaises(Invalid):
            v3_contracts.load_v3_extension_contract(non_utf8)

        for err_path in (bad_toml, non_utf8):
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = v3_contracts.main(["validate", "--contract", str(err_path), "--json"])
            self.assertEqual(rc, 1)
            err_doc = json.loads(buf.getvalue())
            self.assertEqual(err_doc["status"], "ERROR")

        # V2 & V1 baselines remain completely intact
        v2_summary = v2_contracts.validate_v2_contracts()
        self.assertEqual(v2_summary["formula_count"], 14)
        self.assertEqual(v2_summary["sector_count"], 31)
        with self.assertRaises(Invalid):
            research.safe_text("建议买入", "claim")


if __name__ == "__main__":
    unittest.main()
