"""Tests for V2 Stage 0 sector taxonomy, global contracts, and blueprint rules."""

from pathlib import Path
import re
import tempfile
import unittest

from market_intelligence import research, v2_contracts
from market_intelligence.models import Invalid

ROOT = Path(__file__).resolve().parents[2]
TAXONOMY_PATH = ROOT / "contracts" / "v2_sector_taxonomy.toml"
CONTRACT_PATH = ROOT / "contracts" / "v2_global_contract.toml"
BLUEPRINT_V2_PATH = ROOT / "BLUEPRINT_V2.md"
AGENTS_PATH = ROOT / "AGENTS.md"


class V2ContractsTest(unittest.TestCase):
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

    def test_repo_v2_contracts_and_blueprint_are_valid(self):
        summary = v2_contracts.validate_v2_contracts()
        self.assertEqual(summary["taxonomy_version"], "a_share_sw_l1_v2026_01")
        self.assertEqual(summary["sector_count"], 31)
        self.assertEqual(summary["benchmarks"], ("000001.SH", "399001.SZ", "399006.SZ"))
        self.assertEqual(summary["contract_version"], "v2.0")
        self.assertEqual(summary["formula_count"], 14)
        self.assertEqual(summary["default_level"], "L3")

        blueprint_text = BLUEPRINT_V2_PATH.read_text(encoding="utf-8")
        self.assertIn("市场情报与实盘研究系统蓝图 v2", blueprint_text)
        self.assertIsNone(
            re.search(r"\d+\s*(?:AI\s*)?(?:工时|人时|人日|小时)", blueprint_text),
            "BLUEPRINT_V2.md must contain zero hour/effort estimates",
        )
        self.assertIsNone(
            re.search(r"5\s*[×xX*]\s*24", blueprint_text),
            "BLUEPRINT_V2.md must contain zero 5x24 hour estimates",
        )

        agents_text = AGENTS_PATH.read_text(encoding="utf-8")
        self.assertIn("BLUEPRINT_V2.md", agents_text)
        self.assertIn("personal_graded_signals_allowed = true", agents_text)
        self.assertIn("Historical V1 / P4 Archive", agents_text)
        self.assertIn("Historical P4FIRSTDATA Package (Closed)", agents_text)

    def test_sector_taxonomy_mapping_and_immutability(self):
        tax = v2_contracts.load_v2_taxonomy()
        self.assertEqual(len(tax.sectors), 31)
        self.assertNotIn("KOSPI", tax.required_benchmarks)
        self.assertNotIn("SP500", tax.required_benchmarks)
        self.assertEqual(v2_contracts.resolve_sector_code("电力", tax), "SW_UTILITIES")
        self.assertEqual(v2_contracts.resolve_sector_code("公用事业", tax), "SW_UTILITIES")
        self.assertEqual(v2_contracts.resolve_sector_code("电力设备", tax), "SW_POWER_EQUIP")
        self.assertEqual(v2_contracts.resolve_sector_code("光伏", tax), "SW_POWER_EQUIP")
        self.assertEqual(v2_contracts.resolve_sector_code("风电", tax), "SW_POWER_EQUIP")
        self.assertEqual(v2_contracts.resolve_sector_code("航空航天", tax), "SW_DEFENSE")
        self.assertEqual(v2_contracts.resolve_sector_code("商业航天", tax), "SW_DEFENSE")
        self.assertEqual(v2_contracts.resolve_sector_code("半导体", tax), "SW_ELECTRONICS")
        self.assertEqual(v2_contracts.resolve_sector_code("sw_electronics", tax), "SW_ELECTRONICS")
        self.assertIsNone(v2_contracts.resolve_sector_code("不存在的板块", tax))
        self.assertIsNone(v2_contracts.resolve_sector_code("", tax))
        self.assertIsNone(v2_contracts.resolve_sector_code(None, tax))  # type: ignore[arg-type]

        contract = v2_contracts.load_v2_contract()
        with self.assertRaises(TypeError):
            contract.capabilities["broker_allowed"] = True  # type: ignore[index]
        with self.assertRaises(TypeError):
            tax.lookup_map["电力"] = "SW_POWER_EQUIP"  # type: ignore[index]

    def test_legacy_safe_text_remains_strictly_isolated_and_untouched(self):
        with self.assertRaises(Invalid):
            research.safe_text("\u4e70\u5165 100", "claim")
        with self.assertRaises(Invalid):
            research.safe_text("Buy now", "claim")

    def test_contract_negative_red_lines_rejected(self):
        base_contract = CONTRACT_PATH.read_text(encoding="utf-8")
        mutations = [
            ("dual_evidence_required_for_direction = true", "dual_evidence_required_for_direction = false"),
            ("allow_downgrade_direction_flip = false", "allow_downgrade_direction_flip = true"),
            ("forbid_constituent_auto_mapping = true", "forbid_constituent_auto_mapping = false"),
            ("forbid_direction_on_risk_absent = true", "forbid_direction_on_risk_absent = false"),
            ("l2_l4_required_formula_ids = [1, 2, 3, 6, 7, 8, 9, 10]", "l2_l4_required_formula_ids = [1, 2, 3, 4, 6, 7, 8, 9, 10]"),
            ("l1_l5_required_formula_ids = [1, 2, 3, 6, 7, 8, 9, 10, 13]", "l1_l5_required_formula_ids = [1, 2, 3, 6, 7, 8, 9, 10, 11, 13]"),
            ('single_day_reminder_precisions = ["exact_day"]', 'single_day_reminder_precisions = ["exact_day", "date_range"]'),
            ("broker_allowed = false", "broker_allowed = true"),
            ("order_execution_allowed = false", "order_execution_allowed = true"),
            ("portfolio_control_allowed = false", "portfolio_control_allowed = true"),
            ("vps_deployment_allowed = false", "vps_deployment_allowed = true"),
            ("telegram_delivery_allowed = false", "telegram_delivery_allowed = true"),
            ("heavy_state_machine_allowed = false", "heavy_state_machine_allowed = true"),
            ("preserve_legacy_safe_text = true", "preserve_legacy_safe_text = false"),
            ("v2_free_text_guard_isolated = true", "v2_free_text_guard_isolated = false"),
            ("reserve_risk_budget_upfront = true", "reserve_risk_budget_upfront = false"),
            ("resonance_window_strictly_after_received_at = true", "resonance_window_strictly_after_received_at = false"),
            ("cooldown_calendar_days = 3", "cooldown_calendar_days = 1"),
            ("awaiting_verification_max_trading_days = 5", "awaiting_verification_max_trading_days = 10"),
            ('code = "market_turnover_ratio"\nname_zh = "大盘额比"\ntier = "short_core"\nmin_trading_days = 6\nexclude_current_day = true',
             'code = "market_turnover_ratio"\nname_zh = "大盘额比"\ntier = "short_core"\nmin_trading_days = 6\nexclude_current_day = false'),
            ('code = "sector_turnover_ratio"\nname_zh = "板块自身额比"\ntier = "short_core"\nmin_trading_days = 6\nexclude_current_day = true',
             'code = "sector_turnover_ratio"\nname_zh = "板块自身额比"\ntier = "short_core"\nmin_trading_days = 6\nexclude_current_day = false'),
            ('code = "macro_series_period_delta"\nname_zh = "宏观序列期次变化"\ntier = "optional_macro"\nmin_trading_days = 2\nexclude_current_day = false\nrequired_fields = ["macro_series_value", "macro_release_cutoff"]\nmissing_reason_code = "not_applicable"\noptional = true',
             'code = "macro_series_period_delta"\nname_zh = "宏观序列期次变化"\ntier = "optional_macro"\nmin_trading_days = 2\nexclude_current_day = false\nrequired_fields = ["macro_series_value", "macro_release_cutoff"]\nmissing_reason_code = "not_applicable"\noptional = false'),
            ('tier = "short_core"', 'tier = "unknown_tier"'),
        ]
        for target, replacement in mutations:
            with self.subTest(target=target):
                self.assertIn(target, base_contract)
                mutated = base_contract.replace(target, replacement, 1)
                bad_path = self._write_temp_toml("bad_contract.toml", mutated)
                with self.assertRaises(Invalid):
                    v2_contracts.load_v2_contract(bad_path)

    def test_taxonomy_negative_red_lines_rejected(self):
        base_tax = TAXONOMY_PATH.read_text(encoding="utf-8")
        mutations = [
            ('required_codes = ["000001.SH", "399001.SZ", "399006.SZ"]', 'required_codes = ["000001.SH", "399001.SZ", "399006.SZ", "KOSPI"]'),
            ('required_codes = ["000001.SH", "399001.SZ", "399006.SZ"]', 'required_codes = ["000001.SH", "399001.SZ", "SP500"]'),
            ('aliases = ["新能源电力设备", "电网设备", "光伏", "风电", "储能", "电池", "特高压"]',
             'aliases = ["电力", "新能源电力设备", "电网设备", "光伏", "风电", "储能", "电池", "特高压"]'),
            ('sector_code = "SW_BEAUTY"', 'sector_code = "SW_UTILITIES"'),
            ('[[sectors]]\nsector_code = "SW_BEAUTY"\nname_zh = "美容护理"\naliases = ["医美", "化妆品", "个护"]', ""),
        ]
        for target, replacement in mutations:
            with self.subTest(target=target[:40]):
                self.assertIn(target, base_tax)
                mutated = base_tax.replace(target, replacement, 1)
                bad_path = self._write_temp_toml("bad_tax.toml", mutated)
                with self.assertRaises(Invalid):
                    v2_contracts.load_v2_taxonomy(bad_path)

    def test_malformed_or_missing_contract_rejected(self):
        bad_toml = self._write_temp_toml("broken.toml", "not_valid_toml = [")
        with self.assertRaises(Invalid):
            v2_contracts.load_v2_contract(bad_toml)
        with self.assertRaises(Invalid):
            v2_contracts.load_v2_taxonomy(self.tmp_dir / "missing.toml")


if __name__ == "__main__":
    unittest.main()
