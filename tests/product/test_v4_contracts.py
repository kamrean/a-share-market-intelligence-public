"""Offline Stage 0 tests for V4 static contract, Blueprint V4, docs alignment, and V1/V2/V3 isolation."""

from __future__ import annotations

from contextlib import redirect_stdout
from dataclasses import replace
from decimal import Decimal
import io
import json
from pathlib import Path
import tempfile
from types import MappingProxyType
import unittest

from market_intelligence import research, v2_contracts, v3_contracts, v4_contracts
from market_intelligence.models import Invalid

ROOT = Path(__file__).resolve().parents[2]
V4_CONTRACT_PATH = ROOT / "contracts" / "v4_contract.toml"
BLUEPRINT_V4_PATH = ROOT / "BLUEPRINT_V4.md"
AGENTS_PATH = ROOT / "AGENTS.md"
README_PATH = ROOT / "README.md"
DELIVERY_STATUS_PATH = ROOT / "project-state" / "DELIVERY_STATUS.md"


class V4ContractsTest(unittest.TestCase):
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

    def test_repo_v4_contracts_blueprint_agents_readme_and_status_are_valid(self):
        summary = v4_contracts.validate_v4_contracts()
        self.assertEqual(summary["contract_version"], "v4.0")
        self.assertEqual(summary["baseline_commit"], "9036f76")
        self.assertEqual(summary["v3_freeze_status"], "FROZEN_AT_V3_1")
        self.assertEqual(summary["v3_live_5day_window_status"], "SKIPPED_BY_USER")
        self.assertEqual(summary["taxonomy_version"], "a_share_sw_l1_v2026_01")
        self.assertEqual(summary["sector_count"], 31)
        self.assertEqual(summary["reading_layer_count"], 3)
        self.assertEqual(summary["standard_brief_module_count"], 7)
        self.assertEqual(summary["event_dimension_count"], 6)
        self.assertEqual(summary["initial_themes"], ["semiconductor", "robotics", "power_energy"])
        self.assertEqual(summary["benchmark_competitor"], "ChatGPT Scheduled Tasks")
        self.assertTrue(summary["two_layer_enforced"])
        self.assertFalse(summary["extension_default_enabled"])
        self.assertEqual(summary["max_posts_per_run"], 2)
        self.assertEqual(summary["codex_model"], "gpt-6.3-astra")

        fp_1 = v4_contracts.v4_contract_fingerprint()
        fp_2 = v4_contracts.v4_contract_fingerprint()
        self.assertEqual(fp_1, fp_2)
        self.assertEqual(summary["fingerprint"], fp_1)
        self.assertRegex(fp_1, r"^[0-9a-f]{64}$")

        # Fingerprint must reflect changes in V4 contract values, including high-precision Decimal perturbations
        v4_obj = v4_contracts.load_v4_contract()
        v4_alt = replace(v4_obj, baseline_commit="deadbee")
        self.assertNotEqual(v4_contracts.v4_contract_fingerprint(v4_contract=v4_alt), fp_1)

        bm_mut = dict(v4_obj.benchmark_blind_test)
        bm_mut["stage2_min_relative_lift"] = Decimal("0.150000000000000001")
        v4_dec_alt = replace(v4_obj, benchmark_blind_test=MappingProxyType(bm_mut))
        self.assertNotEqual(v4_contracts.v4_contract_fingerprint(v4_contract=v4_dec_alt), fp_1)

        # Fingerprint must bind full upstream V2 and V3 frozen contracts (e.g. V2 missing_reason_code, V3 name_zh)
        v2_con = v2_contracts.load_v2_contract()
        v2_tax = v2_contracts.load_v2_taxonomy()
        v3_con = v3_contracts.load_v3_extension_contract(v2_contract=v2_con, v2_taxonomy=v2_tax)

        v2_alt_formulas = list(v2_con.formula_definitions)
        v2_alt_formulas[0] = replace(v2_alt_formulas[0], missing_reason_code="tampered_reason_code")
        v2_alt = replace(v2_con, formula_definitions=tuple(v2_alt_formulas))
        self.assertNotEqual(
            v4_contracts.v4_contract_fingerprint(
                v4_contract=v4_obj, v2_taxonomy=v2_tax, v2_contract=v2_alt, v3_contract=v3_con
            ),
            fp_1,
        )

        v3_alt_formulas = list(v3_con.formula_definitions)
        v3_alt_formulas[0] = replace(v3_alt_formulas[0], name_zh="篡改后的公式名称")
        v3_alt = replace(v3_con, formula_definitions=tuple(v3_alt_formulas))
        self.assertNotEqual(
            v4_contracts.v4_contract_fingerprint(
                v4_contract=v4_obj, v2_taxonomy=v2_tax, v2_contract=v2_con, v3_contract=v3_alt
            ),
            fp_1,
        )

        # Frozen dataclass with slots=True and nested MappingProxyType must reject runtime mutation
        with self.assertRaises(TypeError):
            vars(v4_obj)
        with self.assertRaises(AttributeError):
            v4_obj.baseline_commit = "deadbee"  # type: ignore[misc]
        with self.assertRaises(TypeError):
            v4_obj.capabilities["broker_allowed"] = True  # type: ignore[index]
        with self.assertRaises(TypeError):
            v4_obj.benchmark_blind_test["weights"]["info_delta_unique"] = 99  # type: ignore[index]
        with self.assertRaises(TypeError):
            v4_obj.benchmark_blind_test["score_anchors"]["0"] = "tampered"  # type: ignore[index]

        # CLI JSON output check
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = v4_contracts.main(["validate", "--json"])
        self.assertEqual(rc, 0)
        cli_doc = json.loads(buf.getvalue())
        self.assertEqual(cli_doc["status"], "OK")
        self.assertEqual(cli_doc["fingerprint"], fp_1)

        # Repository document alignment checks
        bp4_text = BLUEPRINT_V4_PATH.read_text(encoding="utf-8")
        self.assertIn("市场情报与盘后研究系统蓝图 v4", bp4_text)
        self.assertIn("Frozen at Stage 0", bp4_text)
        self.assertIn("FROZEN_AT_V3_1", bp4_text)
        self.assertIn("SKIPPED_BY_USER", bp4_text)
        self.assertIn("ChatGPT Scheduled Tasks", bp4_text)
        self.assertIn("半导体", bp4_text)
        self.assertIn("机器人", bp4_text)
        self.assertIn("电力/能源", bp4_text)
        self.assertIn("Score = 3A + 3N + 2P + B", bp4_text)
        self.assertIn("gpt-6.3-astra", bp4_text)
        self.assertIn("missing_or_severely_misleading", bp4_text)
        self.assertIn("N/A", bp4_text)

        agents_text = AGENTS_PATH.read_text(encoding="utf-8")
        self.assertIn("BLUEPRINT_V4.md", agents_text)
        self.assertIn("BLUEPRINT_V3.md", agents_text)
        self.assertIn("BLUEPRINT_V2.md", agents_text)
        self.assertIn("FROZEN_AT_V3_1", agents_text)
        self.assertIn("SKIPPED_BY_USER", agents_text)
        self.assertIn("gpt-6.3-astra", agents_text)
        self.assertIn("personal_graded_signals_allowed = true", agents_text)
        self.assertIn("constituent_watchlist_observe_only_allowed = true", agents_text)
        self.assertIn("Historical V1 / P4 Archive", agents_text)

        readme_text = README_PATH.read_text(encoding="utf-8")
        self.assertIn("BLUEPRINT_V4.md", readme_text)
        self.assertIn("FROZEN_AT_V3_1", readme_text)
        self.assertIn("SKIPPED_BY_USER", readme_text)
        self.assertIn("ChatGPT Scheduled Tasks", readme_text)
        self.assertIn("market_intelligence.v4_contracts validate --json", readme_text)
        self.assertIn("validate_v2_contracts", readme_text)
        self.assertNotIn("market_intelligence.v2_contracts validate --json", readme_text)

        status_text = DELIVERY_STATUS_PATH.read_text(encoding="utf-8")
        self.assertIn("V4 Stage Delivery Track", status_text)
        self.assertIn("V4-S0", status_text)
        self.assertIn("FROZEN_AT_V3_1", status_text)
        self.assertIn("SKIPPED_BY_USER", status_text)
        self.assertIn("9036f76", status_text)
        self.assertIn(fp_1, status_text)
        self.assertIn("Half-Year Actual", status_text)
        self.assertIn("Full-Year Actual", status_text)

    def test_v4_contract_negative_red_lines_rejected(self):
        base_v4 = V4_CONTRACT_PATH.read_text(encoding="utf-8")
        huge_int = "1" + ("0" * 310)
        mutations = [
            ('baseline_commit = "9036f76"', 'baseline_commit = "deadbee"'),
            ('v3_freeze_status = "FROZEN_AT_V3_1"', 'v3_freeze_status = "V3_ENGINEERING_CLOSED"'),
            ('v3_live_5day_window_status = "SKIPPED_BY_USER"', 'v3_live_5day_window_status = "PASSED"'),
            ("personal_local_research_only = true", "personal_local_research_only = false"),
            ("public_or_paid_advisory_allowed = false", "public_or_paid_advisory_allowed = true"),
            ("two_layer_architecture_enforced = true", "two_layer_architecture_enforced = false"),
            ("personal_directional_extension_default_enabled = false", "personal_directional_extension_default_enabled = true"),
            ("constituent_individual_signals_allowed = false", "constituent_individual_signals_allowed = true"),
            ("broker_allowed = false", "broker_allowed = true"),
            ("order_execution_allowed = false", "order_execution_allowed = true"),
            ("portfolio_control_allowed = false", "portfolio_control_allowed = true"),
            ("vps_deployment_allowed = false", "vps_deployment_allowed = true"),
            ("telegram_delivery_allowed = false", "telegram_delivery_allowed = true"),
            ("kospi_sp500_allowed = false", "kospi_sp500_allowed = true"),
            ("sec_edgar_allowed = false", "sec_edgar_allowed = true"),
            ("pdf_fulltext_scraping_allowed = false", "pdf_fulltext_scraping_allowed = true"),
            ("captcha_or_login_bypass_allowed = false", "captcha_or_login_bypass_allowed = true"),
            ("heavy_state_machine_allowed = false", "heavy_state_machine_allowed = true"),
            ("multi_round_llm_debate_allowed = false", "multi_round_llm_debate_allowed = true"),
            ("vector_or_graph_db_at_start_allowed = false", "vector_or_graph_db_at_start_allowed = true"),
            ("computer_use_in_daily_autopilot_allowed = false", "computer_use_in_daily_autopilot_allowed = true"),
            ("intraday_or_premarket_in_v4_allowed = false", "intraday_or_premarket_in_v4_allowed = true"),
            ("core_zero_dependency_on_extension = true", "core_zero_dependency_on_extension = false"),
            ("forbid_extension_reverse_pollution = true", "forbid_extension_reverse_pollution = false"),
            ("forbid_holdings_hiding_counterevidence = true", "forbid_holdings_hiding_counterevidence = false"),
            ("benchmark_evaluates_core_only = true", "benchmark_evaluates_core_only = false"),
            ("forbid_l1_l5_in_claim_grade = true", "forbid_l1_l5_in_claim_grade = false"),
            ("forbid_post_close_explaining_intraday = true", "forbid_post_close_explaining_intraday = false"),
            ("require_single_snapshot_three_layer_render = true", "require_single_snapshot_three_layer_render = false"),
            ("forbid_separate_llm_generations_per_layer = true", "forbid_separate_llm_generations_per_layer = false"),
            ("forbid_raw_index_and_ranking_tables = true", "forbid_raw_index_and_ranking_tables = false"),
            ("allow_empty_license_set = false", "allow_empty_license_set = true"),
            ('default_unknown_license = "deny"', 'default_unknown_license = "allow"'),
            ("forbid_pre_event_price_runup_as_consensus = true", "forbid_pre_event_price_runup_as_consensus = false"),
            ("forbid_missing_data_coerced_to_d = true", "forbid_missing_data_coerced_to_d = false"),
            # Market state hysteresis & anomaly rules (P1-05)
            ("turnover_share_is_activity_proxy_only = true", "turnover_share_is_activity_proxy_only = false"),
            ('hysteresis_cold_start_group = "non_strong"', 'hysteresis_cold_start_group = "strong"'),
            ("hysteresis_midband_holds_prior_group = true", "hysteresis_midband_holds_prior_group = false"),
            ("state_confirm_consecutive_sessions = 2", "state_confirm_consecutive_sessions = 1"),
            ("missing_data_breaks_confirm_streak = true", "missing_data_breaks_confirm_streak = false"),
            ("unconfirmed_before_first_confirm = true", "unconfirmed_before_first_confirm = false"),
            (
                "immediate_downgrade_requires_two_session_reconfirm = true",
                "immediate_downgrade_requires_two_session_reconfirm = false",
            ),
            ("anomaly_turnover_baseline_sessions = 5", "anomaly_turnover_baseline_sessions = 3"),
            ("anomaly_turnover_surge_max_r5_pct = 0.0", "anomaly_turnover_surge_max_r5_pct = 1.0"),
            ("anomaly_shrinking_turnover_min_r5_pct = 1.0", "anomaly_shrinking_turnover_min_r5_pct = 0.0"),
            ("anomaly_breadth_requires_full_universe = true", "anomaly_breadth_requires_full_universe = false"),
            ("anomaly_stop_on_invalid_denominator = true", "anomaly_stop_on_invalid_denominator = false"),
            # Events 6D rules (P1-05)
            ("credibility_min_for_radar = 2", "credibility_min_for_radar = 0"),
            ("forbid_low_credibility_auto_upgrade = true", "forbid_low_credibility_auto_upgrade = false"),
            ("forbid_zero_a_share_relevance_in_radar = true", "forbid_zero_a_share_relevance_in_radar = false"),
            ("forbid_surprise_score_without_benchmark = true", "forbid_surprise_score_without_benchmark = false"),
            ("long_term_calendar_cutoff_days = 7", "long_term_calendar_cutoff_days = 373"),
            (
                "disable_t_plus_1_when_next_trading_day_exceeds_7d = true",
                "disable_t_plus_1_when_next_trading_day_exceeds_7d = false",
            ),
            ("forbid_fabricating_uncertain_event_date = true", "forbid_fabricating_uncertain_event_date = false"),
            ("forbid_cross_bucket_compensation = true", "forbid_cross_bucket_compensation = false"),
            ("weight_user_focus_relevance = 2", "weight_user_focus_relevance = 0"),
            ("max_bucket_score = 27", "max_bucket_score = 30"),
            (
                'tie_breaker_order = ["event_time_asc", "stable_event_id_asc"]',
                'tie_breaker_order = ["stable_event_id_asc", "event_time_asc"]',
            ),
            (
                "require_non_empty_report_period_for_cross_period_merge = true",
                "require_non_empty_report_period_for_cross_period_merge = false",
            ),
            # Strict theme sector mapping freeze (P1-01): unknown, valid-but-mismatched, missing, extra, reordered
            ('semiconductor = ["SW_ELECTRONICS"]', 'semiconductor = ["SW_UNKNOWN_SECTOR"]'),
            ('semiconductor = ["SW_ELECTRONICS"]', 'semiconductor = ["SW_COAL"]'),
            ('robotics = ["SW_MACHINERY", "SW_COMPUTER", "SW_AUTO"]', 'robotics = ["SW_MACHINERY", "SW_COMPUTER"]'),
            (
                'robotics = ["SW_MACHINERY", "SW_COMPUTER", "SW_AUTO"]',
                'robotics = ["SW_AUTO", "SW_COMPUTER", "SW_MACHINERY"]',
            ),
            (
                'power_energy = ["SW_UTILITIES", "SW_POWER_EQUIP", "SW_COAL", "SW_PETROCHEM"]',
                'power_energy = ["SW_UTILITIES", "SW_POWER_EQUIP", "SW_COAL", "SW_PETROCHEM", "SW_BANK"]',
            ),
            # Storage & forced dual-review triggers (P1-05)
            ("preserve_v1_v2_v3_readonly = true", "preserve_v1_v2_v3_readonly = false"),
            ("max_posts_per_run = 2", "max_posts_per_run = 5"),
            ("failed_request_counts_toward_posts = true", "failed_request_counts_toward_posts = false"),
            ("forbid_splitting_runs_to_bypass_budget = true", "forbid_splitting_runs_to_bypass_budget = false"),
            ("shadow_default_llm_posts = 0", "shadow_default_llm_posts = 1"),
            ("forced_dual_review_z_excludes_current_day = true", "forced_dual_review_z_excludes_current_day = false"),
            (
                "forced_dual_review_skip_z_on_zero_std_or_short_history = true",
                "forced_dual_review_skip_z_on_zero_std_or_short_history = false",
            ),
            ('  "major_policy_or_earnings_cross_conclusion",\n', ""),
            ("reviewer_independent_of_analyst_reasoning = true", "reviewer_independent_of_analyst_reasoning = false"),
            ("reviewer_cannot_upgrade = true", "reviewer_cannot_upgrade = false"),
            (
                "degrade_high_risk_on_review_failure_or_budget_exhausted = true",
                "degrade_high_risk_on_review_failure_or_budget_exhausted = false",
            ),
            # Judgments & evaluation (P1-05)
            ("forbid_indefinite_extension = true", "forbid_indefinite_extension = false"),
            (
                "forbid_cherry_picking_on_evidence_conflict = true",
                "forbid_cherry_picking_on_evidence_conflict = false",
            ),
            ("separate_event_logic_price_verification = true", "separate_event_logic_price_verification = false"),
            ("correction_uses_m3_supersedes_chain = true", "correction_uses_m3_supersedes_chain = false"),
            ("event_type_promotion_min_samples = 30", "event_type_promotion_min_samples = 5"),
            ("event_type_promotion_min_companies = 10", "event_type_promotion_min_companies = 2"),
            ("promotion_attention_only = true", "promotion_attention_only = false"),
            ("min_bucket_samples_for_stats = 15", "min_bucket_samples_for_stats = 5"),
            # Benchmark scoring anchors, acceptance & precision boundaries (P1-02 & P1-04)
            ('baseline_competitor = "ChatGPT Scheduled Tasks"', 'baseline_competitor = "Weak Mock Bot"'),
            ("freeze_formal_version_during_window = true", "freeze_formal_version_during_window = false"),
            (
                "new_capabilities_shadow_only_during_window = true",
                "new_capabilities_shadow_only_during_window = false",
            ),
            ("score_scale_min = 0", "score_scale_min = 1"),
            (
                'na_dimension_policy = "exclude_and_renormalize_shared_weights"',
                'na_dimension_policy = "treat_na_as_full_score"',
            ),
            ("forbid_asymmetric_na_scoring = true", "forbid_asymmetric_na_scoring = false"),
            ("tie_counts_as_win = false", "tie_counts_as_win = true"),
            (
                "separate_subjective_and_objective_records = true",
                "separate_subjective_and_objective_records = false",
            ),
            ("missing_submission_utility_score = 0", "missing_submission_utility_score = 50"),
            ("forbid_pass_with_invalid_pairs = true", "forbid_pass_with_invalid_pairs = false"),
            ("use_cumulative_numerator_denominator = true", "use_cumulative_numerator_denominator = false"),
            ("forbid_empty_denominator_pass = true", "forbid_empty_denominator_pass = false"),
            ("forbid_zero_baseline_score_pass = true", "forbid_zero_baseline_score_pass = false"),
            (
                'unqualified_or_empty_denominator_status = "indeterminate"',
                'unqualified_or_empty_denominator_status = "pass"',
            ),
            ("stage1_screening_days = 8", "stage1_screening_days = 3"),
            ("stage1_min_win_days = 5", "stage1_min_win_days = 2"),
            ("stage1_hard_stop_max_win_days = 3", "stage1_hard_stop_max_win_days = 0"),
            ("stage2_required_qualified_pairs = 20", "stage2_required_qualified_pairs = 18"),
            ("stage2_min_relative_lift = 0.15", "stage2_min_relative_lift = 0.01"),
            ("stage2_min_relative_lift = 0.15", "stage2_min_relative_lift = 0.150000000000000001"),
            ("stage2_min_fact_traceability = 1.0", "stage2_min_fact_traceability = 1.0000000000005"),
            ("stage2_min_invalidation_coverage = 1.0", "stage2_min_invalidation_coverage = nan"),
            ("stage2_max_repeat_rate = 0.10", "stage2_max_repeat_rate = inf"),
            ("stage2_min_relative_lift = 0.15", f"stage2_min_relative_lift = {huge_int}"),
            ("stage1_screening_days = 8", f"stage1_screening_days = {huge_int}"),
            ('"2" = "partial_below_basic"', '"2" = "tampered_anchor"'),
            ('"4" = "useful_clear_and_mostly_verified"\n', ""),
            ("info_delta_unique = 25", "info_delta_unique = 40"),
            ('codex_model = "gpt-6.3-astra"', 'codex_model = "gpt-6.2-sol"'),
            ('codex_reasoning_effort = "ultra"', 'codex_reasoning_effort = "low"'),
            ('codex_service_tier = "default"', 'codex_service_tier = "fast"'),
            ("forbid_fast_tier = true", "forbid_fast_tier = false"),
            ("weekend_report_forbid_concatenating_dailies = true", "weekend_report_forbid_concatenating_dailies = false"),
            ('external_subdir = "v4"', 'external_subdir = " v4 "'),
        ]
        for idx, (old, new) in enumerate(mutations):
            self.assertIn(old, base_v4, f"Target snippet missing for mutation #{idx}: {old}")
            mutated = base_v4.replace(old, new, 1)
            path = self._write_temp_toml(f"v4_bad_{idx}.toml", mutated)
            with self.assertRaises(Invalid, msg=f"Mutation #{idx} ({old} -> {new}) must fail"):
                v4_contracts.load_v4_contract(path)

    def test_malformed_non_utf8_huge_int_cli_error_and_v1_v2_v3_isolation(self):
        with self.assertRaises(Invalid):
            v4_contracts.load_v4_contract(self.tmp_dir / "missing.toml")

        bad_utf8 = self.tmp_dir / "non_utf8.toml"
        bad_utf8.write_bytes(b"\xff\xfe\x00\x00")
        with self.assertRaises(Invalid):
            v4_contracts.load_v4_contract(bad_utf8)

        bad_toml = self._write_temp_toml("bad_syntax.toml", "[meta\nbroken = true\n")
        with self.assertRaises(Invalid):
            v4_contracts.load_v4_contract(bad_toml)

        # Unexpected extra section rejected
        base_v4 = V4_CONTRACT_PATH.read_text(encoding="utf-8")
        extra_sec = self._write_temp_toml("extra_sec.toml", base_v4 + "\n[rogue_section]\nx = 1\n")
        with self.assertRaises(Invalid):
            v4_contracts.load_v4_contract(extra_sec)

        # CLI returns exit code 1 with structured JSON error on invalid contract (malformed & 310-digit int)
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = v4_contracts.main(["validate", "--contract", str(bad_toml), "--json"])
        self.assertEqual(rc, 1)
        err_doc = json.loads(buf.getvalue())
        self.assertEqual(err_doc["status"], "ERROR")
        self.assertIn("v4_contract_malformed", err_doc["error"])

        huge_int_path = self._write_temp_toml(
            "huge_int_cli.toml",
            base_v4.replace("stage2_min_relative_lift = 0.15", f"stage2_min_relative_lift = 1{'0' * 310}", 1),
        )
        buf_huge = io.StringIO()
        with redirect_stdout(buf_huge):
            rc_huge = v4_contracts.main(["validate", "--contract", str(huge_int_path), "--json"])
        self.assertEqual(rc_huge, 1)
        err_huge = json.loads(buf_huge.getvalue())
        self.assertEqual(err_huge["status"], "ERROR")
        self.assertIn("stage2_min_relative_lift", err_huge["error"])

        # Upstream V1/V2/V3 frozen invariants remain completely untouched
        self.assertEqual(v2_contracts.validate_v2_contracts()["contract_version"], "v2.0")
        self.assertEqual(v3_contracts.validate_v3_contracts()["contract_version"], "v3.0")
        with self.assertRaises(Invalid):
            research.safe_text("建议买入", "claim")


if __name__ == "__main__":
    unittest.main()
