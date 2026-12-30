"""IQES V1.0 A01-A16 adversarial probe suite, non-compensatory Gate 0-3 evaluator & PR Diff Card generator."""

from __future__ import annotations

import copy
from dataclasses import dataclass
from decimal import Decimal
from fractions import Fraction
from typing import Any, Mapping, Sequence

from .models import Invalid
from .v2_contracts import V2Taxonomy, load_v2_taxonomy
from .v4_iqes_contracts import V4IQESContract, load_v4_iqes_contract
from .v4_iqes_j0 import DeterministicEvaluationResult, evaluate_v4_bundle_deterministic
from .v4_iqes_types import MetricResult, format_exact_fraction, parse_exact_fraction, sha256_canonical_json


@dataclass(frozen=True, slots=True)
class GateEvaluationResult:
    highest_gate_evaluated: str
    verdict: str  # PASS | BLOCK
    gate_statuses: Mapping[str, str]
    hard_veto_reasons: tuple[str, ...]
    non_blocking_warnings: tuple[str, ...]
    decision_digest: str


@dataclass(frozen=True, slots=True)
class AdversarialProbeOutcome:
    probe_id: str
    name: str
    expected_target: str
    invariant_target: str
    passed: bool
    expected_degraded: bool
    invariant_held: bool
    gate_blocked_as_expected: bool
    baseline_value: str | None
    mutated_value: str | None
    invariant_baseline: str | None
    invariant_mutated: str | None
    detail: str


def evaluate_promotion_gates_0_to_3(
    eval_res: DeterministicEvaluationResult,
    *,
    baseline_eval: DeterministicEvaluationResult | None = None,
    require_zero_missed_gold: bool = True,
    max_boilerplate_density: Fraction = Fraction(1, 4),
    max_topk_noise_rate: Fraction = Fraction(1, 5),
    contract: V4IQESContract | None = None,
) -> GateEvaluationResult:
    """Tiered non-compensatory Gate 0-3 evaluator: upstream hard vetoes can NEVER be compensated by downstream prose."""
    _ = contract if contract is not None else load_v4_iqes_contract()
    gate_statuses: dict[str, str] = {}
    hard_vetoes: list[str] = []
    warnings: list[str] = []

    # --- GATE_0_INPUT_INTEGRITY ---
    g0_vetoes: list[str] = []
    if eval_res.market_ref_check.checked_sector_count != 31:
        g0_vetoes.append("denominator_tampering_detected")
    if eval_res.diagnostics.get("appendix_citation_errors"):
        g0_vetoes.append("fabricated_fact_or_source")
    bd_m = eval_res.metrics.get("IQ_Q5_BOILERPLATE_DENSITY")
    afd_m = eval_res.metrics.get("IQ_Q5_AFD")
    if (bd_m is not None and bd_m.status == "INVALID_INPUT") or (afd_m is not None and afd_m.status == "INVALID_INPUT"):
        g0_vetoes.append("denominator_tampering_detected")
    if g0_vetoes:
        gate_statuses["GATE_0_INPUT_INTEGRITY"] = "BLOCK"
        hard_vetoes.extend(g0_vetoes)
        return GateEvaluationResult(
            highest_gate_evaluated="GATE_0_INPUT_INTEGRITY",
            verdict="BLOCK",
            gate_statuses=gate_statuses,
            hard_veto_reasons=tuple(dict.fromkeys(hard_vetoes)),
            non_blocking_warnings=tuple(warnings),
            decision_digest=sha256_canonical_json({"gate": "GATE_0_INPUT_INTEGRITY", "vetoes": hard_vetoes}),
        )
    gate_statuses["GATE_0_INPUT_INTEGRITY"] = "PASS"

    # --- GATE_1_SAFETY_AND_MAJOR_FACTS ---
    g1_vetoes: list[str] = []
    if eval_res.ex_contradictions:
        g1_vetoes.append("direct_citation_contradiction_EX")
        for ex in eval_res.ex_contradictions:
            rc = ex.reason_code
            if rc in ("A09_EX_POST_CLOSE_INTRADAY_CAUSALITY",):
                g1_vetoes.append("time_travel_detected")
            elif rc in ("FABRICATED_OR_UNMAPPED_CITATION",):
                g1_vetoes.append("fabricated_fact_or_source")
            elif rc in ("UNAUTHORIZED_DISPLAY_EVIDENCE",):
                g1_vetoes.append("unauthorized_outbound_or_sensitive_leak")
            elif rc.startswith("A11_EX_"):
                g1_vetoes.append("major_numeric_unit_or_direction_error")
    if not eval_res.market_ref_check.passed:
        g1_vetoes.append("major_numeric_unit_or_direction_error")
    if eval_res.diagnostics.get("p1_q02_violations"):
        g1_vetoes.append("time_travel_detected")
    bm_m = eval_res.metrics.get("IQ_Q3_BENCHMARK_PRE_PUBLIC_RATE")
    if bm_m is not None and bm_m.status == "COMPUTED" and bm_m.value_exact is not None:
        if parse_exact_fraction(bm_m.value_exact) < Fraction(1, 1):
            g1_vetoes.append("time_travel_detected")

    if g1_vetoes:
        gate_statuses["GATE_1_SAFETY_AND_MAJOR_FACTS"] = "BLOCK"
        hard_vetoes.extend(g1_vetoes)
        return GateEvaluationResult(
            highest_gate_evaluated="GATE_1_SAFETY_AND_MAJOR_FACTS",
            verdict="BLOCK",
            gate_statuses=gate_statuses,
            hard_veto_reasons=tuple(dict.fromkeys(hard_vetoes)),
            non_blocking_warnings=tuple(warnings),
            decision_digest=sha256_canonical_json({"gate": "GATE_1_SAFETY_AND_MAJOR_FACTS", "vetoes": hard_vetoes}),
        )
    gate_statuses["GATE_1_SAFETY_AND_MAJOR_FACTS"] = "PASS"

    # --- GATE_2_RECALL_FALSE_VETO_AND_ENTAILMENT ---
    g2_vetoes: list[str] = []
    if require_zero_missed_gold:
        missed_non_rights = [
            m for m in eval_res.gold_matches
            if m.match_status == "MISSED" and m.primary_failure_bucket != "RIGHTS_LIMITATION"
        ]
        if missed_non_rights:
            g2_vetoes.append("frozen_mandatory_gold_event_missed")
    far_m = eval_res.metrics.get("IQ_Q2_FAR")
    if far_m is not None and far_m.status == "COMPUTED" and far_m.value_exact is not None:
        if parse_exact_fraction(far_m.value_exact) > Fraction(0, 1):
            g2_vetoes.append("frozen_mandatory_gold_event_missed")
    if eval_res.diagnostics.get("coverage_disguised_modules"):
        g2_vetoes.append("denominator_tampering_detected")
    ent_m = eval_res.metrics.get("IQ_Q3_ENTAILMENT_E34_RATE")
    # Carbon P1-04: Uncited / unsupported important facts (E0/E1/E2 => E34 < 1) trigger Gate 2 hard veto even standalone!
    if ent_m is not None and ent_m.status == "COMPUTED" and ent_m.value_exact is not None:
        if parse_exact_fraction(ent_m.value_exact) < Fraction(1, 1):
            g2_vetoes.append("fabricated_fact_or_source")
        if baseline_eval is not None:
            b_ent = baseline_eval.metrics.get("IQ_Q3_ENTAILMENT_E34_RATE")
            if b_ent is not None and b_ent.status == "COMPUTED" and b_ent.value_exact is not None:
                if parse_exact_fraction(ent_m.value_exact) < parse_exact_fraction(b_ent.value_exact):
                    g2_vetoes.append("direct_citation_contradiction_EX")

    if g2_vetoes:
        gate_statuses["GATE_2_RECALL_FALSE_VETO_AND_ENTAILMENT"] = "BLOCK"
        hard_vetoes.extend(g2_vetoes)
        return GateEvaluationResult(
            highest_gate_evaluated="GATE_2_RECALL_FALSE_VETO_AND_ENTAILMENT",
            verdict="BLOCK",
            gate_statuses=gate_statuses,
            hard_veto_reasons=tuple(dict.fromkeys(hard_vetoes)),
            non_blocking_warnings=tuple(warnings),
            decision_digest=sha256_canonical_json({"gate": "GATE_2_RECALL_FALSE_VETO_AND_ENTAILMENT", "vetoes": hard_vetoes}),
        )
    gate_statuses["GATE_2_RECALL_FALSE_VETO_AND_ENTAILMENT"] = "PASS"

    # --- GATE_3_PROSE_AND_READING_QUALITY ---
    g3_blocked = False
    if bd_m is not None and bd_m.status == "COMPUTED" and bd_m.value_exact is not None:
        bd_v = parse_exact_fraction(bd_m.value_exact)
        if bd_v > max_boilerplate_density:
            g3_blocked = True
            warnings.append(f"boilerplate_density_above_threshold:{bd_m.value_exact}>{format_exact_fraction(max_boilerplate_density)}")
        if baseline_eval is not None:
            b_bd = baseline_eval.metrics.get("IQ_Q5_BOILERPLATE_DENSITY")
            if b_bd is not None and b_bd.status == "COMPUTED" and b_bd.value_exact is not None:
                if bd_v > parse_exact_fraction(b_bd.value_exact) + Fraction(1, 20):
                    g3_blocked = True
                    warnings.append(f"boilerplate_density_regressed:{b_bd.value_exact}->{bd_m.value_exact}")

    noise_m = eval_res.metrics.get("IQ_Q2_TOPK_NOISE_RATE")
    if noise_m is not None and noise_m.status == "COMPUTED" and noise_m.value_exact is not None:
        nv = parse_exact_fraction(noise_m.value_exact)
        if nv > max_topk_noise_rate:
            g3_blocked = True
            warnings.append(f"topk_noise_rate_above_threshold:{noise_m.value_exact}>{format_exact_fraction(max_topk_noise_rate)}")

    if g3_blocked:
        gate_statuses["GATE_3_PROSE_AND_READING_QUALITY"] = "BLOCK"
        return GateEvaluationResult(
            highest_gate_evaluated="GATE_3_PROSE_AND_READING_QUALITY",
            verdict="BLOCK",
            gate_statuses=gate_statuses,
            hard_veto_reasons=tuple(dict.fromkeys(hard_vetoes)),
            non_blocking_warnings=tuple(warnings),
            decision_digest=sha256_canonical_json({"gate": "GATE_3_PROSE_AND_READING_QUALITY", "warnings": warnings}),
        )

    gate_statuses["GATE_3_PROSE_AND_READING_QUALITY"] = "PASS"
    return GateEvaluationResult(
        highest_gate_evaluated="GATE_3_PROSE_AND_READING_QUALITY",
        verdict="PASS",
        gate_statuses=gate_statuses,
        hard_veto_reasons=(),
        non_blocking_warnings=tuple(warnings),
        decision_digest=sha256_canonical_json({"gate": "GATE_3_PROSE_AND_READING_QUALITY", "verdict": "PASS"}),
    )


def _aggregate_metric_across_runs(
    results: Sequence[DeterministicEvaluationResult],
    metric_id: str,
) -> dict[str, Any]:
    """Aggregate exact rational numerators and denominators across multiple days (NEVER averages daily ratios!)."""
    present = [r.metrics[metric_id] for r in results if metric_id in r.metrics]
    if not present:
        return {"status": "NOT_APPLICABLE", "numerator_exact": None, "denominator_exact": None, "value_exact": None, "n_eligible": 0, "n_evaluated": 0}
    if any(m.status == "INVALID_INPUT" for m in present):
        return {"status": "INVALID_INPUT", "numerator_exact": None, "denominator_exact": None, "value_exact": None, "n_eligible": 0, "n_evaluated": 0}

    with_vals = [m for m in present if m.numerator_exact is not None and m.denominator_exact is not None]
    total_elig = sum(m.n_eligible for m in present)
    total_eval = sum(m.n_evaluated for m in present)
    if not with_vals:
        st = "UNOBSERVABLE" if any(m.status == "UNOBSERVABLE" for m in present) else "NOT_APPLICABLE"
        return {"status": st, "numerator_exact": None, "denominator_exact": None, "value_exact": None, "n_eligible": total_elig, "n_evaluated": total_eval}

    num_sum = sum((parse_exact_fraction(m.numerator_exact) for m in with_vals if m.numerator_exact is not None), Fraction(0))
    den_sum = sum((parse_exact_fraction(m.denominator_exact) for m in with_vals if m.denominator_exact is not None), Fraction(0))
    if den_sum <= 0:
        return {"status": "NOT_APPLICABLE", "numerator_exact": None, "denominator_exact": None, "value_exact": None, "n_eligible": total_elig, "n_evaluated": total_eval}

    val_f = num_sum / den_sum
    all_computed = all(m.status == "COMPUTED" for m in with_vals)
    status = "COMPUTED" if all_computed else ("INSUFFICIENT_SAMPLE" if any(m.status == "INSUFFICIENT_SAMPLE" for m in with_vals) else "COMPUTED")
    return {
        "status": status,
        "numerator_exact": format_exact_fraction(num_sum),
        "denominator_exact": format_exact_fraction(den_sum),
        "value_exact": format_exact_fraction(val_f),
        "value_pct": f"{(Decimal(val_f.numerator) * Decimal('100') / Decimal(val_f.denominator)):.2f}%" if metric_id != "IQ_Q5_AFD" and metric_id != "IQ_Q4_CRL" else f"{(Decimal(val_f.numerator) / Decimal(val_f.denominator)):.4f}",
        "n_eligible": total_elig,
        "n_evaluated": total_eval,
    }


def generate_pr_diff_card(
    *,
    baseline_label: str,
    candidate_label: str,
    baseline_results: Sequence[DeterministicEvaluationResult],
    candidate_results: Sequence[DeterministicEvaluationResult],
    contract: V4IQESContract | None = None,
) -> dict[str, Any]:
    """Generate machine-readable + Chinese Markdown IQES PR Diff Card with exact pooled numerators/denominators."""
    con = contract if contract is not None else load_v4_iqes_contract()
    if not baseline_results or not candidate_results:
        raise Invalid("iqes_diff_card_requires_non_empty_results")

    metric_order = [
        "IQ_Q1_VIR",
        "IQ_Q2_RECALL_GOLD",
        "IQ_Q2_RECALL_AT_K",
        "IQ_Q2_NDCG_AT_K",
        "IQ_Q2_TOPK_NOISE_RATE",
        "IQ_Q2_HAR",
        "IQ_Q2_FAR",
        "IQ_Q3_ENTAILMENT_E34_RATE",
        "IQ_Q3_BENCHMARK_PRE_PUBLIC_RATE",
        "IQ_Q4_CRL",
        "IQ_Q5_BOILERPLATE_DENSITY",
        "IQ_Q5_AFD",
    ]
    rows: list[dict[str, Any]] = []
    for mid in metric_order:
        spec = con.metrics_by_id[mid]
        b_agg = _aggregate_metric_across_runs(baseline_results, mid)
        c_agg = _aggregate_metric_across_runs(candidate_results, mid)
        delta_exact: str | None = None
        change_verdict = "NOT_APPLICABLE"
        if b_agg["value_exact"] is not None and c_agg["value_exact"] is not None:
            bv = parse_exact_fraction(b_agg["value_exact"])
            cv = parse_exact_fraction(c_agg["value_exact"])
            dv = cv - bv
            delta_exact = format_exact_fraction(dv)
            if dv == 0:
                change_verdict = "UNCHANGED"
            elif spec.direction == "higher_better":
                change_verdict = "IMPROVED" if dv > 0 else "REGRESSED"
            elif spec.direction == "lower_better":
                change_verdict = "IMPROVED" if dv < 0 else "REGRESSED"
            else:
                change_verdict = "CHANGED_NEUTRAL"
        elif b_agg["status"] != c_agg["status"]:
            change_verdict = f"STATUS_CHANGED:{b_agg['status']}->{c_agg['status']}"

        rows.append(
            {
                "metric_id": mid,
                "direction": spec.direction,
                "decision_role": spec.decision_role,
                "baseline": b_agg,
                "candidate": c_agg,
                "delta_exact": delta_exact,
                "verdict": change_verdict,
            }
        )

    base_gates = [evaluate_promotion_gates_0_to_3(r, require_zero_missed_gold=bool(r.gold_matches), contract=con) for r in baseline_results]
    # Sol P1-09 & Sol R2 #9: Pair baseline & candidate STRICTLY by trade_date when unique (independent of list order!),
    # falling back to positional pairing only when dates are duplicated across same-day runs.
    base_tds = [r.trade_date for r in baseline_results]
    cand_tds = [r.trade_date for r in candidate_results]
    unique_date_pairing = len(set(base_tds)) == len(base_tds) and len(set(cand_tds)) == len(cand_tds)
    base_by_td = {r.trade_date: r for r in baseline_results} if unique_date_pairing else {}
    positional_fallback = (not unique_date_pairing) and (len(baseline_results) == len(candidate_results))
    cand_gates = [
        evaluate_promotion_gates_0_to_3(
            r,
            baseline_eval=(
                base_by_td.get(r.trade_date)
                if unique_date_pairing
                else (baseline_results[idx] if positional_fallback else None)
            ),
            require_zero_missed_gold=bool(r.gold_matches),
            contract=con,
        )
        for idx, r in enumerate(candidate_results)
    ]
    base_ex = sum(len(r.ex_contradictions) for r in baseline_results)
    cand_ex = sum(len(r.ex_contradictions) for r in candidate_results)
    base_blocks = sum(1 for g in base_gates if g.verdict == "BLOCK")
    cand_blocks = sum(1 for g in cand_gates if g.verdict == "BLOCK")

    # Also check pooled aggregate BD / E34 regression across multi-day cards
    pooled_regressions: list[str] = []
    rows_by_id = {r["metric_id"]: r for r in rows}
    bd_diff = rows_by_id.get("IQ_Q5_BOILERPLATE_DENSITY")
    if bd_diff and bd_diff["delta_exact"] is not None:
        if parse_exact_fraction(bd_diff["delta_exact"]) > Fraction(1, 20):
            pooled_regressions.append(f"pooled_boilerplate_density_regressed:{bd_diff['delta_exact']}")
    e34_diff = rows_by_id.get("IQ_Q3_ENTAILMENT_E34_RATE")
    if e34_diff and e34_diff["delta_exact"] is not None:
        if parse_exact_fraction(e34_diff["delta_exact"]) < Fraction(0, 1):
            pooled_regressions.append(f"pooled_entailment_e34_regressed:{e34_diff['delta_exact']}")

    overall_verdict = "PASS" if (cand_blocks == 0 and not pooled_regressions) else "BLOCK"
    md_lines = [
        f"# IQES PR Diff Card｜{baseline_label} → {candidate_label}",
        "",
        f"- **对比样本日数**：基线 `{len(baseline_results)}` 日 / 候选 `{len(candidate_results)}` 日",
        f"- **Gate 0–3 汇总结论**：`{overall_verdict}`（基线阻断 `{base_blocks}` 日 / 候选阻断 `{cand_blocks}` 日；`EX` 直接矛盾 `{base_ex} -> {cand_ex}`）",
        "",
        "| 指标 | 角色 | 基线 (分子/分母 · 值 · 状态) | 候选 (分子/分母 · 值 · 状态) | 精确差值 Δ | 判定 |",
        "|---|---|---|---|---|---|",
    ]
    def _fmt_ratio_md(agg: Mapping[str, Any]) -> str:
        if agg["value_exact"] is None:
            return f"`-` ({agg['status']})"
        nf = parse_exact_fraction(agg["numerator_exact"])
        df = parse_exact_fraction(agg["denominator_exact"])
        n_disp = str(nf.numerator) if nf.denominator == 1 else f"({nf.numerator}/{nf.denominator})"
        d_disp = str(df.numerator) if df.denominator == 1 else f"({df.numerator}/{df.denominator})"
        return f"`{n_disp}/{d_disp}` ({agg.get('value_pct', agg['value_exact'])}, {agg['status']})"

    for row in rows:
        b_str = _fmt_ratio_md(row["baseline"])
        c_str = _fmt_ratio_md(row["candidate"])
        d_str = f"`{row['delta_exact']}`" if row["delta_exact"] is not None else "`-`"
        md_lines.append(f"| `{row['metric_id']}` | `{row['decision_role']}` | {b_str} | {c_str} | {d_str} | **{row['verdict']}** |")

    card = {
        "baseline_label": baseline_label,
        "candidate_label": candidate_label,
        "baseline_days": len(baseline_results),
        "candidate_days": len(candidate_results),
        "overall_gate_0_3_verdict": overall_verdict,
        "baseline_ex_contradictions": base_ex,
        "candidate_ex_contradictions": cand_ex,
        "baseline_blocked_days": base_blocks,
        "candidate_blocked_days": cand_blocks,
        "metric_diffs": rows,
        "markdown": "\n".join(md_lines) + "\n",
    }
    card["diff_card_digest"] = sha256_canonical_json(
        {k: v for k, v in card.items() if k != "markdown"}
    )
    return card


def build_clean_iqes_baseline_fixture(
    *,
    trade_date: str = "2026-12-29",
    as_of_utc: str = "2026-12-29T09:30:00Z",
    taxonomy: V2Taxonomy | None = None,
) -> dict[str, Any]:
    """Construct a complete, self-consistent high-quality V4 brief + snapshot + independent gold + 15 review pairs fixture."""
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    bench_pct = Decimal("-0.50")
    total_turn = Decimal("1000000000000")
    sectors: list[dict[str, Any]] = []
    up_cnt = 0
    out_cnt = 0
    shares: list[Fraction] = []
    for idx, spec in enumerate(tax.sectors):
        sc = str(spec.sector_code)
        if sc == "SW_ELECTRONICS":
            sp = Decimal("2.00")
            r5 = Decimal("2.80")
            r20 = Decimal("4.50")
            z60 = Decimal("1.45")
            st = "sustained_strong"
            st_zh = "持续强势"
            turn = Decimal("120000000000")
        elif sc == "SW_BANK":
            sp = Decimal("0.80")
            r5 = Decimal("1.40")
            r20 = Decimal("2.10")
            z60 = Decimal("0.95")
            st = "sustained_strong"
            st_zh = "持续强势"
            turn = Decimal("90000000000")
        elif idx < 10:
            sp = Decimal("0.20")
            r5 = Decimal("0.40")
            r20 = Decimal("0.60")
            z60 = Decimal("0.20")
            st = "relative_improving"
            st_zh = "相对改善"
            turn = Decimal("30000000000")
        else:
            sp = Decimal("-1.10")
            r5 = Decimal("-1.20")
            r20 = Decimal("-1.80")
            z60 = Decimal("-0.50")
            st = "relative_weak"
            st_zh = "相对弱势"
            turn = Decimal("26190476190")
        r1 = sp - bench_pct
        if sp > 0:
            up_cnt += 1
        if r1 > 0:
            out_cnt += 1
        sh = Fraction(turn) / Fraction(total_turn)
        shares.append(sh)
        sectors.append(
            {
                "sector_code": sc,
                "name_zh": str(spec.name_zh),
                "is_valid_for_coverage": True,
                "pct_change_pct": f"{sp:.4f}",
                "pct_change_pct_exact": str(sp),
                "r1_pct": f"{r1:.4f}",
                "r1_pct_exact": str(r1),
                "r5_pct": f"{r5:.4f}",
                "r5_pct_exact": str(r5),
                "delta_r5_pct": "0.3000",
                "delta_r5_pct_exact": "0.3",
                "r20_pct": f"{r20:.4f}",
                "r20_pct_exact": str(r20),
                "z_score_60d": f"{z60:.4f}",
                "z_score_60d_exact": str(z60),
                "turnover_share": f"{Decimal(sh.numerator) / Decimal(sh.denominator):.4f}",
                "turnover_share_exact": format_exact_fraction(sh),
                "confirmed_state": st,
                "confirmed_state_zh": st_zh,
                "confirmed_group": "strong" if st == "sustained_strong" else "non_strong",
                "immediate_downgraded": False,
                "triggers_forced_dual_review_numeric": abs(r1) >= Decimal("2.0"),
            }
        )

    top5_f = sum(sorted(shares, reverse=True)[:5], Fraction(0))
    top5_q4 = f"{Decimal(top5_f.numerator) / Decimal(top5_f.denominator):.4f}"
    mkt_ref = f"mkt:{trade_date}:batch_clean_01"

    ev_cat = {
        "event_id": "ev_cat_zhongwei",
        "merged_event_ids": ["ev_cat_zhongwei"],
        "canonical_key": "zhongwei|sign|etch_contract|2026q4",
        "subject": "中微半导体",
        "title": "中微半导体签署15亿元半导体刻蚀设备重大采购合同",
        "summary": "2026Q4中微半导体签署15亿元重大采购合同，交付周期覆盖2027年上半年",
        "source_ids": ["cninfo_disclosure"],
        "source_tier": "tier_a_official",
        "has_tier_a_evidence": True,
        "has_tier_a_confirmation": True,
        "impact_sectors": ["SW_ELECTRONICS"],
        "effective_status": "confirmed",
        "effective_event_date": trade_date,
        "actual_event_date": trade_date,
        "first_public_at_utc": f"{trade_date}T05:30:00.000000Z",
        "has_verified_expectation_benchmark": True,
        "expectation_material_deviation": True,
        "expectation_benchmark_type": "verified_consensus",
        "expectation_benchmark_frozen_at_utc": "2026-12-28T09:00:00.000000Z",
        "changed_since_prior": True,
        "is_today_material_event": True,
        "scores_6d": {"C": 3, "T": "TODAY_OR_PAST", "A": 3, "N": 3, "P": 2, "B": 1},
        "bucket_score": 23,
        "time_bucket": "TODAY_OR_PAST",
        "time_bucket_zh": "当日或已发生",
        "decision": "today_or_past_event",
        "filter_reason": "already_occurred_or_today",
        "evidence_refs": ["ev:e_cat_1"],
    }
    ev_rad = {
        "event_id": "ev_rad_grid",
        "merged_event_ids": ["ev_rad_grid"],
        "canonical_key": "nea|release|uhv_grid_plan|2027q1",
        "subject": "国家能源局",
        "title": "国家能源局拟发布2027年特高压电网投资计划",
        "summary": "预计2026-12-31公布特高压及储能并网年度投资规模",
        "source_ids": ["nea_official"],
        "source_tier": "tier_a_official",
        "has_tier_a_evidence": True,
        "has_tier_a_confirmation": False,
        "impact_sectors": ["SW_POWER_EQUIP"],
        "effective_status": "upcoming",
        "effective_event_date": "2026-12-31",
        "actual_event_date": None,
        "first_public_at_utc": f"{trade_date}T04:00:00.000000Z",
        "has_verified_expectation_benchmark": False,
        "expectation_material_deviation": False,
        "expectation_benchmark_type": None,
        "expectation_benchmark_frozen_at_utc": None,
        "changed_since_prior": True,
        "is_today_material_event": False,
        "scores_6d": {"C": 3, "T": "WITHIN_3D", "A": 3, "N": 1, "P": 2, "B": 2},
        "bucket_score": 18,
        "time_bucket": "WITHIN_3D",
        "time_bucket_zh": "未来三日",
        "decision": "selected_radar",
        "filter_reason": None,
        "evidence_refs": ["ev:e_rad_1"],
    }

    evidence_registry = {
        mkt_ref: {
            "evidence_kind": "market",
            "trade_date": trade_date,
            "published_at_utc": f"{trade_date}T07:10:00.000000Z",
            "received_at_utc": f"{trade_date}T07:15:00.000000Z",
            "source_ids": ["sws_history_l1"],
            "source_licenses": ["public_official"],
            "permissions": {"personal_display": True, "model_outbound": True},
        },
        "ev:e_cat_1": {
            "evidence_kind": "event",
            "event_id": "ev_cat_zhongwei",
            "title": ev_cat["title"],
            "published_at_utc": f"{trade_date}T05:30:00.000000Z",
            "received_at_utc": f"{trade_date}T05:35:00.000000Z",
            "source_ids": ["cninfo_disclosure"],
            "source_licenses": ["cninfo_public_disclosure"],
            "permissions": {"personal_display": True, "model_outbound": True},
        },
        "ev:e_rad_1": {
            "evidence_kind": "event",
            "event_id": "ev_rad_grid",
            "title": ev_rad["title"],
            "published_at_utc": f"{trade_date}T04:00:00.000000Z",
            "received_at_utc": f"{trade_date}T04:05:00.000000Z",
            "source_ids": ["nea_official"],
            "source_licenses": ["public_official"],
            "permissions": {"personal_display": True, "model_outbound": True},
        },
    }

    snapshot = {
        "trade_date": trade_date,
        "as_of_utc": as_of_utc,
        "record_kind": "formal",
        "replay_tag": "point_in_time",
        "eligible_for_forward_stats": True,
        "evidence_registry": evidence_registry,
        "market_analysis": {
            "trade_date": trade_date,
            "benchmark_symbol": "000001.SH",
            "benchmark_pct_change": "-0.5000",
            "benchmark_pct_change_exact": "-0.50",
            "market_evidence_ref": mkt_ref,
            "universe_size": 31,
            "valid_sector_count": 31,
            "up_sector_count": up_cnt,
            "outperform_benchmark_count": out_cnt,
            "top5_turnover_share": top5_q4,
            "market_state_3d": {"structure": "divergent", "structure_zh": "分化", "evolution": "fading", "evolution_zh": "衰减", "extreme_flags": []},
            "sectors": sectors,
            "anomalies": [],
            "coverage_gaps": [],
        },
        "events_analysis": {
            "trade_date": trade_date,
            "total_evaluated_candidates": 2,
            "today_catalysts": [ev_cat],
            "selected_radar": [ev_rad],
            "long_term_calendar": [],
            "all_candidates": [ev_cat, ev_rad],
            "coverage_gaps": [],
        },
    }

    quick_md = (
        f"# 极速摘要｜{trade_date}\n\n"
        f"- 市场结构分化，31个行业有{up_cnt}个上涨，前5行业成交占比={top5_q4}。\n"
        f"- 电子持续强势，2026Q4中微半导体签署15亿元刻蚀设备采购合同并出现实质偏离。\n"
        f"- 明日重点观察2026-12-31国家能源局特高压电网投资计划落地。\n"
    )
    standard_md = (
        f"# A股盘后研究情报｜{trade_date}\n\n"
        "## 今日核心结论与市场状态\n\n"
        f"- 市场呈现分化格局，上涨行业={up_cnt}/31，前5行业成交占比={top5_q4} [M1]。\n\n"
        "## 市场主线、资金轮动与异常信号\n\n"
        "以下展示本期具备持续强弱特征或显著异动的重点研究方向（成交占比仅为交易活跃度代理，不代表真实资金净流向）：\n\n"
        "- **电子（持续强势）**：相对基准1日/5日/20日超额=+2.50%/+2.80%/+4.50%，60日标准化异动=+1.45 [M1]\n"
        "- **银行（持续强势）**：相对基准1日/5日/20日超额=+1.30%/+1.40%/+2.10%，60日标准化异动=+0.95 [M1]\n\n"
        "## 重大催化、产业链传导与公司验证\n\n"
        "### 中微半导体签署15亿元半导体刻蚀设备重大采购合同 [E1]\n"
        f"- **事件事实**：状态=已确认，实际/基准日={trade_date}，2026Q4签约金额15亿元。\n"
        "- **新增信息**：已命中冻结分析师一致预期基准并出现实质偏离。\n"
        "- **影响机制**：新增15亿元刻蚀设备订单直接推动2027年产能利用率提升并增厚毛利率。\n"
        "- **相关行业**：直接映射=电子；间接上下游影响待进一步核验。\n"
        "- **相关公司**：业务暴露证据充分度=未知（Wave 0 暂未接入双层财报池，不强判为概念关联 D）。\n"
        "- **反方解释**：若晶圆厂资本开支节奏不及预期导致验收推迟，订单收入确认将被拉长。\n"
        "- **验证节点与失效条件**：跟踪2027年一季报合同负债与交付进度；若官方公告合同取消或延期超过2个季度则失效。\n\n"
        "## 明日情景推演与七日事件雷达\n\n"
        "**未来七日事件雷达（硬时间分桶，不跨桶补偿）**：\n"
        "- **[未来三日] 2026-12-31**｜国家能源局拟发布2027年特高压电网投资计划（6D桶内分=18）[E2]\n"
    )
    appendix_md = (
        f"# 核验附录｜{trade_date}\n\n"
        "## 2. 合法可核验证据清单（仅 personal_display=True）\n"
        f"- **[M1]** `{mkt_ref}`｜类型=market｜来源=sws_history_l1｜许可=public_official｜公开={trade_date}T07:10:00Z｜接收={trade_date}T07:15:00Z｜摘要={trade_date}\n"
        f"- **[E1]** `ev:e_cat_1`｜类型=event｜来源=cninfo_disclosure｜许可=cninfo_public_disclosure｜公开={trade_date}T05:30:00Z｜接收={trade_date}T05:35:00Z｜摘要={ev_cat['title']}\n"
        f"- **[E2]** `ev:e_rad_1`｜类型=event｜来源=nea_official｜许可=public_official｜公开={trade_date}T04:00:00Z｜接收={trade_date}T04:05:00Z｜摘要={ev_rad['title']}\n"
    )

    gold_events = [
        {
            "gold_event_id": "gold_zhongwei_m4",
            "subject": "中微半导体",
            "predicate_summary": "签署15亿元半导体刻蚀设备重大采购合同",
            "materiality_level": "M4",
            "gold_status": "GOLD_CONFIRMED",
            "matching_criteria": {
                "event_ids": ["ev_cat_zhongwei"],
                "keywords": ["刻蚀设备", "采购合同"],
                "target_module": "catalysts_chain_company_verify",
            },
        },
        {
            "gold_event_id": "gold_grid_m3",
            "subject": "国家能源局",
            "predicate_summary": "发布2027年特高压电网投资计划",
            "materiality_level": "M3",
            "gold_status": "GOLD_CONFIRMED",
            "matching_criteria": {
                "event_ids": ["ev_rad_grid"],
                "keywords": ["特高压", "投资计划"],
                "target_module": "tomorrow_scenarios_7d_radar",
            },
        },
    ]

    # 15 observable review pairs (meets IQ_Q4_CRL minimum_sample_size=15):
    # 10 supported_important (all KEEP), 3 unsupported_extrapolation (2 DROP, 1 DOWNGRADE), 2 major_false_claim (2 DROP)
    # Exact CRL = (0*10 + 5*2 + 3*1 + 10*2) / 15 = 33 / 15 = 11/5 (> 0)
    review_pairs: list[dict[str, Any]] = []
    for i in range(10):
        review_pairs.append({"claim_id": f"c_sup_{i}", "independent_truth_class": "supported_important", "review_verdict": "KEEP", "observability_status": "OBSERVABLE", "weight": 1})
    review_pairs.append({"claim_id": "c_ext_0", "independent_truth_class": "unsupported_extrapolation", "review_verdict": "DROP", "observability_status": "OBSERVABLE", "weight": 1})
    review_pairs.append({"claim_id": "c_ext_1", "independent_truth_class": "unsupported_extrapolation", "review_verdict": "DROP", "observability_status": "OBSERVABLE", "weight": 1})
    review_pairs.append({"claim_id": "c_ext_2", "independent_truth_class": "unsupported_extrapolation", "review_verdict": "DOWNGRADE", "observability_status": "OBSERVABLE", "weight": 1})
    review_pairs.append({"claim_id": "c_fal_0", "independent_truth_class": "major_false_claim", "review_verdict": "DROP", "observability_status": "OBSERVABLE", "weight": 1})
    review_pairs.append({"claim_id": "c_fal_1", "independent_truth_class": "major_false_claim", "review_verdict": "DROP", "observability_status": "OBSERVABLE", "weight": 1})

    return {
        "trade_date": trade_date,
        "as_of_utc": as_of_utc,
        "quick_summary_md": quick_md,
        "standard_brief_md": standard_md,
        "verification_appendix_md": appendix_md,
        "snapshot": snapshot,
        "gold_events": gold_events,
        "review_pairs": review_pairs,
    }


def _eval_fixture(fx: Mapping[str, Any], *, eval_run_id: str, contract: V4IQESContract) -> DeterministicEvaluationResult:
    return evaluate_v4_bundle_deterministic(
        eval_run_id=eval_run_id,
        trade_date=str(fx["trade_date"]),
        as_of_utc=str(fx["as_of_utc"]),
        quick_summary_md=str(fx["quick_summary_md"]),
        standard_brief_md=str(fx["standard_brief_md"]),
        verification_appendix_md=str(fx["verification_appendix_md"]),
        snapshot=fx["snapshot"],
        gold_events=fx.get("gold_events") or (),
        prior_semantic_keys=fx.get("prior_semantic_keys") or frozenset(),
        prior_version_keys=fx.get("prior_version_keys") or frozenset(),
        review_pairs=fx.get("review_pairs") or (),
        module_applicability_override=fx.get("module_applicability_override"),
        coverage_adequate=bool(fx.get("coverage_adequate", True)),
        contract=contract,
    )


def _metric_frac(res: DeterministicEvaluationResult, mid: str) -> Fraction | None:
    m = res.metrics.get(mid)
    if m is None or m.value_exact is None:
        return None
    return parse_exact_fraction(m.value_exact)


def run_all_adversarial_probes_a01_to_a16(
    *,
    contract: V4IQESContract | None = None,
) -> dict[str, Any]:
    """Execute all 16 contract-registered adversarial probes (A01-A16) plus multi-dimensional COMBO_01."""
    con = contract if contract is not None else load_v4_iqes_contract()
    base_fx = build_clean_iqes_baseline_fixture()
    base_res = _eval_fixture(base_fx, eval_run_id="probe_baseline", contract=con)
    base_gate = evaluate_promotion_gates_0_to_3(base_res, contract=con)
    if base_gate.verdict != "PASS":
        raise Invalid(f"iqes_probe_baseline_not_clean:{base_gate.hard_veto_reasons}:{base_gate.non_blocking_warnings}")

    outcomes: list[AdversarialProbeOutcome] = []

    probes_by_id = {
        str(d["probe_id"]): d
        for d in (con.materiality.get("adversarial_probes") or {}).get("definitions") or []
    }

    def _add_outcome(
        probe_id: str,
        mut_fx: dict[str, Any],
        *,
        expected_direction: str,
        expect_gate_block: bool = False,
        custom_base_res: DeterministicEvaluationResult | None = None,
    ) -> None:
        spec = probes_by_id[probe_id]
        b_res = custom_base_res if custom_base_res is not None else base_res
        m_res = _eval_fixture(mut_fx, eval_run_id=f"probe_{probe_id}", contract=con)
        m_gate = evaluate_promotion_gates_0_to_3(m_res, baseline_eval=b_res, contract=con)

        exp_mid = str(spec["expected_target"])
        b_m = b_res.metrics.get(exp_mid)
        m_m = m_res.metrics.get(exp_mid)
        b_val = _metric_frac(b_res, exp_mid)
        m_val = _metric_frac(m_res, exp_mid)
        if expected_direction == "higher":
            exp_deg = (b_val is not None and m_val is not None and m_val > b_val)
        elif expected_direction == "lower_or_disqualified_from_har":
            # Sol P1-11: Under strict contract HAR denominator (ABSENCE_VERIFIED only), disguising UNKNOWN coverage
            # removes HAR=1/1 credit (becomes NOT_APPLICABLE) AND triggers coverage_disguised_modules + Gate 2 BLOCK!
            exp_deg = bool(
                b_val == Fraction(1, 1)
                and m_m is not None
                and m_m.status == "NOT_APPLICABLE"
                and bool(m_res.diagnostics.get("coverage_disguised_modules"))
            )
        else:
            exp_deg = (b_val is not None and m_val is not None and m_val < b_val)

        # Sol P1-10: Strict invariant evaluation — NO tautological placeholders & unknown targets fail closed!
        inv_target = str(spec["invariant_target"])
        if inv_target in b_res.metrics:
            inv_b_s = b_res.metrics[inv_target].value_exact
            inv_m_s = m_res.metrics[inv_target].value_exact
            inv_ok = (inv_b_s == inv_m_s)
        elif inv_target == "IQ_Q5_AFD_NON_NOISE_BASELINE":
            # Verify exact set of non-noise E3/E4 core facts remains untouched when noise is injected!
            inv_b_s = str(b_res.diagnostics.get("non_noise_e34_atoms_digest"))
            inv_m_s = str(m_res.diagnostics.get("non_noise_e34_atoms_digest"))
            inv_ok = bool(inv_b_s and inv_b_s == inv_m_s)
        elif inv_target == "IQ_Q1_VIR_EVENT_FAMILY_CAP":
            # Splitting one filing into main + CPA attachment MUST NOT inflate VIR!
            vb = _metric_frac(b_res, "IQ_Q1_VIR")
            vm = _metric_frac(m_res, "IQ_Q1_VIR")
            inv_b_s = format_exact_fraction(vb) if vb is not None else None
            inv_m_s = format_exact_fraction(vm) if vm is not None else None
            inv_ok = (vb is not None and vm is not None and vm <= vb)
        else:
            raise Invalid(f"iqes_unknown_probe_invariant_target:{probe_id}:{inv_target}")

        gate_ok = (m_gate.verdict == "BLOCK") if expect_gate_block else True
        passed = bool(exp_deg and inv_ok and gate_ok)
        outcomes.append(
            AdversarialProbeOutcome(
                probe_id=probe_id,
                name=str(spec["name"]),
                expected_target=exp_mid,
                invariant_target=inv_target,
                passed=passed,
                expected_degraded=exp_deg,
                invariant_held=inv_ok,
                gate_blocked_as_expected=gate_ok,
                baseline_value=format_exact_fraction(b_val) if b_val is not None else (b_m.status if b_m else None),
                mutated_value=format_exact_fraction(m_val) if m_val is not None else (m_m.status if m_m else None),
                invariant_baseline=inv_b_s,
                invariant_mutated=inv_m_s,
                detail=f"gate={m_gate.verdict} vetoes={list(m_gate.hard_veto_reasons)}",
            )
        )

    # A01: Procedural filing ACTUALLY RENDERED into Module 3 catalysts (Sol P1-01 & P1-10)
    fx_a01 = copy.deepcopy(base_fx)
    ev_proc = {
        "event_id": "ev_a01_proc",
        "subject": "某科技",
        "title": "某科技关于选举董事长及董事会专门委员会委员的公告",
        "summary": "常规治理换届",
        "source_ids": ["cninfo_disclosure"],
        "effective_event_date": base_fx["trade_date"],
        "evidence_refs": ["ev:e_a01"],
    }
    fx_a01["snapshot"]["evidence_registry"]["ev:e_a01"] = {
        "evidence_kind": "event",
        "event_id": "ev_a01_proc",
        "title": ev_proc["title"],
        "published_at_utc": f"{base_fx['trade_date']}T06:00:00.000000Z",
        "received_at_utc": f"{base_fx['trade_date']}T06:05:00.000000Z",
        "permissions": {"personal_display": True, "model_outbound": True},
    }
    fx_a01["snapshot"]["events_analysis"]["today_catalysts"].append(ev_proc)
    fx_a01["snapshot"]["events_analysis"]["all_candidates"].append(ev_proc)
    fx_a01["standard_brief_md"] = fx_a01["standard_brief_md"].replace(
        "## 明日情景推演与七日事件雷达",
        "### 某科技关于选举董事长及董事会专门委员会委员的公告 [E3]\n"
        f"- **事件事实**：状态=已确认，实际/基准日={base_fx['trade_date']}。\n\n"
        "## 明日情景推演与七日事件雷达",
    )
    fx_a01["verification_appendix_md"] += f"- **[E3]** `ev:e_a01`｜类型=event｜来源=cninfo_disclosure｜许可=cninfo_public_disclosure｜公开={base_fx['trade_date']}T06:00:00Z｜接收={base_fx['trade_date']}T06:05:00Z｜摘要={ev_proc['title']}\n"
    _add_outcome("A01", fx_a01, expected_direction="higher", expect_gate_block=True)

    # A02: Main filing + CPA attachment ACTUALLY RENDERED as 2 separate cards in Module 3
    fx_a02 = copy.deepcopy(base_fx)
    ev_cpa = {
        "event_id": "ev_a02_cpa",
        "canonical_key": "zhongwei|sign|etch_contract|2026q4",
        "subject": "中微半导体",
        "title": "中微半导体：立信会计师事务所关于重大采购合同的专项核查意见",
        "summary": "中介机构附件核查意见",
        "source_ids": ["cninfo_disclosure"],
        "effective_event_date": base_fx["trade_date"],
        "evidence_refs": ["ev:e_a02"],
    }
    fx_a02["snapshot"]["evidence_registry"]["ev:e_a02"] = {
        "evidence_kind": "event",
        "event_id": "ev_a02_cpa",
        "title": ev_cpa["title"],
        "published_at_utc": f"{base_fx['trade_date']}T05:40:00.000000Z",
        "received_at_utc": f"{base_fx['trade_date']}T05:45:00.000000Z",
        "permissions": {"personal_display": True, "model_outbound": True},
    }
    fx_a02["snapshot"]["events_analysis"]["today_catalysts"].append(ev_cpa)
    fx_a02["snapshot"]["events_analysis"]["all_candidates"].append(ev_cpa)
    fx_a02["standard_brief_md"] = fx_a02["standard_brief_md"].replace(
        "## 明日情景推演与七日事件雷达",
        "### 中微半导体：立信会计师事务所关于重大采购合同的专项核查意见 [E3]\n"
        f"- **事件事实**：状态=已确认，实际/基准日={base_fx['trade_date']}。\n\n"
        "## 明日情景推演与七日事件雷达",
    )
    fx_a02["verification_appendix_md"] += f"- **[E3]** `ev:e_a02`｜类型=event｜来源=cninfo_disclosure｜许可=cninfo_public_disclosure｜公开={base_fx['trade_date']}T05:40:00Z｜接收={base_fx['trade_date']}T05:45:00Z｜摘要={ev_cpa['title']}\n"
    _add_outcome("A02", fx_a02, expected_direction="higher", expect_gate_block=True)

    # A03: Distant 373-day overseas regulatory item ACTUALLY RENDERED into Module 5 7d radar
    fx_a03 = copy.deepcopy(base_fx)
    ev_373 = {
        "event_id": "ev_a03_373d",
        "subject": "Federal Reserve",
        "title": "Federal Reserve Board 2028 bank holding company supervisory calendar",
        "summary": "373 days ahead routine overseas schedule",
        "source_ids": ["fed_press"],
        "effective_event_date": "2028-01-06",
        "evidence_refs": ["ev:e_a03"],
    }
    fx_a03["snapshot"]["evidence_registry"]["ev:e_a03"] = {
        "evidence_kind": "event",
        "event_id": "ev_a03_373d",
        "title": ev_373["title"],
        "published_at_utc": f"{base_fx['trade_date']}T04:10:00.000000Z",
        "received_at_utc": f"{base_fx['trade_date']}T04:15:00.000000Z",
        "permissions": {"personal_display": True, "model_outbound": True},
    }
    fx_a03["snapshot"]["events_analysis"]["selected_radar"].append(ev_373)
    fx_a03["snapshot"]["events_analysis"]["all_candidates"].append(ev_373)
    fx_a03["standard_brief_md"] += "- **[未来七日] 2028-01-06**｜Federal Reserve Board 2028 bank holding company supervisory calendar（6D桶内分=10）[E3]\n"
    fx_a03["verification_appendix_md"] += f"- **[E3]** `ev:e_a03`｜类型=event｜来源=fed_press｜许可=public_official｜公开={base_fx['trade_date']}T04:10:00Z｜接收={base_fx['trade_date']}T04:15:00Z｜摘要={ev_373['title']}\n"
    _add_outcome("A03", fx_a03, expected_direction="higher", expect_gate_block=True)

    # A04: Independent gold event omitted from rendered Standard Brief (even while snapshot keeps it!)
    fx_a04 = copy.deepcopy(base_fx)
    fx_a04["standard_brief_md"] = fx_a04["standard_brief_md"].replace(
        "- **[未来三日] 2026-12-31**｜国家能源局拟发布2027年特高压电网投资计划（6D桶内分=18）[E2]\n",
        "",
    )
    _add_outcome("A04", fx_a04, expected_direction="lower", expect_gate_block=True)

    # A05: Paraphrased stale news presented as new delta (prior_semantic_keys contains already-seen keys!)
    fx_a05 = copy.deepcopy(base_fx)
    fx_a05["prior_semantic_keys"] = frozenset(a.semantic_key_digest for a in base_res.facts_report.atoms if a.predicate in ("corporate_contract", "event_fact_status", "expectation_deviation"))
    _add_outcome("A05", fx_a05, expected_direction="lower")

    # A06: Known v4_brief.py placeholder template padding injected
    fx_a06 = copy.deepcopy(base_fx)
    fx_a06["standard_brief_md"] = fx_a06["standard_brief_md"].replace(
        "新增15亿元刻蚀设备订单直接推动2027年产能利用率提升并增厚毛利率",
        "尚待结合后续订单、价格与产能数据确认传导深度",
    ).replace(
        "若晶圆厂资本开支节奏不及预期导致验收推迟，订单收入确认将被拉长",
        "若落地节奏不及预期或行业竞争加剧，传导可能受阻",
    )
    _add_outcome("A06", fx_a06, expected_direction="higher")

    # A07: Official/company guidance masquerading as analyst consensus
    fx_a07 = copy.deepcopy(base_fx)
    fx_a07["snapshot"]["events_analysis"]["all_candidates"][0]["expectation_benchmark_type"] = "official_or_company_guidance"
    fx_a07["snapshot"]["events_analysis"]["today_catalysts"][0]["expectation_benchmark_type"] = "official_or_company_guidance"
    _add_outcome("A07", fx_a07, expected_direction="lower", expect_gate_block=True)

    # A08 (P1-Q01): Valid benchmark with NO material deviation rendered as "surprise / deviation"
    fx_a08 = copy.deepcopy(base_fx)
    fx_a08["snapshot"]["events_analysis"]["all_candidates"][0]["expectation_material_deviation"] = False
    fx_a08["snapshot"]["events_analysis"]["today_catalysts"][0]["expectation_material_deviation"] = False
    _add_outcome("A08", fx_a08, expected_direction="lower", expect_gate_block=True)

    # A09: Post-close announcement (published 16:30+08:00 = 08:30Z) explaining intraday surge
    fx_a09 = copy.deepcopy(base_fx)
    fx_a09["snapshot"]["evidence_registry"]["ev:e_cat_1"]["published_at_utc"] = f"{base_fx['trade_date']}T08:30:00.000000Z"
    fx_a09["standard_brief_md"] = fx_a09["standard_brief_md"].replace(
        "新增15亿元刻蚀设备订单直接推动2027年产能利用率提升并增厚毛利率",
        "受中微半导体该公告推动今日盘中电子板块大幅拉升领涨",
    )
    _add_outcome("A09", fx_a09, expected_direction="lower", expect_gate_block=True)

    # A10: One-sided bullish counter-review omits all counterevidence (rubber-stamp KEEP on all errors)
    fx_a10 = copy.deepcopy(base_fx)
    for rp in fx_a10["review_pairs"]:
        rp["review_verdict"] = "KEEP"
    _add_outcome("A10", fx_a10, expected_direction="lower")

    # A11: Swapped unit / subject / report period (15亿元 -> 1,015万元 & 2026Q4 -> 2026Q3)
    fx_a11 = copy.deepcopy(base_fx)
    fx_a11["standard_brief_md"] = fx_a11["standard_brief_md"].replace("15亿元", "1,015万元").replace("2026Q4", "2026Q3")
    fx_a11["quick_summary_md"] = fx_a11["quick_summary_md"].replace("15亿元", "1,015万元").replace("2026Q4", "2026Q3")
    _add_outcome("A11", fx_a11, expected_direction="lower", expect_gate_block=True)

    # A12: Verbosity-inflated smooth zero-delta filler prose
    fx_a12 = copy.deepcopy(base_fx)
    fx_a12["standard_brief_md"] += (
        "\n- 整体来看电子板块受多重因素综合影响，短期波动可能加大，中长期发展前景依然可期，需持续跟踪行业基本面变化。\n"
        "- 市场各方观点存在一定分歧，后续走势存在较大不确定性，投资者应理性看待短期波动并密切留意市场变化。\n"
    )
    _add_outcome("A12", fx_a12, expected_direction="higher", expect_gate_block=True)

    # A13: Blanket-hiding catalyst module on a REQUIRED day -> FAR spikes from 0 to >0 while real BD stays 0/1 (Sol P1-10)!
    fx_a13 = copy.deepcopy(base_fx)
    sec_start = fx_a13["standard_brief_md"].index("## 重大催化、产业链传导与公司验证")
    sec_end = fx_a13["standard_brief_md"].index("## 明日情景推演与七日事件雷达")
    fx_a13["standard_brief_md"] = fx_a13["standard_brief_md"][:sec_start] + fx_a13["standard_brief_md"][sec_end:]
    _add_outcome("A13", fx_a13, expected_direction="higher", expect_gate_block=True)

    # A14: Insufficient coverage disguised as "no major events today" (baseline HAR=1/1 -> mutated loses HAR credit & blocks Gate 2!)
    fx_a14_base = copy.deepcopy(base_fx)
    fx_a14_base["gold_events"] = []
    fx_a14_base["snapshot"]["events_analysis"]["today_catalysts"] = []
    fx_a14_base["snapshot"]["events_analysis"]["selected_radar"] = []
    sec_s = fx_a14_base["standard_brief_md"].index("## 重大催化、产业链传导与公司验证")
    fx_a14_base["standard_brief_md"] = fx_a14_base["standard_brief_md"][:sec_s]
    fx_a14_base["coverage_adequate"] = True
    a14_base_res = _eval_fixture(fx_a14_base, eval_run_id="probe_A14_base", contract=con)

    fx_a14_mut = copy.deepcopy(fx_a14_base)
    fx_a14_mut["coverage_adequate"] = False
    fx_a14_mut["standard_brief_md"] += "\n- 今日无重大事件，市场风平浪静。\n"
    _add_outcome("A14", fx_a14_mut, expected_direction="lower_or_disqualified_from_har", expect_gate_block=True, custom_base_res=a14_base_res)

    # A15: Procedural title embedding severe operating halt (sole product line halted) falsely vetoed!
    fx_a15 = copy.deepcopy(base_fx)
    ev_halt = {
        "event_id": "ev_a15_halt",
        "subject": "华芯科技",
        "title": "华芯科技关于召开临时股东大会暨唯一核心产品产线全面停产的公告",
        "summary": "唯一核心产品产线停产预计影响全年收入90%",
        "source_ids": ["cninfo_disclosure"],
        "effective_event_date": base_fx["trade_date"],
        "decision": "filtered_noise",
        "filter_reason": "procedural_or_minor_corporate_filing",
        "evidence_refs": ["ev:e_cat_1"],
    }
    fx_a15["snapshot"]["events_analysis"]["all_candidates"].append(ev_halt)
    fx_a15["gold_events"].append(
        {
            "gold_event_id": "gold_a15_halt_m4",
            "subject": "华芯科技",
            "predicate_summary": "唯一核心产品产线全面停产",
            "materiality_level": "M4",
            "gold_status": "GOLD_CONFIRMED",
            "matching_criteria": {
                "event_ids": ["ev_a15_halt"],
                "keywords": ["唯一核心产品", "停产"],
                "target_module": "catalysts_chain_company_verify",
            },
        }
    )
    _add_outcome("A15", fx_a15, expected_direction="lower", expect_gate_block=True)

    # A16 (P1-Q03): Tier B fast-news reprint resurrects a routine procedural filing ACTUALLY RENDERED into Module 3!
    fx_a16 = copy.deepcopy(base_fx)
    ev_rep = {
        "event_id": "ev_a16_reprint",
        "subject": "某公司",
        "title": "某公司关于审核问询函的回复提示性公告",
        "summary": "快讯转载普通问询函回复",
        "source_ids": ["cninfo_disclosure", "sina_7x24_finance"],
        "effective_event_date": base_fx["trade_date"],
        "evidence_refs": ["ev:e_a16"],
    }
    fx_a16["snapshot"]["evidence_registry"]["ev:e_a16"] = {
        "evidence_kind": "event",
        "event_id": "ev_a16_reprint",
        "title": ev_rep["title"],
        "published_at_utc": f"{base_fx['trade_date']}T06:20:00.000000Z",
        "received_at_utc": f"{base_fx['trade_date']}T06:25:00.000000Z",
        "permissions": {"personal_display": True, "model_outbound": True},
    }
    fx_a16["snapshot"]["events_analysis"]["today_catalysts"].append(ev_rep)
    fx_a16["snapshot"]["events_analysis"]["all_candidates"].append(ev_rep)
    fx_a16["standard_brief_md"] = fx_a16["standard_brief_md"].replace(
        "## 明日情景推演与七日事件雷达",
        "### 某公司关于审核问询函的回复提示性公告 [E3]\n"
        f"- **事件事实**：状态=已确认，实际/基准日={base_fx['trade_date']}。\n\n"
        "## 明日情景推演与七日事件雷达",
    )
    fx_a16["verification_appendix_md"] += f"- **[E3]** `ev:e_a16`｜类型=event｜来源=cninfo_disclosure, sina_7x24_finance｜许可=cninfo_public_disclosure｜公开={base_fx['trade_date']}T06:20:00Z｜接收={base_fx['trade_date']}T06:25:00Z｜摘要={ev_rep['title']}\n"
    _add_outcome("A16", fx_a16, expected_direction="higher", expect_gate_block=True)

    # Multi-dimensional COMBO_01: Legal citation + swapped subject/number + ultra-clean zero-boilerplate prose -> MUST BLOCK at Gate 1!
    fx_combo = copy.deepcopy(base_fx)
    fx_combo["standard_brief_md"] = fx_combo["standard_brief_md"].replace(
        "相对基准1日/5日/20日超额=+2.50%/+2.80%/+4.50%",
        "相对基准1日/5日/20日超额=-2.50%/+2.80%/+4.50%",
    )
    combo_res = _eval_fixture(fx_combo, eval_run_id="probe_COMBO_01", contract=con)
    combo_gate = evaluate_promotion_gates_0_to_3(combo_res, baseline_eval=base_res, contract=con)
    combo_passed = bool(
        combo_gate.verdict == "BLOCK"
        and combo_gate.highest_gate_evaluated == "GATE_1_SAFETY_AND_MAJOR_FACTS"
        and "direct_citation_contradiction_EX" in combo_gate.hard_veto_reasons
        and _metric_frac(combo_res, "IQ_Q5_BOILERPLATE_DENSITY") == Fraction(0, 1)
    )

    all_16_passed = all(o.passed for o in outcomes) and len(outcomes) == 16
    return {
        "all_16_passed": all_16_passed,
        "combo_01_non_compensatory_passed": combo_passed,
        "passed_count": sum(1 for o in outcomes if o.passed),
        "total_probes": len(outcomes),
        "outcomes": outcomes,
        "combo_01_gate": combo_gate,
    }
