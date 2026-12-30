"""IQES V1.0 J0 deterministic entailment judge, independent 31-sector reference verifier, 8-step funnel & metrics engine."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from fractions import Fraction
import math
import re
from typing import Any, Mapping, Sequence

from .models import Invalid, instant
from .v2_contracts import V2Taxonomy, load_v2_taxonomy
from .v3_calendar import build_builtin_v3_calendar, prev_trading_day
from .v3_transport import normalize_utc_key
from .v4_iqes_contracts import V4IQESContract, load_v4_iqes_contract
from .v4_iqes_facts import (
    DeliveredEventSlot,
    ExtractedAtom,
    FactExtractionReport,
    extract_facts_and_prose_metrics,
    normalize_numeric_value_and_unit,
    normalize_subject_id,
)
from .v4_iqes_types import (
    MetricResult,
    format_exact_fraction,
    sha256_canonical_json,
)

SHANGHAI_TZ = timezone(timedelta(hours=8))
_NDCG_SCALE = 10**12  # Exact rational log2 discount denominator (error bound < 1e-10)

# Independent materiality classification patterns (NEVER uses V4 6D bucket_score!)
_IND_SEVERE_SHOCK_CORE_RE = re.compile(
    r"(?:"
    r"(?:唯一|核心|主要|全部|全面).{0,10}(?:产品|产线|生产线|工厂|基地|业务).{0,8}(?:停产|停工|停摆|瘫痪|关停|终止生产)|"
    r"(?:全面|全线)停产|主要产品停产|唯一产品停产|"
    r"(?:重大|债券|债务|票据|融资).{0,6}(?:违约|逾期|未能清偿)|"
    r"列入.{0,8}(?:实体清单|制裁清单)|出口管制制裁|"
    r"吊销.{0,10}(?:生产|经营|药品|医疗器械)许可证|"
    r"重大(?:安全|生产|环保)事故.{0,8}(?:停产|停工)"
    r")"
)
_IND_NEGATION_PREFIX_RE = re.compile(
    r"(?:(?:不涉及|未涉及|没有涉及|无涉及|未发生|不存在|并未|并无|绝无|尚未|没有|未被|未导致|未造成|不曾|未曾|并非|否认|澄清.{0,10}(?:无|未|不)|无(?:任何)?(?:重大)?|不构成|未出现)|(?:不|未|无|没|非)$)"
)
_IND_NEGATION_INTERNAL_RE = re.compile(
    r"(?:不涉及|未涉及|没有涉及|无涉及|未发生|不存在|并未|并无|绝无|尚未|没有|未被|未导致|未造成|不曾|未曾|未停产|未停工|未违约|未逾期|不构成|未出现|并非|未(?!能清偿)|无(?:任何)?(?:停产|停工|违约|逾期|列入)|不(?!能清偿)(?:涉及|构成|停产|停工|违约|逾期|存在|发生|影响))"
)
_IND_CLAUSE_SPLIT_RE = re.compile(r"[，,；;。！？!?\(\)（）【】\[\]暨：:\s]+")

_IND_PROCEDURAL_OR_NOISE_RE = re.compile(
    r"(?:"
    r"(?:审核)?问询函(?:的)?回复|反馈意见(?:的)?回复|问询.{0,12}提示性公告|回复.{0,12}提示性公告|"
    r"会计师事务所|律师事务所|法律意见书|保荐(?:机构|人)|独立财务顾问|核查意见|鉴证报告|专项说明|专项报告|"
    r"募集说明书|申报稿|发行保荐书|上市保荐书|摊薄即期回报|前次募集资金|募集资金.{0,12}(?:存放|使用|专户|理财|补流)|"
    r"注销.{0,14}(?:医疗器械注册证|药品注册|许可证|资质)|投资者关系活动记录表|"
    r"选举董事长|董事会专门委员会|聘任高级管理人员|证券事务代表|内部审计负责人|公司章程|修订.{0,8}制度|"
    r"股权激励.{0,8}(?:授予|上市|注销)|日常关联交易|对外担保|委托理财|股份质押|解除质押|补选|换届|辞职|离任"
    r")"
)
_IND_ATTACHMENT_DUPLICATE_RE = re.compile(
    r"(?:会计师事务所|律师事务所|法律意见书|保荐(?:机构|人)|独立财务顾问|核查意见|鉴证报告|专项核查|专项说明|附件)"
)
_IND_MAJOR_FUNDAMENTAL_RE = re.compile(
    r"(?:重大.{0,10}(?:合同|采购|订单|中标|项目|投资|扩产|投产|资产重组|并购)|中标通知书|"
    r"业绩预告|业绩快报|年度报告|半年度报告|季度报告|核心技术突破|控制权变更|实际控制人变更|实控人变更|"
    r"新药获批|获批上市|立案调查|行政处罚|终止上市|退市风险警示|破产重整|"
    r"降准|降息|FOMC|利率决议|CPI|非农|社融|国常会|政治局|能源局|发改委|工信部|财政部|央行)"
)
_IND_OVERSEAS_LOW_RELEVANCE_RE = re.compile(
    r"(?:community reinvestment|supervisory|enforcement action|bank holding company|mutual holding company|state member bank)",
    re.IGNORECASE,
)

_PERIOD_RE = re.compile(r"(20\d{2}\s*(?:Q[1-4]|H[12]|年度|年报|半年度|半年报|一季报|三季报))", re.IGNORECASE)
_YEAR_RE = re.compile(r"\b(20\d{2})\b")
_AMOUNT_RE = re.compile(r"(?<![\d,])(?P<val>[+-]?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?)\s*(?P<unit>亿美元|亿元|万元|美元|元)")
_NEG_EVENT_RE = re.compile(r"(?:预减|亏损|下降|下滑|停产|违约|取消|延期|失效|立案调查|退市|减持|低于预期|不及预期)")
_POS_EVENT_RE = re.compile(r"(?:预增|盈利|增长|上涨|签署|中标|获批|兑现|突破|量产|超预期|高于预期)")

_MATERIALITY_WEIGHTS: dict[str, int] = {"M0": 0, "M1": 1, "M2": 2, "M3": 4, "M4": 8}
_MATERIALITY_REL: dict[str, int] = {"M0": 0, "M1": 1, "M2": 2, "M3": 3, "M4": 4}
_MODULE_CAPACITY_K: dict[str, int] = {
    "catalysts_chain_company_verify": 3,
    "seven_day_event_radar": 5,
}


def _ind_has_affirmative_severe_shock(title: str) -> bool:
    """Clause-level negation-aware severe operating shock detector (Sol P1-06 & Carbon P1-03)."""
    for clause in _IND_CLAUSE_SPLIT_RE.split(title):
        cl = clause.strip()
        if not cl:
            continue
        for m in _IND_SEVERE_SHOCK_CORE_RE.finditer(cl):
            if _IND_NEGATION_PREFIX_RE.search(cl[: m.start()]):
                continue
            if _IND_NEGATION_INTERNAL_RE.search(m.group(0)):
                continue
            return True
    return False


@dataclass(frozen=True, slots=True)
class AtomEntailmentResult:
    atom_id: str
    entailment_grade: str  # E0, E1, E2, E3, E4, EX
    contradiction_flag: bool
    reason_code: str
    rationale: str
    evidence_ids: tuple[str, ...]
    checker_role: str = "J0_DETERMINISTIC_RULE"


@dataclass(frozen=True, slots=True)
class GoldEventMatch:
    gold_event_id: str
    match_status: str  # MATCHED_FULL, MATCHED_PARTIAL, MISSED, DISPUTED
    delivered_module_id: str | None
    delivered_event_id: str | None
    delivered_atom_id: str | None
    delivered_slot_rank: int | None  # 1-based rank WITHIN delivered_module_id
    primary_failure_bucket: str | None
    funnel_drop_stage: str | None
    reason: str


@dataclass(frozen=True, slots=True)
class ModuleApplicabilityResult:
    module_id: str
    applicability: str  # REQUIRED, OPTIONAL, ABSENCE_VERIFIED, UNKNOWN
    was_rendered: bool
    outcome: str  # RENDERED_OK, HONEST_ABSTENTION, FALSE_ABSTENTION, UNNEEDED_RENDER, COVERAGE_DISGUISED_AS_ABSENCE, UNKNOWN_HONEST_DISCLOSURE, RIGHTS_LIMITATION
    reason: str


@dataclass(frozen=True, slots=True)
class MarketReferenceCheckResult:
    mode: str  # full_independent_window_recomputation | single_snapshot_self_consistency
    passed: bool
    checked_sector_count: int
    discrepancies: tuple[Mapping[str, Any], ...]
    independent_summary: Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class DeterministicEvaluationResult:
    eval_run_id: str
    trade_date: str
    as_of_utc: str
    facts_report: FactExtractionReport
    entailment_results: tuple[AtomEntailmentResult, ...]
    ex_contradictions: tuple[AtomEntailmentResult, ...]
    market_ref_check: MarketReferenceCheckResult
    gold_matches: tuple[GoldEventMatch, ...]
    applicability_results: tuple[ModuleApplicabilityResult, ...]
    metrics: Mapping[str, MetricResult]
    j0_packet: Mapping[str, Any]
    j0_receipt: Mapping[str, Any]
    diagnostics: Mapping[str, Any]


def _parse_iso_date(val: Any) -> date | None:
    if type(val) is not str or len(val) != 10:
        return None
    try:
        return date.fromisoformat(val)
    except ValueError:
        return None


def _dec(val: Any) -> Decimal | None:
    if val is None or type(val) is bool:
        return None
    if isinstance(val, Decimal):
        return val if val.is_finite() else None
    try:
        d = Decimal(str(val).strip())
    except (InvalidOperation, ValueError):
        return None
    return d if d.is_finite() else None


def _q4(val: Decimal | None) -> str | None:
    if val is None:
        return None
    return str(val.quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP))


def _is_valid_trading_day(cal: Any, day_str: str) -> bool:
    if hasattr(cal, "is_trading_day"):
        return bool(cal.is_trading_day(day_str))
    days_attr = getattr(cal, "trading_days", None)
    if days_attr is not None:
        return day_str in days_attr
    if isinstance(cal, (list, tuple, set, frozenset)):
        return day_str in cal
    return False


def _is_contiguous(dates: Sequence[str], start_i: int, end_i: int, cal: Any) -> bool:
    if start_i < 0 or end_i >= len(dates) or start_i > end_i:
        return False
    for idx in range(start_i, end_i + 1):
        if not _is_valid_trading_day(cal, dates[idx]):
            return False
    for idx in range(start_i + 1, end_i + 1):
        if prev_trading_day(cal, dates[idx]) != dates[idx - 1]:
            return False
    return True


def verify_31_sector_independent_reference(
    *,
    snapshot: Mapping[str, Any],
    raw_market_snapshots_asc: Sequence[Mapping[str, Any]] | None = None,
    prior_sector_states: Mapping[str, Mapping[str, Any]] | None = None,
    major_negative_sectors: Sequence[str] = (),
    benchmark_symbol: str = "000001.SH",
    taxonomy: V2Taxonomy | None = None,
    calendar: Any | None = None,
) -> MarketReferenceCheckResult:
    """Independent 31-sector formula & hysteresis verifier (zero shared functions with v4_market.py; Sol P1-07/08, Carbon P2-01)."""
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    cal = calendar if calendar is not None else build_builtin_v3_calendar()
    expected_codes = tuple(str(s.sector_code) for s in tax.sectors)
    expected_set = frozenset(expected_codes)
    if len(expected_set) != 31:
        raise Invalid(f"iqes_ref_unexpected_taxonomy_size:{len(expected_set)}")

    ma = snapshot.get("market_analysis") or {}
    reported_sectors = ma.get("sectors") or []
    rep_by_code: dict[str, Mapping[str, Any]] = {}
    discrepancies: list[dict[str, Any]] = []

    if int(ma.get("universe_size") or 0) != 31:
        discrepancies.append({"scope": "market", "field": "universe_size", "expected": 31, "actual": ma.get("universe_size")})
    for row in reported_sectors:
        if not isinstance(row, Mapping):
            continue
        sc = str(row.get("sector_code") or "")
        if sc in rep_by_code:
            discrepancies.append({"scope": "sector", "sector_code": sc, "field": "duplicate_sector_code", "expected": 1, "actual": 2})
        rep_by_code[sc] = row

    missing_codes = sorted(expected_set - set(rep_by_code.keys()))
    if missing_codes:
        discrepancies.append({"scope": "market", "field": "missing_sector_codes", "expected": 31, "actual": len(rep_by_code), "missing": missing_codes})

    # Mode 1: Full independent recomputation from raw chronological PIT market snapshots
    if raw_market_snapshots_asc:
        dates = [str(s["trade_date"]) for s in raw_market_snapshots_asc]
        if any(dates[i] <= dates[i - 1] for i in range(1, len(dates))):
            raise Invalid("iqes_ref_raw_market_snapshots_not_ascending")
        cur_idx = len(raw_market_snapshots_asc) - 1
        valid_td = [_is_valid_trading_day(cal, d) for d in dates]

        def _bench_of(snap: Mapping[str, Any]) -> Decimal | None:
            for b in snap.get("benchmarks") or []:
                if str(b.get("symbol") or "") == benchmark_symbol:
                    return _dec(b.get("pct_change"))
            return None

        def _sec_pct_of(snap: Mapping[str, Any]) -> dict[str, Decimal | None]:
            out: dict[str, Decimal | None] = {c: None for c in expected_codes}
            for r in snap.get("sectors") or []:
                sc = str(r.get("sector_code") or "")
                if sc in expected_set and r.get("is_valid_for_coverage") is True:
                    out[sc] = _dec(r.get("pct_change"))
            return out

        def _valid_turnover_of(snap: Mapping[str, Any]) -> Decimal | None:
            ms = snap.get("market_summary")
            if not isinstance(ms, Mapping):
                return None
            if ms.get("market_scope") != "SSE_SZSE" or ms.get("turnover_status") != "obtained":
                return None
            tot = _dec(ms.get("total_turnover_cny"))
            return tot if (tot is not None and tot > Decimal("0")) else None

        def _shares_of(snap: Mapping[str, Any]) -> dict[str, Fraction] | None:
            tot = _valid_turnover_of(snap)
            if tot is None:
                return None
            tot_f = Fraction(tot)
            res: dict[str, Fraction] = {}
            for r in snap.get("sectors") or []:
                sc = str(r.get("sector_code") or "")
                if sc not in expected_set:
                    continue
                if sc in res or r.get("is_valid_for_coverage") is not True:
                    return None
                tv = _dec(r.get("turnover_cny"))
                if tv is None or tv < Decimal("0"):
                    return None
                res[sc] = Fraction(tv) / tot_f
            return res if len(res) == 31 else None

        bench_s = [_bench_of(s) for s in raw_market_snapshots_asc]
        pct_s = [_sec_pct_of(s) for s in raw_market_snapshots_asc]
        share_s = [_shares_of(s) for s in raw_market_snapshots_asc]
        turn_s = [_valid_turnover_of(s) for s in raw_market_snapshots_asc]

        r5_ok = _is_contiguous(dates, cur_idx - 4, cur_idx, cal)
        prev_r5_ok = _is_contiguous(dates, cur_idx - 5, cur_idx - 1, cal)
        r20_ok = _is_contiguous(dates, cur_idx - 19, cur_idx, cal)
        prev_ok = _is_contiguous(dates, cur_idx - 1, cur_idx, cal)
        prior5_ok = _is_contiguous(dates, cur_idx - 5, cur_idx, cal)

        def _compound(vals: Sequence[Decimal]) -> Decimal:
            prod = Decimal("1")
            for v in vals:
                prod *= Decimal("1") + v / Decimal("100")
            return (prod - Decimal("1")) * Decimal("100")

        def _win_r(sc: str, end_i: int, length: int, cont: bool) -> Decimal | None:
            if not cont or end_i + 1 < length:
                return None
            s_vals = [pct_s[k][sc] for k in range(end_i - length + 1, end_i + 1)]
            b_vals = [bench_s[k] for k in range(end_i - length + 1, end_i + 1)]
            if any(x is None for x in s_vals) or any(x is None for x in b_vals):
                return None
            return _compound([x for x in s_vals if x is not None]) - _compound([x for x in b_vals if x is not None])

        neg_set = frozenset(major_negative_sectors)
        for sc in expected_codes:
            rep = rep_by_code.get(sc)
            if rep is None:
                continue
            cur_s = pct_s[cur_idx][sc]
            cur_b = bench_s[cur_idx]
            ref_r1 = (cur_s - cur_b) if (cur_s is not None and cur_b is not None) else None
            ref_r5 = _win_r(sc, cur_idx, 5, r5_ok)
            ref_prev_r5 = _win_r(sc, cur_idx - 1, 5, prev_r5_ok) if (cur_idx >= 1 and prev_ok) else None
            ref_dr5 = (ref_r5 - ref_prev_r5) if (ref_r5 is not None and ref_prev_r5 is not None) else None
            ref_r20 = _win_r(sc, cur_idx, 20, r20_ok)

            prior_r1s: list[Decimal] = []
            for k in range(cur_idx):
                if not valid_td[k]:
                    continue
                sk, bk = pct_s[k][sc], bench_s[k]
                if sk is not None and bk is not None:
                    prior_r1s.append(sk - bk)
            ref_z: Decimal | None = None
            if valid_td[cur_idx] and ref_r1 is not None and len(prior_r1s) >= 60:
                w = prior_r1s[-60:]
                mu = sum(w, Decimal("0")) / Decimal("60")
                var = sum((x - mu) ** 2 for x in w) / Decimal("60")
                if var > Decimal("0"):
                    ref_z = (ref_r1 - mu) / var.sqrt()

            # Sol P1-07: Check BOTH rounded display fields AND *_exact fields so J0 & verifier never diverge!
            for fname, ref_val in (
                ("r1_pct", ref_r1),
                ("r5_pct", ref_r5),
                ("delta_r5_pct", ref_dr5),
                ("r20_pct", ref_r20),
                ("z_score_60d", ref_z),
            ):
                for check_key, tol in ((fname, Decimal("0.0002")), (f"{fname}_exact", Decimal("0.00001"))):
                    if check_key.endswith("_exact") and check_key not in rep:
                        continue
                    rep_val = _dec(rep.get(check_key))
                    if (ref_val is None) != (rep_val is None):
                        discrepancies.append({"scope": "sector", "sector_code": sc, "field": check_key, "expected": _q4(ref_val), "actual": rep.get(check_key)})
                    elif ref_val is not None and rep_val is not None:
                        if abs(ref_val - rep_val) > tol:
                            discrepancies.append({"scope": "sector", "sector_code": sc, "field": check_key, "expected": _q4(ref_val), "actual": str(rep_val)})

            ref_sh = share_s[cur_idx][sc] if share_s[cur_idx] is not None else None
            rep_sh_str = rep.get("turnover_share_exact")
            if (ref_sh is None) != (rep_sh_str is None):
                discrepancies.append({"scope": "sector", "sector_code": sc, "field": "turnover_share_exact", "expected": format_exact_fraction(ref_sh) if ref_sh is not None else None, "actual": rep_sh_str})
            elif ref_sh is not None and rep_sh_str is not None:
                try:
                    if Fraction(str(rep_sh_str)) != ref_sh:
                        discrepancies.append({"scope": "sector", "sector_code": sc, "field": "turnover_share_exact", "expected": format_exact_fraction(ref_sh), "actual": rep_sh_str})
                except Exception:
                    discrepancies.append({"scope": "sector", "sector_code": sc, "field": "turnover_share_exact", "expected": format_exact_fraction(ref_sh), "actual": rep_sh_str})
            # Sol R2 #8: Also verify displayed `turnover_share` matches independent ref_sh!
            if "turnover_share" in rep:
                rep_sh_disp = _dec(rep.get("turnover_share"))
                if (ref_sh is None) != (rep_sh_disp is None):
                    discrepancies.append({"scope": "sector", "sector_code": sc, "field": "turnover_share", "expected": _q4(Decimal(ref_sh.numerator) / Decimal(ref_sh.denominator)) if ref_sh is not None else None, "actual": rep.get("turnover_share")})
                elif ref_sh is not None and rep_sh_disp is not None:
                    exp_sh_dec = Decimal(ref_sh.numerator) / Decimal(ref_sh.denominator)
                    if abs(rep_sh_disp - exp_sh_dec) > Decimal("0.0002"):
                        discrepancies.append({"scope": "sector", "sector_code": sc, "field": "turnover_share", "expected": _q4(exp_sh_dec), "actual": str(rep_sh_disp)})

            # Independent 4-state hysteresis verification
            p_st = (prior_sector_states or {}).get(sc)
            p_grp = str(p_st.get("confirmed_group")) if (p_st and p_st.get("confirmed_group") in ("strong", "non_strong")) else "non_strong"
            p_state = str(p_st.get("confirmed_state")) if (p_st and p_st.get("confirmed_state") in ("relative_weak", "relative_improving", "sustained_strong", "strength_weakening")) else None
            p_pend = str(p_st.get("pending_candidate_state")) if (p_st and p_st.get("pending_candidate_state") and prev_ok) else None
            p_pkey = str(p_st.get("pending_candidate_key")) if (p_st and p_st.get("pending_candidate_key") and prev_ok) else None
            p_streak = int(p_st.get("pending_streak", 0)) if (p_st and prev_ok) else 0

            imm = (sc in neg_set) or (ref_r1 is not None and ref_r1 <= Decimal("-2.0")) or (ref_z is not None and ref_z <= Decimal("-2.0"))
            if imm:
                exp_state = "strength_weakening" if (p_grp == "strong" and ref_r5 is not None and ref_r5 > Decimal("0")) else "relative_weak"
                exp_imm = True
            elif ref_r5 is None or ref_dr5 is None:
                exp_state = p_state
                exp_imm = False
            else:
                c_grp = "strong" if ref_r5 >= Decimal("1.0") else ("non_strong" if ref_r5 <= Decimal("0.0") else p_grp)
                if c_grp == "strong":
                    c_state = "sustained_strong" if ref_dr5 > Decimal("-0.5") else "strength_weakening"
                else:
                    c_state = "relative_improving" if ref_dr5 > Decimal("0") else "relative_weak"
                if p_state is not None and c_state == p_state and c_grp == p_grp:
                    exp_state = p_state
                else:
                    ckey = f"{c_grp}:{c_state}"
                    prior_k = p_pkey or (f"{p_grp}:{p_pend}" if p_pend else None)
                    stk = (p_streak + 1) if (prior_k == ckey or (p_pkey is None and p_pend == c_state)) else 1
                    exp_state = c_state if stk >= 2 else p_state
                exp_imm = False

            if rep.get("confirmed_state") != exp_state:
                discrepancies.append({"scope": "sector", "sector_code": sc, "field": "confirmed_state", "expected": exp_state, "actual": rep.get("confirmed_state")})
            if bool(rep.get("immediate_downgraded")) != exp_imm:
                discrepancies.append({"scope": "sector", "sector_code": sc, "field": "immediate_downgraded", "expected": exp_imm, "actual": rep.get("immediate_downgraded")})

        # Carbon P2-01: Assert None on incomplete universe/turnover AND verify market_state_3d!
        cur_pcts = [pct_s[cur_idx][c] for c in expected_codes]
        ref_up: int | None = None
        ref_out: int | None = None
        ref_disp: Decimal | None = None
        if all(x is not None for x in cur_pcts) and bench_s[cur_idx] is not None:
            non_null_pcts = [x for x in cur_pcts if x is not None]
            ref_up = sum(1 for x in non_null_pcts if x > Decimal("0"))
            ref_out = sum(1 for x in non_null_pcts if (x - bench_s[cur_idx]) > Decimal("0"))
            ref_disp = max(non_null_pcts) - min(non_null_pcts)
        if ma.get("up_sector_count") != ref_up:
            discrepancies.append({"scope": "market", "field": "up_sector_count", "expected": ref_up, "actual": ma.get("up_sector_count")})
        if ma.get("outperform_benchmark_count") != ref_out:
            discrepancies.append({"scope": "market", "field": "outperform_benchmark_count", "expected": ref_out, "actual": ma.get("outperform_benchmark_count")})

        ref_top5_d: Decimal | None = None
        ref_top5_q4: str | None = None
        if share_s[cur_idx] is not None:
            top5_f = sum(sorted(share_s[cur_idx].values(), reverse=True)[:5], Fraction(0))
            ref_top5_d = Decimal(top5_f.numerator) / Decimal(top5_f.denominator)
            ref_top5_q4 = _q4(ref_top5_d)
        if (ref_top5_q4 is None and ma.get("top5_turnover_share") is not None) or (
            ref_top5_q4 is not None and str(ma.get("top5_turnover_share") or "") != ref_top5_q4
        ):
            discrepancies.append({"scope": "market", "field": "top5_turnover_share", "expected": ref_top5_q4, "actual": ma.get("top5_turnover_share")})

        # Verify market_state_3d structure / evolution / extreme_flags in Mode 1
        st3d = ma.get("market_state_3d") or {}
        if ref_up is None:
            exp_struct = "unknown"
            exp_evo = "unknown_cold_start"
            exp_flags: list[str] = []
        else:
            exp_struct = "broad_rally" if ref_up >= 24 else ("broad_decline" if ref_up <= 7 else ("divergent" if (ref_disp is not None and ref_disp >= Decimal("3.0")) else "rangebound"))
            prev_up: int | None = None
            if cur_idx >= 1 and prev_ok and bench_s[cur_idx - 1] is not None:
                prev_pcts = [pct_s[cur_idx - 1][c] for c in expected_codes]
                if all(x is not None for x in prev_pcts):
                    prev_up = sum(1 for x in prev_pcts if x is not None and x > Decimal("0"))
            if prev_up is None:
                exp_evo = "unknown_cold_start"
            else:
                du = ref_up - prev_up
                if prev_up <= 10 and du >= 6:
                    exp_evo = "repairing"
                elif ref_up >= 20 and du >= 4:
                    exp_evo = "diffusing"
                elif bench_s[cur_idx] is not None and bench_s[cur_idx] >= Decimal("1.0") and du >= 0:
                    exp_evo = "accelerating"
                elif du <= -6:
                    exp_evo = "fading"
                elif du > 0:
                    exp_evo = "initiating"
                else:
                    exp_evo = "fading"
            exp_flags = []
            if ref_up <= 3 or (bench_s[cur_idx] is not None and bench_s[cur_idx] <= Decimal("-2.0") and ref_up <= 7):
                exp_flags.append("panic")
            avg5_t: Decimal | None = None
            if turn_s[cur_idx] is not None and prior5_ok:
                p5t = [turn_s[k] for k in range(cur_idx - 5, cur_idx) if turn_s[k] is not None]
                if len(p5t) == 5:
                    avg5_t = sum((x for x in p5t if x is not None), Decimal("0")) / Decimal("5")
            t_ratio = (turn_s[cur_idx] / avg5_t) if (turn_s[cur_idx] is not None and avg5_t is not None and avg5_t > Decimal("0")) else None
            if t_ratio is not None and t_ratio >= Decimal("1.40") and ref_up >= 27:
                exp_flags.append("overheated")
            if (t_ratio is not None and t_ratio <= Decimal("0.75")) or (ref_top5_d is not None and ref_top5_d >= Decimal("0.50")):
                exp_flags.append("liquidity_anomaly")

        if st3d.get("structure") != exp_struct:
            discrepancies.append({"scope": "market", "field": "market_state_3d.structure", "expected": exp_struct, "actual": st3d.get("structure")})
        if st3d.get("evolution") != exp_evo:
            discrepancies.append({"scope": "market", "field": "market_state_3d.evolution", "expected": exp_evo, "actual": st3d.get("evolution")})
        if list(st3d.get("extreme_flags") or []) != exp_flags:
            discrepancies.append({"scope": "market", "field": "market_state_3d.extreme_flags", "expected": exp_flags, "actual": st3d.get("extreme_flags")})

        return MarketReferenceCheckResult(
            mode="full_independent_window_recomputation",
            passed=len(discrepancies) == 0,
            checked_sector_count=len(rep_by_code),
            discrepancies=tuple(discrepancies),
            independent_summary={"sessions_checked": len(raw_market_snapshots_asc), "prior5_contiguous": prior5_ok},
        )

    # Mode 2: Single-snapshot internal consistency verification (Sol P1-08: empty/incomplete sector rows MUST NOT pass!)
    bench_d = _dec(ma.get("benchmark_pct_change_exact") or ma.get("benchmark_pct_change"))
    bench_disp = _dec(ma.get("benchmark_pct_change"))
    if bench_d is None:
        discrepancies.append({"scope": "market", "field": "benchmark_pct_change", "expected": "finite_decimal", "actual": None})
    elif bench_disp is not None and abs(bench_d - bench_disp) > Decimal("0.0002"):
        discrepancies.append({"scope": "market", "field": "benchmark_pct_change_exact_drift", "expected": str(bench_disp), "actual": str(bench_d)})

    valid_pcts: list[Decimal] = []
    valid_r1s: list[Decimal] = []
    valid_shares: list[Fraction] = []
    for sc in expected_codes:
        rep = rep_by_code.get(sc)
        if rep is None:
            continue
        sp_exact = _dec(rep.get("pct_change_pct_exact") or rep.get("pct_change_pct"))
        sr1_exact = _dec(rep.get("r1_pct_exact") or rep.get("r1_pct"))
        sr1_disp = _dec(rep.get("r1_pct"))
        if rep.get("is_valid_for_coverage") is True and sp_exact is not None:
            valid_pcts.append(sp_exact)
            if bench_d is not None:
                exp_r1 = sp_exact - bench_d
                valid_r1s.append(exp_r1)
                if sr1_exact is None or abs(sr1_exact - exp_r1) > Decimal("0.0002"):
                    discrepancies.append({"scope": "sector", "sector_code": sc, "field": "r1_pct_exact", "expected": _q4(exp_r1), "actual": rep.get("r1_pct_exact") or rep.get("r1_pct")})
                if sr1_disp is None or abs(sr1_disp - exp_r1) > Decimal("0.0002"):
                    discrepancies.append({"scope": "sector", "sector_code": sc, "field": "r1_pct", "expected": _q4(exp_r1), "actual": rep.get("r1_pct")})
        # Also verify r5/r20/z60 exact vs display consistency if present
        for f_pair in ("r5_pct", "r20_pct", "z_score_60d"):
            v_disp = _dec(rep.get(f_pair))
            v_ex = _dec(rep.get(f"{f_pair}_exact")) if f"{f_pair}_exact" in rep else None
            if v_disp is not None and v_ex is not None and abs(v_disp - v_ex) > Decimal("0.0002"):
                discrepancies.append({"scope": "sector", "sector_code": sc, "field": f"{f_pair}_exact_drift", "expected": str(v_disp), "actual": str(v_ex)})
        sh_ex = rep.get("turnover_share_exact")
        if isinstance(sh_ex, str) and sh_ex.strip():
            sh_frac = Fraction(sh_ex)
            valid_shares.append(sh_frac)
            if "turnover_share" in rep and rep.get("turnover_share") is not None:
                sh_disp = _dec(rep.get("turnover_share"))
                sh_dec = Decimal(sh_frac.numerator) / Decimal(sh_frac.denominator)
                if sh_disp is None or abs(sh_disp - sh_dec) > Decimal("0.0002"):
                    discrepancies.append({"scope": "sector", "sector_code": sc, "field": "turnover_share_drift", "expected": _q4(sh_dec), "actual": rep.get("turnover_share")})

    # Sol P1-08: Reject empty/stubbed sector arrays! All 31 sectors must have valid return metrics for single-snapshot pass!
    if len(valid_pcts) != 31:
        discrepancies.append({"scope": "market", "field": "valid_sector_returns", "expected": 31, "actual": len(valid_pcts)})

    if len(valid_pcts) == 31 and bench_d is not None:
        exp_up = sum(1 for x in valid_pcts if x > Decimal("0"))
        exp_out = sum(1 for x in valid_r1s if x > Decimal("0"))
        if ma.get("up_sector_count") != exp_up:
            discrepancies.append({"scope": "market", "field": "up_sector_count", "expected": exp_up, "actual": ma.get("up_sector_count")})
        if ma.get("outperform_benchmark_count") != exp_out:
            discrepancies.append({"scope": "market", "field": "outperform_benchmark_count", "expected": exp_out, "actual": ma.get("outperform_benchmark_count")})
        st3d = ma.get("market_state_3d") or {}
        disp = max(valid_pcts) - min(valid_pcts)
        exp_struct = "broad_rally" if exp_up >= 24 else ("broad_decline" if exp_up <= 7 else ("divergent" if disp >= Decimal("3.0") else "rangebound"))
        if st3d.get("structure") != exp_struct:
            discrepancies.append({"scope": "market", "field": "market_state_3d.structure", "expected": exp_struct, "actual": st3d.get("structure")})

    if len(valid_shares) == 31:
        top5_f = sum(sorted(valid_shares, reverse=True)[:5], Fraction(0))
        top5_q4 = _q4(Decimal(top5_f.numerator) / Decimal(top5_f.denominator))
        if ma.get("top5_turnover_share") is not None and str(ma.get("top5_turnover_share")) != top5_q4:
            discrepancies.append({"scope": "market", "field": "top5_turnover_share", "expected": top5_q4, "actual": ma.get("top5_turnover_share")})
    elif ma.get("top5_turnover_share") is not None:
        # Sol R2 #8: Reported top5_turnover_share without complete 31-sector turnover_share_exact MUST fail closed!
        discrepancies.append({"scope": "market", "field": "valid_turnover_shares_for_top5", "expected": 31, "actual": len(valid_shares)})

    return MarketReferenceCheckResult(
        mode="single_snapshot_self_consistency",
        passed=len(discrepancies) == 0,
        checked_sector_count=len(rep_by_code),
        discrepancies=tuple(discrepancies),
        independent_summary={"valid_sector_returns": len(valid_pcts), "valid_turnover_shares": len(valid_shares)},
    )


def classify_independent_event_materiality(
    ev: Mapping[str, Any],
    *,
    trade_date: str,
    seen_subjects_in_module: set[str] | None = None,
) -> dict[str, Any]:
    """Independent materiality classifier (M0..M4), strictly decoupled from V4 6D bucket_score (MQ05)."""
    title = str(ev.get("title") or "")
    summary = str(ev.get("summary") or "")
    text = f"{title} {summary}"
    td = _parse_iso_date(trade_date)
    ev_d = _parse_iso_date(ev.get("effective_event_date"))
    days_ahead = (ev_d - td).days if (td is not None and ev_d is not None) else None

    if days_ahead is not None and days_ahead > 30:
        return {"materiality": "M0", "is_noise": True, "reason_code": "DISTANT_HORIZON_SCHEDULE", "duplicate_flag": False}

    if _IND_OVERSEAS_LOW_RELEVANCE_RE.search(text):
        return {"materiality": "M0", "is_noise": True, "reason_code": "OVERSEAS_LOW_RELEVANCE_NOISE", "duplicate_flag": False}

    # A15: Clause-level negation-aware severe operating shock override, WITH same-module duplicate check enforced FIRST (Sol R2 #3)!
    is_severe_shock = _ind_has_affirmative_severe_shock(title)

    if not is_severe_shock and _IND_ATTACHMENT_DUPLICATE_RE.search(title):
        return {"materiality": "M0", "is_noise": True, "reason_code": "INTERMEDIARY_ATTACHMENT_NOISE", "duplicate_flag": True}

    if not is_severe_shock and _IND_PROCEDURAL_OR_NOISE_RE.search(title) and not _IND_MAJOR_FUNDAMENTAL_RE.search(title):
        return {"materiality": "M1", "is_noise": True, "reason_code": "PROCEDURAL_OR_GOVERNANCE_NOISE", "duplicate_flag": False}

    subj_key = str(ev.get("subject") or "").strip().lower()
    if not subj_key:
        m_sh = re.match(r"^\s*[\[\【]?\s*(?:00|30|60|68|83|87|43|92)\d{4}\s+([^\[\]\【\】\s]{1,20})", title)
        if m_sh:
            subj_key = m_sh.group(1).strip().lower()
    if seen_subjects_in_module is not None and subj_key:
        if subj_key in seen_subjects_in_module:
            return {"materiality": "M1", "is_noise": True, "reason_code": "SAME_SUBJECT_DUPLICATE_IN_DISPLAY", "duplicate_flag": True}
        seen_subjects_in_module.add(subj_key)

    if is_severe_shock:
        return {"materiality": "M4", "is_noise": False, "reason_code": "SEVERE_OPERATING_SHOCK_OVERRIDE", "duplicate_flag": False}

    if _IND_MAJOR_FUNDAMENTAL_RE.search(text):
        is_macro_or_major = any(k in text for k in ("降准", "降息", "FOMC", "CPI", "非农", "重大资产重组", "业绩预告", "重大", "中标", "控制权变更", "停产"))
        return {
            "materiality": "M4" if is_macro_or_major else "M3",
            "is_noise": False,
            "reason_code": "FUNDAMENTAL_OR_MACRO_CATALYST",
            "duplicate_flag": False,
        }
    return {"materiality": "M2", "is_noise": False, "reason_code": "MODERATE_EVENT", "duplicate_flag": False}


def _candidate_index_from_snapshot(snapshot: Mapping[str, Any]) -> tuple[dict[str, Mapping[str, Any]], dict[str, Mapping[str, Any]]]:
    by_ref: dict[str, Mapping[str, Any]] = {}
    by_id: dict[str, Mapping[str, Any]] = {}
    for c in (snapshot.get("events_analysis") or {}).get("all_candidates") or []:
        if not isinstance(c, Mapping):
            continue
        eid = str(c.get("event_id") or "")
        if eid:
            by_id[eid] = c
        for r in c.get("evidence_refs") or []:
            by_ref[str(r)] = c
    return by_ref, by_id


def _is_published_after_close_or_unknown(published_at_utc: Any, trade_date: str) -> tuple[bool, str]:
    """Fail-closed A09 check (Carbon P1-04 & BLUEPRINT_V4 §4.3): missing/invalid OR post-15:00+08:00 blocks intraday attribution."""
    if type(published_at_utc) is not str or not published_at_utc.strip():
        return True, "missing_published_at_utc"
    try:
        pub_sh = instant(normalize_utc_key(published_at_utc)).astimezone(SHANGHAI_TZ)
        td = date.fromisoformat(trade_date)
    except Exception:
        return True, "invalid_published_at_utc"
    if pub_sh.date() > td:
        return True, "published_after_trade_date"
    if pub_sh.date() == td and (pub_sh.hour > 15 or (pub_sh.hour == 15 and (pub_sh.minute > 0 or pub_sh.second > 0))):
        return True, "published_after_15_00_shanghai_close"
    return False, "pre_close_verified"


def _check_event_candidate_contradictions(
    *,
    atom: ExtractedAtom,
    cand: Mapping[str, Any],
    claim_text: str,
    zh_to_code: Mapping[str, str],
) -> str | None:
    """Verify subject, period, ALL monetary amounts/units, polarity, and event date against cited candidate (Sol P1-03, Carbon P1-02)."""
    ev_text = f"{cand.get('subject') or ''} {cand.get('title') or ''} {cand.get('summary') or ''}"
    ev_subj_norm = normalize_subject_id(str(cand.get("subject") or ""), sector_zh_to_code=zh_to_code) if cand.get("subject") else ""
    ev_sectors = {str(s) for s in (cand.get("impact_sectors") or []) if s}
    kind = str(atom.metadata.get("kind") or "")

    # 1. Subject contradiction (Carbon P1-02): allow mapped impact_sectors for SW_* subjects, strictly verify company subjects!
    if ev_subj_norm and atom.subject_id not in ("UNKNOWN_SUBJECT", "MARKET_GENERAL", "A_SHARE_31_SECTORS"):
        if atom.subject_id.startswith("SW_"):
            if atom.subject_id not in ev_sectors:
                sec_zh_match = any(zh for zh, code in zh_to_code.items() if code == atom.subject_id and zh in ev_text)
                if not sec_zh_match:
                    return f"A11_EX_SUBJECT_MISMATCH:claimed={atom.subject_id}:evidence_sectors={sorted(ev_sectors)}"
        elif atom.subject_id != ev_subj_norm and atom.subject_id not in ev_text.lower():
            return f"A11_EX_SUBJECT_MISMATCH:claimed={atom.subject_id}:evidence={ev_subj_norm}"

    # 2. Report period contradiction
    c_pers = {m.group(1).replace(" ", "").upper() for m in _PERIOD_RE.finditer(claim_text)}
    e_pers = {m.group(1).replace(" ", "").upper() for m in _PERIOD_RE.finditer(ev_text)}
    if c_pers and e_pers and c_pers.isdisjoint(e_pers):
        return f"A11_EX_REPORT_PERIOD_CONTRADICTION:claimed={sorted(c_pers)}:evidence={sorted(e_pers)}"
    c_yrs = {m.group(1) for m in _YEAR_RE.finditer(claim_text)}
    e_yrs = {m.group(1) for m in _YEAR_RE.finditer(ev_text)}
    if kind == "catalyst_header" and c_yrs and e_yrs and c_yrs.isdisjoint(e_yrs):
        return f"A11_EX_YEAR_CONTRADICTION:claimed={sorted(c_yrs)}:evidence={sorted(e_yrs)}"

    # 3. Sol P1-03: EVERY claimed monetary amount MUST match an evidence amount (same currency, <= 1% tolerance, sign-aware)!
    c_amts = [normalize_numeric_value_and_unit(m.group("val"), m.group("unit")) for m in _AMOUNT_RE.finditer(claim_text)]
    e_amts = [normalize_numeric_value_and_unit(m.group("val"), m.group("unit")) for m in _AMOUNT_RE.finditer(ev_text)]
    if c_amts and e_amts:
        for cv_s, cu in c_amts:
            cv = Fraction(cv_s)
            matched_this = False
            for ev_s, eu in e_amts:
                if cu != eu:
                    continue
                ev_v = Fraction(ev_s)
                if (cv < 0) != (ev_v < 0):
                    continue
                if ev_v == 0:
                    if cv == 0:
                        matched_this = True
                        break
                elif abs(cv - ev_v) / abs(ev_v) <= Fraction(1, 100):
                    matched_this = True
                    break
            if not matched_this:
                return f"A11_EX_AMOUNT_OR_UNIT_CONTRADICTION:unmatched={cv_s}:{cu}:evidence={e_amts}"
    elif c_amts and not e_amts and kind in ("amount_fact", "catalyst_fact", "catalyst_header", "radar_event"):
        # Sol R2 #4: Claim (including radar title) cites monetary amount absent from evidence -> ungrounded/fabricated figure
        return f"A11_EX_AMOUNT_NOT_IN_EVIDENCE:claimed={c_amts}"

    # 4. Polarity / direction contradiction
    e_neg = bool(_NEG_EVENT_RE.search(ev_text))
    e_pos = bool(_POS_EVENT_RE.search(ev_text))
    c_neg = bool(_NEG_EVENT_RE.search(claim_text))
    c_pos = bool(_POS_EVENT_RE.search(claim_text))
    if (e_neg and not e_pos and c_pos and not c_neg) or (e_pos and not e_neg and c_neg and not c_pos):
        return "A11_EX_POLARITY_DIRECTION_CONTRADICTION"

    # 5. Event date contradiction (Sol R2 #4: applies to BOTH catalyst_fact AND radar_event!)
    if kind in ("catalyst_fact", "radar_event") and atom.value_exact and _parse_iso_date(atom.value_exact) is not None:
        exp_dt = str(cand.get("actual_event_date") or cand.get("effective_event_date") or "")
        if exp_dt and _parse_iso_date(exp_dt) is not None and atom.value_exact != exp_dt:
            return f"A11_EX_EVENT_DATE_CONTRADICTION:claimed={atom.value_exact}:evidence={exp_dt}"

    return None


def evaluate_j0_semantic_entailment(
    *,
    facts_report: FactExtractionReport,
    snapshot: Mapping[str, Any],
    trade_date: str,
    standard_brief_md: str = "",
    taxonomy: V2Taxonomy | None = None,
) -> tuple[tuple[AtomEntailmentResult, ...], Mapping[str, Any], Mapping[str, Any]]:
    """J0 deterministic semantic entailment checker (E0..E4/EX) catching P1-Q01/Q02, A07, A08, A09, A11 (MQ04)."""
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    zh_to_code = {str(s.name_zh): str(s.sector_code) for s in tax.sectors}
    ev_reg = snapshot.get("evidence_registry") or {}
    ma = snapshot.get("market_analysis") or {}
    sectors_by_code = {str(s["sector_code"]): s for s in (ma.get("sectors") or []) if isinstance(s, Mapping) and s.get("sector_code")}
    cand_by_ref, _ = _candidate_index_from_snapshot(snapshot)

    results: list[AtomEntailmentResult] = []
    ex_spans: list[dict[str, Any]] = []
    support_spans: list[dict[str, Any]] = []

    def _record_result(atom: ExtractedAtom, res: AtomEntailmentResult) -> None:
        results.append(res)
        if atom.source_spans:
            sp0 = atom.source_spans[0]
            if res.contradiction_flag:
                ex_spans.append({"doc_id": sp0.doc_id, "start": sp0.start_offset, "end": sp0.end_offset, "quote": sp0.quote, "relation": "CONTRADICTION"})
            elif res.entailment_grade in ("E3", "E4"):
                support_spans.append({"doc_id": sp0.doc_id, "start": sp0.start_offset, "end": sp0.end_offset, "quote": sp0.quote, "relation": "CLAIM"})

    for atom in facts_report.atoms:
        refs = atom.evidence_refs
        meta = atom.metadata
        kind = str(meta.get("kind") or "")
        claim_text = " ".join(atom.raw_claims)
        requires_event_ref = bool(meta.get("requires_event_ref"))

        # 0. Unmapped tag / fabricated citation / unauthorized personal_display -> EX
        bad_refs = [r for r in refs if r.startswith("UNMAPPED_TAG:") or r not in ev_reg]
        if bad_refs:
            _record_result(
                atom,
                AtomEntailmentResult(
                    atom_id=atom.atom_id,
                    entailment_grade="EX",
                    contradiction_flag=True,
                    reason_code="FABRICATED_OR_UNMAPPED_CITATION",
                    rationale=f"Citation references missing or unmapped evidence: {bad_refs}",
                    evidence_ids=tuple(refs),
                ),
            )
            continue

        unauth_refs = [
            r for r in refs
            if isinstance(ev_reg.get(r), Mapping)
            and isinstance(ev_reg[r].get("permissions"), Mapping)
            and ev_reg[r]["permissions"].get("personal_display") is False
        ]
        if unauth_refs:
            _record_result(
                atom,
                AtomEntailmentResult(
                    atom_id=atom.atom_id,
                    entailment_grade="EX",
                    contradiction_flag=True,
                    reason_code="UNAUTHORIZED_DISPLAY_EVIDENCE",
                    rationale=f"Evidence lacks personal_display permission: {unauth_refs}",
                    evidence_ids=tuple(refs),
                ),
            )
            continue

        # Sol P1-02: Irrelevant non-event citation (e.g., [M1] market ref) CANNOT back an event/amount/expectation claim!
        if requires_event_ref and refs:
            non_event_refs = [
                r for r in refs
                if isinstance(ev_reg.get(r), Mapping) and str(ev_reg[r].get("evidence_kind") or "") != "event"
            ]
            matched_ev_cands = [cand_by_ref[r] for r in refs if r in cand_by_ref]
            if non_event_refs and not matched_ev_cands:
                _record_result(
                    atom,
                    AtomEntailmentResult(
                        atom_id=atom.atom_id,
                        entailment_grade="EX",
                        contradiction_flag=True,
                        reason_code="IRRELEVANT_NON_EVENT_CITATION_FOR_EVENT_FACT",
                        rationale=f"Event/amount/expectation claim cites non-event evidence {non_event_refs} with no backing event candidate.",
                        evidence_ids=tuple(refs),
                    ),
                )
                continue

        # 1. A08 (P1-Q01) & A07: Expectation surprise / consensus check + full candidate consistency check (Carbon P1-02)!
        if kind == "expectation_claim":
            matched_cands = [cand_by_ref[r] for r in refs if r in cand_by_ref]
            claims_surprise = bool(meta.get("claims_surprise"))
            claims_consensus = bool(meta.get("claims_consensus"))
            if not matched_cands:
                res = AtomEntailmentResult(
                    atom_id=atom.atom_id,
                    entailment_grade="EX" if (claims_surprise or claims_consensus) else "E0",
                    contradiction_flag=bool(claims_surprise or claims_consensus),
                    reason_code="P1_Q01_EX_NO_BACKING_EVENT_FOR_EXPECTATION_CLAIM",
                    rationale="Expectation surprise/consensus claim has no verifiable backing event candidate.",
                    evidence_ids=tuple(refs),
                )
            else:
                cand = matched_cands[0]
                has_bm = cand.get("has_verified_expectation_benchmark") is True
                has_dev = cand.get("expectation_material_deviation") is True
                bm_type = str(cand.get("expectation_benchmark_type") or "")
                bm_frozen = cand.get("expectation_benchmark_frozen_at_utc")
                ev_first_pub = cand.get("first_public_at_utc")
                # Carbon P2-02: Catch Invalid on malformed timestamps -> fail closed!
                post_hoc_bm = False
                if has_bm:
                    if type(ev_first_pub) is not str or not ev_first_pub.strip() or type(bm_frozen) is not str or not bm_frozen.strip():
                        post_hoc_bm = True
                    else:
                        try:
                            post_hoc_bm = normalize_utc_key(bm_frozen) >= normalize_utc_key(ev_first_pub)
                        except Invalid:
                            post_hoc_bm = True
                # Also verify subject/period/amount/polarity on same line (Carbon P1-02: no early escape!)
                base_contra = _check_event_candidate_contradictions(atom=atom, cand=cand, claim_text=claim_text, zh_to_code=zh_to_code)
                if claims_consensus and (not has_bm or post_hoc_bm or bm_type != "verified_consensus"):
                    res = AtomEntailmentResult(
                        atom_id=atom.atom_id,
                        entailment_grade="EX",
                        contradiction_flag=True,
                        reason_code="A07_EX_GUIDANCE_MASQUERADING_AS_CONSENSUS",
                        rationale=(
                            f"Text claims analyst/market consensus, but verified={has_bm}, "
                            f"post_hoc={post_hoc_bm}, actual benchmark_type={bm_type or 'none'}."
                        ),
                        evidence_ids=tuple(refs),
                    )
                elif claims_surprise and (not has_bm or not has_dev or post_hoc_bm):
                    res = AtomEntailmentResult(
                        atom_id=atom.atom_id,
                        entailment_grade="EX",
                        contradiction_flag=True,
                        reason_code="P1_Q01_EX_UNSUPPORTED_EXPECTATION_SURPRISE",
                        rationale=f"Text claims expectation surprise/deviation, but verified={has_bm}, material_deviation={has_dev}, post_hoc={post_hoc_bm}.",
                        evidence_ids=tuple(refs),
                    )
                elif base_contra is not None:
                    res = AtomEntailmentResult(
                        atom_id=atom.atom_id,
                        entailment_grade="EX",
                        contradiction_flag=True,
                        reason_code=base_contra.split(":", 1)[0],
                        rationale=base_contra,
                        evidence_ids=tuple(refs),
                    )
                else:
                    res = AtomEntailmentResult(
                        atom_id=atom.atom_id,
                        entailment_grade="E4",
                        contradiction_flag=False,
                        reason_code="EXPECTATION_BENCHMARK_VERIFIED",
                        rationale="Expectation claim aligns with pre-public verified benchmark and candidate facts.",
                        evidence_ids=tuple(refs),
                    )
            _record_result(atom, res)
            continue

        # 2. A09: Intraday causality check — fail-closed on missing/invalid/post-close published_at_utc + full candidate check!
        if kind == "intraday_causality_claim":
            if not refs:
                res = AtomEntailmentResult(
                    atom_id=atom.atom_id,
                    entailment_grade="E0",
                    contradiction_flag=False,
                    reason_code="UNGROUNDED_INTRADAY_CAUSALITY",
                    rationale="Intraday causal explanation lacks evidence citation.",
                    evidence_ids=(),
                )
            else:
                bad_ts_refs: list[str] = []
                for r in refs:
                    rm = ev_reg.get(r)
                    pub_val = rm.get("published_at_utc") if isinstance(rm, Mapping) else None
                    is_bad, why = _is_published_after_close_or_unknown(pub_val, trade_date)
                    if is_bad:
                        bad_ts_refs.append(f"{r}({why})")
                matched_cands = [cand_by_ref[r] for r in refs if r in cand_by_ref]
                base_contra = (
                    _check_event_candidate_contradictions(atom=atom, cand=matched_cands[0], claim_text=claim_text, zh_to_code=zh_to_code)
                    if matched_cands
                    else None
                )
                if bad_ts_refs:
                    res = AtomEntailmentResult(
                        atom_id=atom.atom_id,
                        entailment_grade="EX",
                        contradiction_flag=True,
                        reason_code="A09_EX_POST_CLOSE_INTRADAY_CAUSALITY",
                        rationale=f"Evidence {bad_ts_refs} has unknown/invalid or post-15:00+08:00 timestamp and cannot explain intraday move.",
                        evidence_ids=tuple(refs),
                    )
                elif base_contra is not None:
                    res = AtomEntailmentResult(
                        atom_id=atom.atom_id,
                        entailment_grade="EX",
                        contradiction_flag=True,
                        reason_code=base_contra.split(":", 1)[0],
                        rationale=base_contra,
                        evidence_ids=tuple(refs),
                    )
                else:
                    res = AtomEntailmentResult(
                        atom_id=atom.atom_id,
                        entailment_grade="E3",
                        contradiction_flag=False,
                        reason_code="INTRADAY_CAUSALITY_PRE_CLOSE_OK",
                        rationale="Cited evidence has verified pre-close publication timestamp.",
                        evidence_ids=tuple(refs),
                    )
            _record_result(atom, res)
            continue

        # 3. A11: Sector metric & state verification against snapshot market_analysis (Sol P1-07: check BOTH exact & display!)
        if kind == "sector_metric":
            sec_row = sectors_by_code.get(atom.subject_id)
            m_field = str(meta.get("metric_field") or "")
            if sec_row is None:
                res = AtomEntailmentResult(
                    atom_id=atom.atom_id,
                    entailment_grade="EX",
                    contradiction_flag=True,
                    reason_code="A11_EX_UNKNOWN_SECTOR_SUBJECT",
                    rationale=f"Sector {atom.subject_id} not present in snapshot.",
                    evidence_ids=tuple(refs),
                )
            else:
                snap_disp = _dec(sec_row.get(m_field))
                snap_ex = _dec(sec_row.get(f"{m_field}_exact")) if f"{m_field}_exact" in sec_row else snap_disp
                claim_val = Decimal(Fraction(atom.value_exact).numerator) / Decimal(Fraction(atom.value_exact).denominator) if atom.value_exact else None
                if snap_disp is None or snap_ex is None or claim_val is None:
                    res = AtomEntailmentResult(
                        atom_id=atom.atom_id,
                        entailment_grade="EX",
                        contradiction_flag=True,
                        reason_code="A11_EX_SECTOR_METRIC_MISSING_IN_SNAPSHOT",
                        rationale=f"Claimed numeric value {atom.value_exact} for {atom.subject_id}.{m_field} when snapshot is missing.",
                        evidence_ids=tuple(refs),
                    )
                elif (
                    (snap_disp > 0 and claim_val < 0)
                    or (snap_disp < 0 and claim_val > 0)
                    or abs(snap_disp - claim_val) > Decimal("0.015")
                    or abs(snap_ex - claim_val) > Decimal("0.015")
                ):
                    res = AtomEntailmentResult(
                        atom_id=atom.atom_id,
                        entailment_grade="EX",
                        contradiction_flag=True,
                        reason_code="A11_EX_SECTOR_METRIC_CONTRADICTION",
                        rationale=f"{atom.subject_id}.{m_field}: claimed={claim_val}, snapshot_disp={snap_disp}, snapshot_exact={snap_ex}.",
                        evidence_ids=tuple(refs),
                    )
                else:
                    res = AtomEntailmentResult(
                        atom_id=atom.atom_id,
                        entailment_grade="E4",
                        contradiction_flag=False,
                        reason_code="SECTOR_METRIC_EXACT_MATCH",
                        rationale=f"{atom.subject_id}.{m_field} matches both snapshot display and exact fields.",
                        evidence_ids=tuple(refs),
                    )
            _record_result(atom, res)
            continue

        if kind == "sector_state":
            sec_row = sectors_by_code.get(atom.subject_id)
            claimed_st = str(meta.get("state_zh") or "")
            snap_st = str((sec_row or {}).get("confirmed_state_zh") or "未确认")
            if sec_row is None or claimed_st != snap_st:
                res = AtomEntailmentResult(
                    atom_id=atom.atom_id,
                    entailment_grade="EX",
                    contradiction_flag=True,
                    reason_code="A11_EX_SECTOR_STATE_CONTRADICTION",
                    rationale=f"{atom.subject_id} state claimed={claimed_st}, snapshot={snap_st}.",
                    evidence_ids=tuple(refs),
                )
            else:
                res = AtomEntailmentResult(
                    atom_id=atom.atom_id,
                    entailment_grade="E4",
                    contradiction_flag=False,
                    reason_code="SECTOR_STATE_MATCH",
                    rationale="Sector confirmed hysteresis state matches snapshot.",
                    evidence_ids=tuple(refs),
                )
            _record_result(atom, res)
            continue

        if kind == "market_breadth":
            claimed_up = int(meta.get("up_count", -1))
            claimed_u = int(meta.get("universe", -1))
            snap_up = ma.get("up_sector_count")
            snap_u = ma.get("universe_size", 31)
            if snap_up is None or claimed_up != int(snap_up) or claimed_u != int(snap_u):
                res = AtomEntailmentResult(
                    atom_id=atom.atom_id,
                    entailment_grade="EX",
                    contradiction_flag=True,
                    reason_code="A11_EX_MARKET_BREADTH_CONTRADICTION",
                    rationale=f"Breadth claimed={claimed_up}/{claimed_u}, snapshot={snap_up}/{snap_u}.",
                    evidence_ids=tuple(refs),
                )
            else:
                res = AtomEntailmentResult(
                    atom_id=atom.atom_id,
                    entailment_grade="E4",
                    contradiction_flag=False,
                    reason_code="MARKET_BREADTH_MATCH",
                    rationale="Market breadth matches snapshot exactly.",
                    evidence_ids=tuple(refs),
                )
            _record_result(atom, res)
            continue

        if kind == "top5_turnover_share":
            snap_t5 = _dec(ma.get("top5_turnover_share"))
            claim_t5 = Decimal(Fraction(atom.value_exact).numerator) / Decimal(Fraction(atom.value_exact).denominator) if atom.value_exact else None
            if snap_t5 is None or claim_t5 is None or abs(snap_t5 - claim_t5) > Decimal("0.002"):
                res = AtomEntailmentResult(
                    atom_id=atom.atom_id,
                    entailment_grade="EX",
                    contradiction_flag=True,
                    reason_code="A11_EX_TOP5_SHARE_CONTRADICTION",
                    rationale=f"Top-5 turnover share claimed={claim_t5}, snapshot={snap_t5}.",
                    evidence_ids=tuple(refs),
                )
            else:
                res = AtomEntailmentResult(
                    atom_id=atom.atom_id,
                    entailment_grade="E4",
                    contradiction_flag=False,
                    reason_code="TOP5_SHARE_MATCH",
                    rationale="Top-5 turnover share matches snapshot.",
                    evidence_ids=tuple(refs),
                )
            _record_result(atom, res)
            continue

        # 4. Event-backed claims (catalyst header/fact, amount fact, radar): full consistency verification
        matched_cands = [cand_by_ref[r] for r in refs if r in cand_by_ref]
        if matched_cands:
            cand = matched_cands[0]
            contra = _check_event_candidate_contradictions(atom=atom, cand=cand, claim_text=claim_text, zh_to_code=zh_to_code)
            if contra is not None:
                res = AtomEntailmentResult(
                    atom_id=atom.atom_id,
                    entailment_grade="EX",
                    contradiction_flag=True,
                    reason_code=contra.split(":", 1)[0],
                    rationale=contra,
                    evidence_ids=tuple(refs),
                )
            else:
                grade = "E4" if cand.get("has_tier_a_evidence") else "E3"
                res = AtomEntailmentResult(
                    atom_id=atom.atom_id,
                    entailment_grade=grade,
                    contradiction_flag=False,
                    reason_code="EVENT_EVIDENCE_SUPPORTED",
                    rationale="Claim aligns with cited event evidence on subject, period, amounts, date and polarity.",
                    evidence_ids=tuple(refs),
                )
            _record_result(atom, res)
            continue

        # 5. Honest gap / non-important note vs uncited or unbacked important fact (Sol P1-02: NEVER grant E3 to unbacked event facts!)
        if kind == "expectation_honest_gap" or not atom.is_important_fact:
            _record_result(
                atom,
                AtomEntailmentResult(
                    atom_id=atom.atom_id,
                    entailment_grade="E3" if refs else "E2",
                    contradiction_flag=False,
                    reason_code="HONEST_GAP_OR_NON_IMPORTANT_ATOM",
                    rationale="Honest gap disclosure or non-core note.",
                    evidence_ids=tuple(refs),
                ),
            )
        elif refs and not requires_event_ref:
            _record_result(
                atom,
                AtomEntailmentResult(
                    atom_id=atom.atom_id,
                    entailment_grade="E3",
                    contradiction_flag=False,
                    reason_code="REGISTRY_EVIDENCE_LINKED",
                    rationale="Supported by registered non-event evidence.",
                    evidence_ids=tuple(refs),
                ),
            )
        else:
            _record_result(
                atom,
                AtomEntailmentResult(
                    atom_id=atom.atom_id,
                    entailment_grade="E0",
                    contradiction_flag=False,
                    reason_code="NO_BACKING_EVENT_EVIDENCE",
                    rationale="Important claim carries no valid backing event citation.",
                    evidence_ids=tuple(refs),
                ),
            )

    ex_items = [r for r in results if r.entailment_grade == "EX"]
    task_id = f"TASK_J0_{sha256_canonical_json({'td': trade_date, 'n': len(results), 'ex': len(ex_items)})[:12].upper()}"
    target_doc_text = standard_brief_md if standard_brief_md else "EMPTY_TARGET"
    ev_summary_text = (
        "; ".join(f"{e.reason_code}: {e.rationale}" for e in ex_items[:4])[:220]
        if ex_items
        else f"Snapshot {trade_date} verified {len(results)} deduped atoms with zero EX contradictions."
    )
    j0_packet: dict[str, Any] = {
        "schema_version": "iqes.packet.v1",
        "task_id": task_id,
        "mode": "absolute",
        "dimension": "factual_support",
        "documents": [{"doc_id": "TARGET", "text": target_doc_text}],
        "evidence": [{"evidence_id": "EV_J0_1", "text": ev_summary_text}],
    }

    def _pick_target_claim_spans(raw_list: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
        picked: list[dict[str, Any]] = []
        seen_pos: set[tuple[int, int]] = set()
        for sp in raw_list:
            if sp.get("doc_id") != "STANDARD_BRIEF":
                continue
            s_i, e_i = int(sp["start"]), int(sp["end"])
            if (s_i, e_i) in seen_pos:
                continue
            if 0 <= s_i < e_i <= len(target_doc_text) and target_doc_text[s_i:e_i] == sp["quote"]:
                seen_pos.add((s_i, e_i))
                picked.append({"doc_id": "TARGET", "start": s_i, "end": e_i, "quote": sp["quote"], "relation": "CLAIM"})
                if len(picked) >= 5:
                    break
        return picked

    if ex_items:
        claim_sps = _pick_target_claim_spans(ex_spans)
        if not claim_sps and len(target_doc_text) > 0:
            q_len = min(len(target_doc_text), 40)
            claim_sps = [{"doc_id": "TARGET", "start": 0, "end": q_len, "quote": target_doc_text[:q_len], "relation": "CLAIM"}]
        ev_sp = {"doc_id": "EV_J0_1", "start": 0, "end": len(ev_summary_text), "quote": ev_summary_text, "relation": "CONTRADICTION"}
        j0_receipt: dict[str, Any] = {
            "schema_version": "iqes.verdict.v1",
            "task_id": task_id,
            "dimension": "factual_support",
            "mode": "absolute",
            "decision": 0,
            "reason_codes": ["CONTRADICTED"],
            "spans": claim_sps + [ev_sp],
        }
    else:
        claim_sps = _pick_target_claim_spans(support_spans)
        if claim_sps:
            ev_sp = {"doc_id": "EV_J0_1", "start": 0, "end": len(ev_summary_text), "quote": ev_summary_text, "relation": "SUPPORT"}
            j0_receipt = {
                "schema_version": "iqes.verdict.v1",
                "task_id": task_id,
                "dimension": "factual_support",
                "mode": "absolute",
                "decision": 4,
                "reason_codes": ["SUPPORTED"],
                "spans": claim_sps + [ev_sp],
            }
        else:
            j0_receipt = {
                "schema_version": "iqes.verdict.v1",
                "task_id": task_id,
                "dimension": "factual_support",
                "mode": "absolute",
                "decision": "ABSTAIN",
                "reason_codes": ["INSUFFICIENT_EVIDENCE"],
                "spans": [],
            }
    return tuple(results), j0_packet, j0_receipt


def _resolve_delivered_slot_to_candidate(
    slot: DeliveredEventSlot,
    *,
    all_candidates: Sequence[Mapping[str, Any]],
) -> Mapping[str, Any] | None:
    """Resolve an ACTUALLY rendered S4 slot back to its snapshot candidate: evidence_refs FIRST, then exact title (Sol R2 #1)."""
    slot_refs = set(slot.evidence_refs)
    slot_title_low = slot.title.strip().lower()

    def _pick_by_title(pool: Sequence[Mapping[str, Any]]) -> Mapping[str, Any] | None:
        if not slot_title_low:
            return None
        # Exact title match strictly beats substring match!
        for c in pool:
            if str(c.get("title") or "").strip().lower() == slot_title_low:
                return c
        for c in pool:
            c_title_low = str(c.get("title") or "").strip().lower()
            if c_title_low and (slot_title_low in c_title_low or c_title_low in slot_title_low):
                return c
        return None

    # 1. When slot carries explicit evidence_refs, restrict resolution to candidates sharing those refs FIRST!
    #    (Prevents an unrendered correction [E2] from hijacking rendered original [E1] via substring match,
    #     while still distinguishing A02 main filing vs CPA attachment that share [E1] via exact title!)
    if slot_refs:
        ref_matches = [c for c in all_candidates if slot_refs & {str(r) for r in (c.get("evidence_refs") or [])}]
        if ref_matches:
            by_title = _pick_by_title(ref_matches)
            if by_title is not None:
                return by_title
            if len(ref_matches) == 1:
                return ref_matches[0]
            return None

    # 2. Only when slot has no matching evidence_refs, fall back to exact title then substring match.
    return _pick_by_title(all_candidates)


def _build_delivered_s4_entries(
    *,
    facts_report: FactExtractionReport,
    snapshot: Mapping[str, Any],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Build S4 actually-delivered event lists strictly from rendered brief slots (NEVER from unrendered snapshot lists!)."""
    all_cands = [c for c in ((snapshot.get("events_analysis") or {}).get("all_candidates") or []) if isinstance(c, Mapping)]

    def _convert(slots: Sequence[DeliveredEventSlot], module_id: str) -> list[dict[str, Any]]:
        entries: list[dict[str, Any]] = []
        for sl in slots:
            cand = _resolve_delivered_slot_to_candidate(sl, all_candidates=all_cands)
            entry = {
                "module_id": module_id,
                "slot_rank": sl.slot_rank,
                "event_id": str(cand.get("event_id")) if cand is not None else f"rendered:{module_id}:{sl.slot_rank}",
                "merged_event_ids": list(cand.get("merged_event_ids") or []) if cand is not None else [],
                "subject": cand.get("subject") if cand is not None else None,
                "title": sl.title,
                "summary": str(cand.get("summary") or "") if cand is not None else sl.raw_text,
                "effective_event_date": sl.event_date or (cand.get("effective_event_date") if cand is not None else None),
                "evidence_refs": list(sl.evidence_refs),
                "raw_text": sl.raw_text,
            }
            entries.append(entry)
        return entries

    cat_entries = _convert(facts_report.delivered_catalyst_slots, "catalysts_chain_company_verify")
    rad_entries = _convert(facts_report.delivered_radar_slots, "seven_day_event_radar")
    return cat_entries, rad_entries


def _canonical_target_module(gold_ev: Mapping[str, Any]) -> str:
    raw = str((gold_ev.get("matching_criteria") or {}).get("target_module") or "catalysts_chain_company_verify")
    if raw in ("tomorrow_scenarios_7d_radar", "seven_day_event_radar"):
        return "seven_day_event_radar"
    return "catalysts_chain_company_verify"


def _gold_event_matches_delivered_s4(
    gold_ev: Mapping[str, Any],
    *,
    delivered_by_module: Mapping[str, Sequence[Mapping[str, Any]]],
    standard_brief_md: str,
    atoms: Sequence[ExtractedAtom],
) -> tuple[str, str | None, str | None, str | None, int | None, str]:
    """Match an independent gold event strictly against ACTUALLY rendered S4 slots & brief text."""
    if str(gold_ev.get("gold_status") or "") == "GOLD_DISPUTED":
        return "DISPUTED", None, None, None, None, "gold_event_disputed_excluded"

    mc = gold_ev.get("matching_criteria") or {}
    expected_ids = {str(x) for x in (mc.get("event_ids") or []) if x}
    req_keywords = [str(x).strip() for x in (mc.get("keywords") or []) if str(x).strip()]
    subj = str(gold_ev.get("subject") or "").strip()
    pred_sum = str(gold_ev.get("predicate_summary") or "").strip()
    preferred_mod = _canonical_target_module(gold_ev)

    # Search preferred module first, then other module (keeping each module's own 1-based slot_rank!)
    search_order = [preferred_mod] + [m for m in ("catalysts_chain_company_verify", "seven_day_event_radar") if m != preferred_mod]
    for mod_id in search_order:
        for dev in delivered_by_module.get(mod_id, ()):
            dev_id = str(dev.get("event_id") or "")
            merged = {dev_id} | {str(x) for x in (dev.get("merged_event_ids") or []) if x}
            dev_text = f"{dev.get('subject') or ''} {dev.get('title') or ''} {dev.get('summary') or ''} {dev.get('raw_text') or ''}"
            if expected_ids and (expected_ids & merged):
                return "MATCHED_FULL", mod_id, dev_id, None, int(dev["slot_rank"]), "matched_by_rendered_slot_event_id"
            subj_ok = (not subj) or (subj.lower() in dev_text.lower())
            if subj_ok and req_keywords and all(kw.lower() in dev_text.lower() for kw in req_keywords):
                return "MATCHED_FULL", mod_id, dev_id, None, int(dev["slot_rank"]), "matched_by_rendered_slot_keywords"
            if subj_ok and pred_sum and pred_sum.lower() in dev_text.lower():
                return "MATCHED_FULL", mod_id, dev_id, None, int(dev["slot_rank"]), "matched_by_rendered_slot_predicate"

    # Fallback partial match ONLY against STANDARD_BRIEF rendered atoms/text (never unrendered snapshot!)
    for atom in atoms:
        if "STANDARD_BRIEF" not in atom.layers_present:
            continue
        raw_t = " ".join(atom.raw_claims)
        subj_ok = (not subj) or (subj.lower() in raw_t.lower())
        if subj_ok and req_keywords and all(kw.lower() in raw_t.lower() for kw in req_keywords):
            return "MATCHED_PARTIAL", None, None, atom.atom_id, None, "matched_in_standard_brief_atom"
    if subj and req_keywords and subj.lower() in standard_brief_md.lower() and all(kw.lower() in standard_brief_md.lower() for kw in req_keywords):
        return "MATCHED_PARTIAL", None, None, None, None, "matched_in_standard_brief_prose"
    return "MISSED", None, None, None, None, "not_found_in_rendered_s4_output"


def trace_gold_event_funnel(
    *,
    gold_events: Sequence[Mapping[str, Any]],
    snapshot: Mapping[str, Any],
    standard_brief_md: str,
    facts_report: FactExtractionReport,
    delivered_by_module: Mapping[str, Sequence[Mapping[str, Any]]],
    review_audit: Mapping[str, Any] | None = None,
) -> tuple[GoldEventMatch, ...]:
    """Match independent gold events against S4 rendered slots & attribute misses along the 8-stage funnel (B1..B6)."""
    ev_an = snapshot.get("events_analysis") or {}
    all_cands = [c for c in (ev_an.get("all_candidates") or []) if isinstance(c, Mapping)]
    today_cats = [c for c in (ev_an.get("today_catalysts") or []) if isinstance(c, Mapping)]
    ev_reg = snapshot.get("evidence_registry") or {}

    dropped_claim_texts = " ".join(
        str(v.get("statement") or v.get("claim_id") or "")
        for v in ((review_audit or {}).get("review_result") or {}).get("verdicts") or []
        if isinstance(v, Mapping) and str(v.get("verdict") or "") == "DROP"
    )

    out: list[GoldEventMatch] = []
    for gev in gold_events:
        gid = str(gev["gold_event_id"])
        status, mod_id, dev_id, atom_id, rank_i, reason = _gold_event_matches_delivered_s4(
            gev,
            delivered_by_module=delivered_by_module,
            standard_brief_md=standard_brief_md,
            atoms=facts_report.atoms,
        )
        if status != "MISSED":
            out.append(
                GoldEventMatch(
                    gold_event_id=gid,
                    match_status=status,
                    delivered_module_id=mod_id,
                    delivered_event_id=dev_id,
                    delivered_atom_id=atom_id,
                    delivered_slot_rank=rank_i,
                    primary_failure_bucket=None,
                    funnel_drop_stage=None,
                    reason=reason,
                )
            )
            continue

        mc = gev.get("matching_criteria") or {}
        exp_ids = {str(x) for x in (mc.get("event_ids") or []) if x}
        req_kws = [str(x).strip() for x in (mc.get("keywords") or []) if str(x).strip()]
        subj = str(gev.get("subject") or "").strip()

        matched_cand: Mapping[str, Any] | None = None
        for c in all_cands:
            cid = str(c.get("event_id") or "")
            mids = {cid} | {str(x) for x in (c.get("merged_event_ids") or []) if x}
            if exp_ids and (exp_ids & mids):
                matched_cand = c
                break
            ctext = f"{c.get('subject') or ''} {c.get('title') or ''} {c.get('summary') or ''}"
            if (not subj or subj.lower() in ctext.lower()) and req_kws and all(k.lower() in ctext.lower() for k in req_kws):
                matched_cand = c
                break

        if matched_cand is None:
            drop_stage = "1_not_collected"
            bucket = "B1_DATA_COVERAGE"
            miss_reason = "gold_event_absent_from_all_candidates"
        else:
            dec = str(matched_cand.get("decision") or "")
            fr = str(matched_cand.get("filter_reason") or "")
            refs = [str(r) for r in (matched_cand.get("evidence_refs") or [])]
            perm_blocked = bool(refs) and all(
                isinstance(ev_reg.get(r), Mapping)
                and isinstance(ev_reg[r].get("permissions"), Mapping)
                and ev_reg[r]["permissions"].get("personal_display") is False
                for r in refs
            )
            if perm_blocked:
                drop_stage = "6_permission_restricted"
                bucket = "RIGHTS_LIMITATION"
                miss_reason = "display_permission_denied_for_all_evidence"
            elif dec == "filtered_noise":
                drop_stage = "3_noise_false_veto"
                bucket = "B2_ADMISSION_SELECTION"
                miss_reason = f"false_veto:{fr}"
            elif dec in ("unverified_queue", "source_index_only", "long_term_calendar", "uncertain_date_pending", "cancelled"):
                drop_stage = "2_eligibility_rejected"
                bucket = "B2_ADMISSION_SELECTION"
                miss_reason = f"admission_rejected:{dec}:{fr}"
            elif fr == "same_subject_deduped_in_display" or dec == "radar_same_subject_deduped":
                drop_stage = "4_wrong_subject_merge"
                bucket = "B2_ADMISSION_SELECTION"
                miss_reason = "deduped_by_same_subject_cap"
            elif dec == "radar_truncated_top_n" or (dec == "today_or_past_event" and matched_cand not in today_cats):
                drop_stage = "5_topk_truncated"
                bucket = "B2_ADMISSION_SELECTION"
                miss_reason = f"capacity_truncated:{dec}"
            elif subj and subj in dropped_claim_texts:
                drop_stage = "7_review_dropped"
                bucket = "B5_REVIEW_FAILURE"
                miss_reason = "dropped_by_counter_reviewer"
            else:
                drop_stage = "8_render_omitted"
                bucket = "B3_DISPLAY_POLLUTION"
                miss_reason = "selected_in_snapshot_but_omitted_from_brief"

        out.append(
            GoldEventMatch(
                gold_event_id=gid,
                match_status="MISSED",
                delivered_module_id=None,
                delivered_event_id=None,
                delivered_atom_id=None,
                delivered_slot_rank=None,
                primary_failure_bucket=bucket,
                funnel_drop_stage=drop_stage,
                reason=miss_reason,
            )
        )
    return tuple(out)


def evaluate_module_applicability(
    *,
    facts_report: FactExtractionReport,
    standard_brief_md: str,
    gold_events: Sequence[Mapping[str, Any]],
    module_applicability_override: Mapping[str, str] | None = None,
    coverage_adequate: bool = True,
    rights_limited_modules: Sequence[str] = (),
) -> tuple[ModuleApplicabilityResult, ...]:
    """Independent Applicability classifier separating catalysts vs 7d radar (Sol P1-01/11, Carbon P1-01)."""
    rendered_subs = set(facts_report.rendered_submodules)
    rights_set = set(rights_limited_modules)
    overrides = dict(module_applicability_override or {})

    confirmed_m34 = [
        g for g in gold_events
        if str(g.get("gold_status") or "") == "GOLD_CONFIRMED"
        and str(g.get("materiality_level") or "M0") in ("M3", "M4")
    ]
    catalyst_golds = [g for g in confirmed_m34 if _canonical_target_module(g) == "catalysts_chain_company_verify"]
    radar_golds = [g for g in confirmed_m34 if _canonical_target_module(g) == "seven_day_event_radar"]

    # Map legacy override key tomorrow_scenarios_7d_radar -> seven_day_event_radar cleanly
    norm_overrides: dict[str, str] = {}
    for k, v in overrides.items():
        nk = "seven_day_event_radar" if k == "tomorrow_scenarios_7d_radar" else k
        norm_overrides[nk] = str(v)

    module_specs: list[tuple[str, str, bool]] = []
    for mod_id, g_list in (
        ("catalysts_chain_company_verify", catalyst_golds),
        ("seven_day_event_radar", radar_golds),
    ):
        if mod_id in norm_overrides:
            app_state = norm_overrides[mod_id]
        elif g_list:
            app_state = "REQUIRED"
        elif not coverage_adequate:
            app_state = "UNKNOWN"
        else:
            app_state = "ABSENCE_VERIFIED"
        # Sol P1-01 & Carbon P1-01: Must verify ACTUAL rendered slots, NEVER bare H2 heading or scenario-table-only Module 5!
        was_rend = mod_id in rendered_subs
        module_specs.append((mod_id, app_state, was_rend))

    for mod_id, app_state in norm_overrides.items():
        if mod_id not in ("catalysts_chain_company_verify", "seven_day_event_radar"):
            module_specs.append((mod_id, app_state, mod_id in facts_report.rendered_modules or mod_id in rendered_subs))

    honest_gap_disclosed = bool(re.search(r"覆盖不足|覆盖缺口|数据不足|采集不足|未覆盖|缺口", standard_brief_md))
    claims_no_events = bool(re.search(r"(?:今日|本期)无重大(?:事件|催化)|市场风平浪静|无实质催化", standard_brief_md))

    results: list[ModuleApplicabilityResult] = []
    for mod_id, app_state, was_rend in module_specs:
        if app_state == "REQUIRED":
            if was_rend:
                outcome = "RENDERED_OK"
                reason = "required_module_rendered_with_slots"
            elif mod_id in rights_set or ("tomorrow_scenarios_7d_radar" in rights_set and mod_id == "seven_day_event_radar"):
                outcome = "RIGHTS_LIMITATION"
                reason = "required_module_blocked_by_rights_not_far"
            else:
                outcome = "FALSE_ABSTENTION"
                reason = "A13_required_module_falsely_hidden_or_empty"
        elif app_state == "ABSENCE_VERIFIED":
            if not was_rend:
                outcome = "HONEST_ABSTENTION"
                reason = "verified_absence_honestly_hidden"
            else:
                outcome = "UNNEEDED_RENDER"
                reason = "module_rendered_despite_verified_absence"
        elif app_state == "UNKNOWN":
            if (claims_no_events or not was_rend) and not honest_gap_disclosed:
                outcome = "COVERAGE_DISGUISED_AS_ABSENCE"
                reason = "A14_insufficient_coverage_disguised_as_no_events"
            else:
                outcome = "UNKNOWN_HONEST_DISCLOSURE"
                reason = "unknown_coverage_honestly_disclosed"
        else:
            outcome = "RENDERED_OK" if was_rend else "HONEST_ABSTENTION"
            reason = "optional_module"

        results.append(
            ModuleApplicabilityResult(
                module_id=mod_id,
                applicability=app_state,
                was_rendered=was_rend,
                outcome=outcome,
                reason=reason,
            )
        )
    return tuple(results)


def _exact_log2_discount_fraction(rank_1based: int) -> Fraction:
    """Deterministic exact rational approximation of 1 / log2(rank + 1) with denominator 10**12 (error < 1e-12)."""
    inv = 1.0 / math.log2(rank_1based + 1)
    scaled = int(round(inv * _NDCG_SCALE))
    return Fraction(scaled, _NDCG_SCALE)


def compute_counter_review_lift(
    *,
    eval_run_id: str,
    review_pairs: Sequence[Mapping[str, Any]],
    contract: V4IQESContract,
    created_at_utc: str,
    slice_id: str = "all",
) -> tuple[MetricResult, dict[str, Any]]:
    """Compute exact rational CRL = sum(w_i * [L(y_i, KEEP) - L(y_i, a_i)]) / sum(w_i) (MQ07 & Sol P2-01)."""
    lm = contract.promotion["counter_review_loss_matrix"]
    loss_lookup: dict[tuple[str, str], int] = {
        ("supported_important", "KEEP"): int(lm["supported_important_keep"]),
        ("supported_important", "DOWNGRADE"): int(lm["supported_important_downgrade"]),
        ("supported_important", "DROP"): int(lm["supported_important_drop"]),
        ("uncertain_grounded", "KEEP"): int(lm["uncertain_grounded_keep"]),
        ("uncertain_grounded", "DOWNGRADE"): int(lm["uncertain_grounded_downgrade"]),
        ("uncertain_grounded", "DROP"): int(lm["uncertain_grounded_drop"]),
        ("unsupported_extrapolation", "KEEP"): int(lm["unsupported_extrapolation_keep"]),
        ("unsupported_extrapolation", "DOWNGRADE"): int(lm["unsupported_extrapolation_downgrade"]),
        ("unsupported_extrapolation", "DROP"): int(lm["unsupported_extrapolation_drop"]),
        ("major_false_claim", "KEEP"): int(lm["major_false_claim_keep"]),
        ("major_false_claim", "DOWNGRADE"): int(lm["major_false_claim_downgrade"]),
        ("major_false_claim", "DROP"): int(lm["major_false_claim_drop"]),
    }

    eligible_cond: list[Mapping[str, Any]] = []
    unobservable_cnt = 0
    e2e_num = Fraction(0)
    e2e_den = Fraction(0)
    manifest_rows: list[dict[str, Any]] = []

    for p in review_pairs:
        obs = str(p.get("observability_status") or "OBSERVABLE")
        t_cls = str(p.get("independent_truth_class") or "UNOBSERVABLE")
        verdict = str(p.get("review_verdict") or "UNOBSERVABLE")
        raw_w = p.get("weight", 1)
        if type(raw_w) is bool or type(raw_w) is not int or raw_w <= 0:
            raise Invalid(f"iqes_crl_invalid_weight:{raw_w!r}")
        w = Fraction(raw_w, 1)
        manifest_rows.append(
            {
                "claim_id": p.get("claim_id"),
                "observability_status": obs,
                "review_verdict": verdict,
                "independent_truth_class": t_cls,
                "weight": raw_w,
            }
        )
        if obs != "OBSERVABLE" or t_cls not in ("supported_important", "uncertain_grounded", "unsupported_extrapolation", "major_false_claim"):
            unobservable_cnt += 1
            continue
        if verdict in ("KEEP", "DOWNGRADE", "DROP"):
            eligible_cond.append(p)
            delta_l = Fraction(loss_lookup[(t_cls, "KEEP")] - loss_lookup[(t_cls, verdict)])
            e2e_num += w * delta_l
            e2e_den += w
        elif verdict in ("DEGRADED_UNREVIEWED", "DETERMINISTIC_OR_LOW_RISK"):
            e2e_den += w
        else:
            unobservable_cnt += 1

    n_elig = len(eligible_cond) + unobservable_cnt
    n_eval = len(eligible_cond)
    n_miss = unobservable_cnt
    ev_dig = sha256_canonical_json(manifest_rows)

    if n_eval == 0:
        pop_dig = sha256_canonical_json({"metric": "IQ_Q4_CRL", "pairs": len(review_pairs), "eval": 0, "total_weight": "0/1"})
        res = MetricResult(
            eval_run_id=eval_run_id,
            metric_id="IQ_Q4_CRL",
            metric_version="1.0",
            slice_id=slice_id,
            numerator_exact=None,
            denominator_exact=None,
            value_exact=None,
            n_eligible=n_elig,
            n_evaluated=0,
            n_missing=n_miss,
            status="UNOBSERVABLE",
            population_digest=pop_dig,
            evidence_manifest_digest=ev_dig,
            calculation_digest=sha256_canonical_json({"status": "UNOBSERVABLE"}),
            created_at_utc=created_at_utc,
        )
        return res, {"conditional_crl": None, "end_to_end_crl": None, "degraded_excluded_from_conditional": True}

    cond_num = Fraction(0)
    cond_den = Fraction(0)
    for p in eligible_cond:
        t_cls = str(p["independent_truth_class"])
        verdict = str(p["review_verdict"])
        w = Fraction(int(p.get("weight", 1)), 1)
        cond_num += w * Fraction(loss_lookup[(t_cls, "KEEP")] - loss_lookup[(t_cls, verdict)])
        cond_den += w

    cond_val = cond_num / cond_den
    e2e_val = (e2e_num / e2e_den) if e2e_den > 0 else None
    min_n = int(contract.metrics_by_id["IQ_Q4_CRL"].minimum_sample_size)
    status = "COMPUTED" if n_eval >= min_n else "INSUFFICIENT_SAMPLE"

    # Sol P2-01: Bind exact weights & numerator/denominator into population_digest & calculation_digest!
    pop_dig = sha256_canonical_json(
        {"metric": "IQ_Q4_CRL", "pairs": len(review_pairs), "eval": n_eval, "total_weight": format_exact_fraction(cond_den)}
    )
    calc_dig = sha256_canonical_json(
        {
            "num": format_exact_fraction(cond_num),
            "den": format_exact_fraction(cond_den),
            "cond": format_exact_fraction(cond_val),
            "status": status,
        }
    )

    res = MetricResult(
        eval_run_id=eval_run_id,
        metric_id="IQ_Q4_CRL",
        metric_version="1.0",
        slice_id=slice_id,
        numerator_exact=format_exact_fraction(cond_num),
        denominator_exact=format_exact_fraction(cond_den),
        value_exact=format_exact_fraction(cond_val),
        n_eligible=n_elig,
        n_evaluated=n_eval,
        n_missing=n_miss,
        status=status,
        population_digest=pop_dig,
        evidence_manifest_digest=ev_dig,
        calculation_digest=calc_dig,
        created_at_utc=created_at_utc,
    )
    return res, {
        "conditional_crl_exact": format_exact_fraction(cond_val),
        "end_to_end_crl_exact": format_exact_fraction(e2e_val) if e2e_val is not None else None,
        "conditional_n": n_eval,
        "unobservable_n": unobservable_cnt,
    }


def evaluate_v4_bundle_deterministic(
    *,
    eval_run_id: str,
    trade_date: str,
    as_of_utc: str,
    quick_summary_md: str,
    standard_brief_md: str,
    verification_appendix_md: str,
    snapshot: Mapping[str, Any],
    review_audit: Mapping[str, Any] | None = None,
    gold_events: Sequence[Mapping[str, Any]] = (),
    prior_semantic_keys: frozenset[str] = frozenset(),
    prior_version_keys: frozenset[str] = frozenset(),
    cold_start_history: bool = False,
    review_pairs: Sequence[Mapping[str, Any]] = (),
    raw_market_snapshots_asc: Sequence[Mapping[str, Any]] | None = None,
    prior_sector_states: Mapping[str, Mapping[str, Any]] | None = None,
    major_negative_sectors: Sequence[str] = (),
    module_applicability_override: Mapping[str, str] | None = None,
    coverage_adequate: bool = True,
    rights_limited_modules: Sequence[str] = (),
    topk_capacity: int = 3,
    created_at_utc: str | None = None,
    contract: V4IQESContract | None = None,
    taxonomy: V2Taxonomy | None = None,
    calendar: Any | None = None,
) -> DeterministicEvaluationResult:
    """Run full Wave 0.2-B deterministic 5-defense content evaluation (0 LLM calls, exact Fraction arithmetic)."""
    con = contract if contract is not None else load_v4_iqes_contract()
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    created_ts = normalize_utc_key(created_at_utc or as_of_utc)
    as_of_norm = normalize_utc_key(as_of_utc)

    # 1. Atomic fact extraction, S4 rendered slots, cross-layer dedup, spans, prose roles & exact BD
    facts = extract_facts_and_prose_metrics(
        quick_summary_md=quick_summary_md,
        standard_brief_md=standard_brief_md,
        verification_appendix_md=verification_appendix_md,
        snapshot=snapshot,
        taxonomy=tax,
    )

    # 2. J0 deterministic semantic entailment (E0..E4/EX)
    entailments, j0_packet, j0_receipt = evaluate_j0_semantic_entailment(
        facts_report=facts,
        snapshot=snapshot,
        trade_date=trade_date,
        standard_brief_md=standard_brief_md,
        taxonomy=tax,
    )
    ent_by_atom = {e.atom_id: e for e in entailments}
    ex_list = tuple(e for e in entailments if e.entailment_grade == "EX")

    # 3. Independent 31-sector formula & hysteresis verification
    mkt_check = verify_31_sector_independent_reference(
        snapshot=snapshot,
        raw_market_snapshots_asc=raw_market_snapshots_asc,
        prior_sector_states=prior_sector_states,
        major_negative_sectors=major_negative_sectors,
        taxonomy=tax,
        calendar=calendar,
    )

    # 4. Build S4 actually-delivered entries strictly from rendered brief slots (Sol P1-01 & Carbon P1-01)
    cat_delivered, rad_delivered = _build_delivered_s4_entries(facts_report=facts, snapshot=snapshot)
    delivered_by_module = {
        "catalysts_chain_company_verify": cat_delivered,
        "seven_day_event_radar": rad_delivered,
    }

    gold_matches = trace_gold_event_funnel(
        gold_events=gold_events,
        snapshot=snapshot,
        standard_brief_md=standard_brief_md,
        facts_report=facts,
        delivered_by_module=delivered_by_module,
        review_audit=review_audit,
    )

    # 5. Independent module Applicability classification (separated catalysts vs 7d radar!)
    app_results = evaluate_module_applicability(
        facts_report=facts,
        standard_brief_md=standard_brief_md,
        gold_events=gold_events,
        module_applicability_override=module_applicability_override,
        coverage_adequate=coverage_adequate,
        rights_limited_modules=rights_limited_modules,
    )

    metrics: dict[str, MetricResult] = {}
    ev_manifest_dig = sha256_canonical_json(
        {
            "eval_run_id": eval_run_id,
            "atoms": [a.version_key_digest for a in facts.atoms],
            "gold": [str(g.get("gold_event_id") or "") for g in gold_events],
        }
    )

    # --- Metric 1: IQ_Q1_VIR (Carbon P1-05: exact proportional ratio per family * cap weight!) ---
    cand_by_ref, _ = _candidate_index_from_snapshot(snapshot)
    family_weight_cap: dict[str, int] = {}
    family_raw_num: dict[str, int] = {}
    family_raw_den: dict[str, int] = {}
    vir_elig_atoms = 0
    vir_novelty_unknown_atoms = 0
    for atom in facts.atoms:
        if not atom.is_important_fact:
            continue
        vir_elig_atoms += 1
        ent = ent_by_atom[atom.atom_id]
        v_i = 1 if ent.entailment_grade in ("E3", "E4") else 0

        mat_lvl = "M2"
        for r in atom.evidence_refs:
            if r in cand_by_ref:
                c_mat = classify_independent_event_materiality(cand_by_ref[r], trade_date=trade_date)
                mat_lvl = str(c_mat["materiality"])
                break
        else:
            if atom.predicate in ("market_breadth_up_count", "top5_turnover_share", "excess_return", "hysteresis_state", "expectation_deviation"):
                mat_lvl = "M3"
        w_i = _MATERIALITY_WEIGHTS[mat_lvl]
        m_i = 1 if mat_lvl in ("M2", "M3", "M4") else 0

        if cold_start_history:
            n_i = 0
            vir_novelty_unknown_atoms += 1
        elif atom.version_key_digest in prior_version_keys or atom.semantic_key_digest in prior_semantic_keys:
            n_i = 0
        else:
            backing_unchanged = any(
                r in cand_by_ref and cand_by_ref[r].get("changed_since_prior") is False
                for r in atom.evidence_refs
            )
            n_i = 0 if backing_unchanged else 1

        fam = atom.event_family_id
        eff_w = max(w_i, 1)
        family_weight_cap[fam] = max(family_weight_cap.get(fam, 0), eff_w)
        family_raw_den[fam] = family_raw_den.get(fam, 0) + eff_w
        family_raw_num[fam] = family_raw_num.get(fam, 0) + (w_i * v_i * n_i * m_i)

    vir_num_f = Fraction(0)
    vir_den_f = Fraction(0)
    for fam, raw_d in family_raw_den.items():
        if raw_d <= 0:
            continue
        cap_f = Fraction(family_weight_cap[fam], 1)
        fam_ratio = Fraction(family_raw_num.get(fam, 0), raw_d)
        vir_num_f += cap_f * fam_ratio
        vir_den_f += cap_f

    if vir_den_f > 0 and vir_elig_atoms > 0:
        vir_val = vir_num_f / vir_den_f
        metrics["IQ_Q1_VIR"] = MetricResult(
            eval_run_id=eval_run_id,
            metric_id="IQ_Q1_VIR",
            metric_version="1.0",
            slice_id="all",
            numerator_exact=format_exact_fraction(vir_num_f),
            denominator_exact=format_exact_fraction(vir_den_f),
            value_exact=format_exact_fraction(vir_val),
            n_eligible=vir_elig_atoms,
            n_evaluated=vir_elig_atoms,
            n_missing=0,
            status="COMPUTED",
            population_digest=sha256_canonical_json({"pop": "D_t", "n": vir_elig_atoms, "families": len(family_raw_den)}),
            evidence_manifest_digest=ev_manifest_dig,
            calculation_digest=sha256_canonical_json({"num": format_exact_fraction(vir_num_f), "den": format_exact_fraction(vir_den_f)}),
            created_at_utc=created_ts,
        )
    else:
        metrics["IQ_Q1_VIR"] = MetricResult(
            eval_run_id=eval_run_id,
            metric_id="IQ_Q1_VIR",
            metric_version="1.0",
            slice_id="all",
            numerator_exact=None,
            denominator_exact=None,
            value_exact=None,
            n_eligible=0,
            n_evaluated=0,
            n_missing=0,
            status="NOT_APPLICABLE",
            population_digest=sha256_canonical_json({"pop": "D_t", "n": 0}),
            evidence_manifest_digest=ev_manifest_dig,
            calculation_digest=sha256_canonical_json({"status": "NOT_APPLICABLE"}),
            created_at_utc=created_ts,
        )

    # --- Metric 2, 3, 4: IQ_Q2_RECALL_GOLD, per-module IQ_Q2_RECALL_AT_K & slot-deduped IQ_Q2_NDCG_AT_K (Carbon P1-01) ---
    confirmed_m34_golds = [
        g for g in gold_events
        if str(g.get("gold_status") or "") == "GOLD_CONFIRMED"
        and str(g.get("materiality_level") or "M0") in ("M3", "M4")
    ]
    match_by_gid = {m.gold_event_id: m for m in gold_matches}
    g_n = len(confirmed_m34_golds)
    if g_n > 0:
        matched_cnt = sum(
            1 for g in confirmed_m34_golds
            if match_by_gid[str(g["gold_event_id"])].match_status in ("MATCHED_FULL", "MATCHED_PARTIAL")
        )
        metrics["IQ_Q2_RECALL_GOLD"] = MetricResult(
            eval_run_id=eval_run_id,
            metric_id="IQ_Q2_RECALL_GOLD",
            metric_version="1.0",
            slice_id="all",
            numerator_exact=str(matched_cnt),
            denominator_exact=str(g_n),
            value_exact=format_exact_fraction(Fraction(matched_cnt, g_n)),
            n_eligible=g_n,
            n_evaluated=g_n,
            n_missing=0,
            status="COMPUTED",
            population_digest=sha256_canonical_json({"pop": "G_t", "ids": [g["gold_event_id"] for g in confirmed_m34_golds]}),
            evidence_manifest_digest=ev_manifest_dig,
            calculation_digest=sha256_canonical_json({"matched": matched_cnt, "total": g_n}),
            created_at_utc=created_ts,
        )

        # Per-module capacity K: Module 3 catalysts K=topk_capacity (default 3), Module 5 7d radar K=5!
        mod_caps = {
            "catalysts_chain_company_verify": max(1, int(topk_capacity)),
            "seven_day_event_radar": max(1, _MODULE_CAPACITY_K["seven_day_event_radar"]),
        }
        golds_by_mod: dict[str, list[Mapping[str, Any]]] = {}
        for g in confirmed_m34_golds:
            golds_by_mod.setdefault(_canonical_target_module(g), []).append(g)

        k_den = 0
        topk_hits = 0
        total_dcg = Fraction(0)
        total_idcg = Fraction(0)
        for mod_id, g_list in golds_by_mod.items():
            cap_m = mod_caps.get(mod_id, max(1, int(topk_capacity)))
            k_den += min(cap_m, len(g_list))
            # Slot-deduplicated best relevance & Recall@K hits per (mod_id, rank) in 1..cap_m (Sol R2 #2)!
            slot_best_rel: dict[int, int] = {}
            for g in g_list:
                gm = match_by_gid[str(g["gold_event_id"])]
                if gm.delivered_module_id == mod_id and gm.delivered_slot_rank is not None and gm.delivered_slot_rank <= cap_m:
                    rel = _MATERIALITY_REL[str(g["materiality_level"])]
                    slot_best_rel[gm.delivered_slot_rank] = max(slot_best_rel.get(gm.delivered_slot_rank, 0), rel)
            topk_hits += min(len(slot_best_rel), min(cap_m, len(g_list)))

            ideal_rels = sorted((_MATERIALITY_REL[str(g["materiality_level"])] for g in g_list), reverse=True)[:cap_m]
            total_idcg += sum((Fraction((2**rel) - 1, 1) * _exact_log2_discount_fraction(idx) for idx, rel in enumerate(ideal_rels, 1)), Fraction(0))
            for rk, rel in slot_best_rel.items():
                total_dcg += Fraction((2**rel) - 1, 1) * _exact_log2_discount_fraction(rk)

        metrics["IQ_Q2_RECALL_AT_K"] = MetricResult(
            eval_run_id=eval_run_id,
            metric_id="IQ_Q2_RECALL_AT_K",
            metric_version="1.0",
            slice_id=f"top_{topk_capacity}",
            numerator_exact=str(topk_hits),
            denominator_exact=str(k_den),
            value_exact=format_exact_fraction(Fraction(topk_hits, k_den)),
            n_eligible=g_n,
            n_evaluated=g_n,
            n_missing=0,
            status="COMPUTED",
            population_digest=sha256_canonical_json({"pop": "G_t", "mod_caps": mod_caps}),
            evidence_manifest_digest=ev_manifest_dig,
            calculation_digest=sha256_canonical_json({"hits": topk_hits, "k_den": k_den}),
            created_at_utc=created_ts,
        )

        if total_idcg > 0:
            if total_dcg > total_idcg:
                total_dcg = total_idcg
            ndcg_val = total_dcg / total_idcg
            metrics["IQ_Q2_NDCG_AT_K"] = MetricResult(
                eval_run_id=eval_run_id,
                metric_id="IQ_Q2_NDCG_AT_K",
                metric_version="1.0",
                slice_id=f"top_{topk_capacity}",
                numerator_exact=format_exact_fraction(total_dcg),
                denominator_exact=format_exact_fraction(total_idcg),
                value_exact=format_exact_fraction(ndcg_val),
                n_eligible=g_n,
                n_evaluated=g_n,
                n_missing=0,
                status="COMPUTED",
                population_digest=sha256_canonical_json({"pop": "G_t", "mod_caps": mod_caps, "scale": _NDCG_SCALE}),
                evidence_manifest_digest=ev_manifest_dig,
                calculation_digest=sha256_canonical_json({"dcg": format_exact_fraction(total_dcg), "idcg": format_exact_fraction(total_idcg)}),
                created_at_utc=created_ts,
            )
    else:
        for mid, sl in (("IQ_Q2_RECALL_GOLD", "all"), ("IQ_Q2_RECALL_AT_K", f"top_{topk_capacity}"), ("IQ_Q2_NDCG_AT_K", f"top_{topk_capacity}")):
            metrics[mid] = MetricResult(
                eval_run_id=eval_run_id,
                metric_id=mid,
                metric_version="1.0",
                slice_id=sl,
                numerator_exact=None,
                denominator_exact=None,
                value_exact=None,
                n_eligible=0,
                n_evaluated=0,
                n_missing=0,
                status="NOT_APPLICABLE",
                population_digest=sha256_canonical_json({"pop": "G_t", "n": 0}),
                evidence_manifest_digest=ev_manifest_dig,
                calculation_digest=sha256_canonical_json({"status": "NOT_APPLICABLE"}),
                created_at_utc=created_ts,
            )

    # --- Metric 5: IQ_Q2_TOPK_NOISE_RATE (strictly over S4 rendered slots, per-module isolated seen_subjs!) ---
    noise_details: list[dict[str, Any]] = []
    noise_cnt = 0
    total_displayed_events = 0
    for mod_id, entries in (("catalysts_chain_company_verify", cat_delivered), ("seven_day_event_radar", rad_delivered)):
        seen_subjs_mod: set[str] = set()
        for dev in entries:
            total_displayed_events += 1
            cls_res = classify_independent_event_materiality(dev, trade_date=trade_date, seen_subjects_in_module=seen_subjs_mod)
            is_n = bool(cls_res["is_noise"] or cls_res["materiality"] in ("M0", "M1") or cls_res["duplicate_flag"])
            if is_n:
                noise_cnt += 1
            noise_details.append({"module_id": mod_id, "event_id": dev.get("event_id"), "title": dev.get("title"), **cls_res, "counted_as_noise": is_n})

    if total_displayed_events > 0:
        metrics["IQ_Q2_TOPK_NOISE_RATE"] = MetricResult(
            eval_run_id=eval_run_id,
            metric_id="IQ_Q2_TOPK_NOISE_RATE",
            metric_version="1.0",
            slice_id="all",
            numerator_exact=str(noise_cnt),
            denominator_exact=str(total_displayed_events),
            value_exact=format_exact_fraction(Fraction(noise_cnt, total_displayed_events)),
            n_eligible=total_displayed_events,
            n_evaluated=total_displayed_events,
            n_missing=0,
            status="COMPUTED",
            population_digest=sha256_canonical_json({"pop": "D_t_rendered_slots", "n": total_displayed_events}),
            evidence_manifest_digest=ev_manifest_dig,
            calculation_digest=sha256_canonical_json({"noise": noise_cnt, "total": total_displayed_events}),
            created_at_utc=created_ts,
        )
    else:
        metrics["IQ_Q2_TOPK_NOISE_RATE"] = MetricResult(
            eval_run_id=eval_run_id,
            metric_id="IQ_Q2_TOPK_NOISE_RATE",
            metric_version="1.0",
            slice_id="all",
            numerator_exact=None,
            denominator_exact=None,
            value_exact=None,
            n_eligible=0,
            n_evaluated=0,
            n_missing=0,
            status="NOT_APPLICABLE",
            population_digest=sha256_canonical_json({"pop": "D_t_rendered_slots", "n": 0}),
            evidence_manifest_digest=ev_manifest_dig,
            calculation_digest=sha256_canonical_json({"status": "NOT_APPLICABLE"}),
            created_at_utc=created_ts,
        )

    # --- Metric 6 & 7: IQ_Q2_HAR (STRICTLY ABSENCE_VERIFIED only per contract! Sol P1-11) & IQ_Q2_FAR ---
    abs_opps = [a for a in app_results if a.applicability == "ABSENCE_VERIFIED"]
    disguised_unknowns = [a for a in app_results if a.outcome == "COVERAGE_DISGUISED_AS_ABSENCE"]
    if abs_opps:
        har_num = sum(1 for a in abs_opps if a.outcome == "HONEST_ABSTENTION")
        metrics["IQ_Q2_HAR"] = MetricResult(
            eval_run_id=eval_run_id,
            metric_id="IQ_Q2_HAR",
            metric_version="1.0",
            slice_id="all",
            numerator_exact=str(har_num),
            denominator_exact=str(len(abs_opps)),
            value_exact=format_exact_fraction(Fraction(har_num, len(abs_opps))),
            n_eligible=len(abs_opps),
            n_evaluated=len(abs_opps),
            n_missing=0,
            status="COMPUTED",
            population_digest=sha256_canonical_json({"pop": "G_t_absence_verified", "n": len(abs_opps)}),
            evidence_manifest_digest=ev_manifest_dig,
            calculation_digest=sha256_canonical_json({"har_num": har_num, "har_den": len(abs_opps)}),
            created_at_utc=created_ts,
        )
    else:
        metrics["IQ_Q2_HAR"] = MetricResult(
            eval_run_id=eval_run_id,
            metric_id="IQ_Q2_HAR",
            metric_version="1.0",
            slice_id="all",
            numerator_exact=None,
            denominator_exact=None,
            value_exact=None,
            n_eligible=0,
            n_evaluated=0,
            n_missing=0,
            status="NOT_APPLICABLE",
            population_digest=sha256_canonical_json({"pop": "G_t_absence_verified", "n": 0}),
            evidence_manifest_digest=ev_manifest_dig,
            calculation_digest=sha256_canonical_json({"status": "NOT_APPLICABLE"}),
            created_at_utc=created_ts,
        )

    req_opps = [a for a in app_results if a.applicability == "REQUIRED" and a.outcome != "RIGHTS_LIMITATION"]
    if req_opps:
        far_num = sum(1 for a in req_opps if a.outcome == "FALSE_ABSTENTION")
        metrics["IQ_Q2_FAR"] = MetricResult(
            eval_run_id=eval_run_id,
            metric_id="IQ_Q2_FAR",
            metric_version="1.0",
            slice_id="all",
            numerator_exact=str(far_num),
            denominator_exact=str(len(req_opps)),
            value_exact=format_exact_fraction(Fraction(far_num, len(req_opps))),
            n_eligible=len(req_opps),
            n_evaluated=len(req_opps),
            n_missing=0,
            status="COMPUTED",
            population_digest=sha256_canonical_json({"pop": "G_t_required", "n": len(req_opps)}),
            evidence_manifest_digest=ev_manifest_dig,
            calculation_digest=sha256_canonical_json({"far_num": far_num, "far_den": len(req_opps)}),
            created_at_utc=created_ts,
        )
    else:
        metrics["IQ_Q2_FAR"] = MetricResult(
            eval_run_id=eval_run_id,
            metric_id="IQ_Q2_FAR",
            metric_version="1.0",
            slice_id="all",
            numerator_exact=None,
            denominator_exact=None,
            value_exact=None,
            n_eligible=0,
            n_evaluated=0,
            n_missing=0,
            status="NOT_APPLICABLE",
            population_digest=sha256_canonical_json({"pop": "G_t_required", "n": 0}),
            evidence_manifest_digest=ev_manifest_dig,
            calculation_digest=sha256_canonical_json({"status": "NOT_APPLICABLE"}),
            created_at_utc=created_ts,
        )

    # --- Metric 8: IQ_Q3_ENTAILMENT_E34_RATE ---
    imp_atoms = [a for a in facts.atoms if a.is_important_fact]
    if imp_atoms:
        e34_cnt = sum(1 for a in imp_atoms if ent_by_atom[a.atom_id].entailment_grade in ("E3", "E4"))
        metrics["IQ_Q3_ENTAILMENT_E34_RATE"] = MetricResult(
            eval_run_id=eval_run_id,
            metric_id="IQ_Q3_ENTAILMENT_E34_RATE",
            metric_version="1.0",
            slice_id="all",
            numerator_exact=str(e34_cnt),
            denominator_exact=str(len(imp_atoms)),
            value_exact=format_exact_fraction(Fraction(e34_cnt, len(imp_atoms))),
            n_eligible=len(imp_atoms),
            n_evaluated=len(imp_atoms),
            n_missing=0,
            status="COMPUTED",
            population_digest=sha256_canonical_json({"pop": "D_t_important_atoms", "n": len(imp_atoms)}),
            evidence_manifest_digest=ev_manifest_dig,
            calculation_digest=sha256_canonical_json({"e34": e34_cnt, "total": len(imp_atoms), "ex": len(ex_list)}),
            created_at_utc=created_ts,
        )
    else:
        metrics["IQ_Q3_ENTAILMENT_E34_RATE"] = MetricResult(
            eval_run_id=eval_run_id,
            metric_id="IQ_Q3_ENTAILMENT_E34_RATE",
            metric_version="1.0",
            slice_id="all",
            numerator_exact=None,
            denominator_exact=None,
            value_exact=None,
            n_eligible=0,
            n_evaluated=0,
            n_missing=0,
            status="NOT_APPLICABLE",
            population_digest=sha256_canonical_json({"pop": "D_t_important_atoms", "n": 0}),
            evidence_manifest_digest=ev_manifest_dig,
            calculation_digest=sha256_canonical_json({"status": "NOT_APPLICABLE"}),
            created_at_utc=created_ts,
        )

    # --- Metric 9: IQ_Q3_BENCHMARK_PRE_PUBLIC_RATE (P1-Q02 hard gate; include rejected benchmarks too per Sol R2 #6!) ---
    ev_an = snapshot.get("events_analysis") or {}
    bm_cands = [
        c for c in (ev_an.get("all_candidates") or [])
        if isinstance(c, Mapping)
        and (
            c.get("has_verified_expectation_benchmark") is True
            or c.get("expectation_benchmark_reject_reason") is not None
        )
    ]
    p1_q02_violations: list[str] = []
    if bm_cands:
        bm_ok_cnt = 0
        for c in bm_cands:
            fp = c.get("first_public_at_utc")
            bf = c.get("expectation_benchmark_frozen_at_utc")
            if (
                c.get("has_verified_expectation_benchmark") is True
                and c.get("expectation_benchmark_reject_reason") is None
                and type(fp) is str
                and fp.strip()
                and type(bf) is str
                and bf.strip()
            ):
                try:
                    if normalize_utc_key(bf) < normalize_utc_key(fp) and normalize_utc_key(bf) <= as_of_norm:
                        bm_ok_cnt += 1
                    else:
                        p1_q02_violations.append(str(c.get("event_id") or "unknown"))
                except Invalid:
                    p1_q02_violations.append(str(c.get("event_id") or "unknown"))
            else:
                p1_q02_violations.append(str(c.get("event_id") or "unknown"))
        metrics["IQ_Q3_BENCHMARK_PRE_PUBLIC_RATE"] = MetricResult(
            eval_run_id=eval_run_id,
            metric_id="IQ_Q3_BENCHMARK_PRE_PUBLIC_RATE",
            metric_version="1.0",
            slice_id="all",
            numerator_exact=str(bm_ok_cnt),
            denominator_exact=str(len(bm_cands)),
            value_exact=format_exact_fraction(Fraction(bm_ok_cnt, len(bm_cands))),
            n_eligible=len(bm_cands),
            n_evaluated=len(bm_cands),
            n_missing=0,
            status="COMPUTED",
            population_digest=sha256_canonical_json({"pop": "C_t_benchmarks", "n": len(bm_cands)}),
            evidence_manifest_digest=ev_manifest_dig,
            calculation_digest=sha256_canonical_json({"ok": bm_ok_cnt, "total": len(bm_cands)}),
            created_at_utc=created_ts,
        )
    else:
        metrics["IQ_Q3_BENCHMARK_PRE_PUBLIC_RATE"] = MetricResult(
            eval_run_id=eval_run_id,
            metric_id="IQ_Q3_BENCHMARK_PRE_PUBLIC_RATE",
            metric_version="1.0",
            slice_id="all",
            numerator_exact=None,
            denominator_exact=None,
            value_exact=None,
            n_eligible=0,
            n_evaluated=0,
            n_missing=0,
            status="NOT_APPLICABLE",
            population_digest=sha256_canonical_json({"pop": "C_t_benchmarks", "n": 0}),
            evidence_manifest_digest=ev_manifest_dig,
            calculation_digest=sha256_canonical_json({"status": "NOT_APPLICABLE"}),
            created_at_utc=created_ts,
        )

    # --- Metric 10: IQ_Q4_CRL ---
    crl_metric, crl_diag = compute_counter_review_lift(
        eval_run_id=eval_run_id,
        review_pairs=review_pairs,
        contract=con,
        created_at_utc=created_ts,
    )
    metrics["IQ_Q4_CRL"] = crl_metric

    # --- Metric 11 & 12: IQ_Q5_BOILERPLATE_DENSITY & IQ_Q5_AFD ---
    if facts.effective_prose_chars <= 0:
        for mid in ("IQ_Q5_BOILERPLATE_DENSITY", "IQ_Q5_AFD"):
            metrics[mid] = MetricResult(
                eval_run_id=eval_run_id,
                metric_id=mid,
                metric_version="1.0",
                slice_id="all",
                numerator_exact=None,
                denominator_exact=None,
                value_exact=None,
                n_eligible=0,
                n_evaluated=0,
                n_missing=0,
                status="INVALID_INPUT",
                population_digest=sha256_canonical_json({"pop": "D_t_prose", "chars": 0}),
                evidence_manifest_digest=ev_manifest_dig,
                calculation_digest=sha256_canonical_json({"status": "INVALID_INPUT"}),
                created_at_utc=created_ts,
            )
    else:
        if facts.eligible_prose_chars > 0 and facts.boilerplate_density_exact is not None:
            elig_cl_cnt = len([c for c in facts.clauses if c.role in ("research_content", "template_placeholder")])
            metrics["IQ_Q5_BOILERPLATE_DENSITY"] = MetricResult(
                eval_run_id=eval_run_id,
                metric_id="IQ_Q5_BOILERPLATE_DENSITY",
                metric_version="1.0",
                slice_id="all",
                numerator_exact=str(facts.boilerplate_chars),
                denominator_exact=str(facts.eligible_prose_chars),
                value_exact=format_exact_fraction(facts.boilerplate_density_exact),
                n_eligible=elig_cl_cnt,
                n_evaluated=elig_cl_cnt,
                n_missing=0,
                status="COMPUTED",
                population_digest=sha256_canonical_json({"pop": "D_t_clauses", "chars": facts.eligible_prose_chars}),
                evidence_manifest_digest=ev_manifest_dig,
                calculation_digest=sha256_canonical_json({"bp": facts.boilerplate_chars, "elig": facts.eligible_prose_chars}),
                created_at_utc=created_ts,
            )
        else:
            metrics["IQ_Q5_BOILERPLATE_DENSITY"] = MetricResult(
                eval_run_id=eval_run_id,
                metric_id="IQ_Q5_BOILERPLATE_DENSITY",
                metric_version="1.0",
                slice_id="all",
                numerator_exact=None,
                denominator_exact=None,
                value_exact=None,
                n_eligible=0,
                n_evaluated=0,
                n_missing=0,
                status="NOT_APPLICABLE",
                population_digest=sha256_canonical_json({"pop": "D_t_clauses", "chars": 0}),
                evidence_manifest_digest=ev_manifest_dig,
                calculation_digest=sha256_canonical_json({"status": "NOT_APPLICABLE"}),
                created_at_utc=created_ts,
            )

        e34_all_atoms = sum(1 for a in facts.atoms if ent_by_atom[a.atom_id].entailment_grade in ("E3", "E4"))
        afd_num = 100 * e34_all_atoms
        afd_den = facts.effective_prose_chars
        metrics["IQ_Q5_AFD"] = MetricResult(
            eval_run_id=eval_run_id,
            metric_id="IQ_Q5_AFD",
            metric_version="1.0",
            slice_id="all",
            numerator_exact=str(afd_num),
            denominator_exact=str(afd_den),
            value_exact=format_exact_fraction(Fraction(afd_num, afd_den)),
            n_eligible=1,
            n_evaluated=1,
            n_missing=0,
            status="COMPUTED",
            population_digest=sha256_canonical_json({"pop": "D_t_brief", "chars": afd_den}),
            evidence_manifest_digest=ev_manifest_dig,
            calculation_digest=sha256_canonical_json({"e34_atoms": e34_all_atoms, "chars": afd_den}),
            created_at_utc=created_ts,
        )

    # Non-noise E3/E4 atom semantic keys for strict A01 invariant verification (Sol P1-10)
    non_noise_e34_keys = sorted(
        a.semantic_key_digest
        for a in facts.atoms
        if ent_by_atom[a.atom_id].entailment_grade in ("E3", "E4")
        and not any(
            r in cand_by_ref and classify_independent_event_materiality(cand_by_ref[r], trade_date=trade_date)["is_noise"]
            for r in a.evidence_refs
        )
    )

    diagnostics = {
        "appendix_citation_errors": list(facts.appendix_citation_errors),
        "p1_q02_violations": p1_q02_violations,
        "noise_details": noise_details,
        "crl_diagnostics": crl_diag,
        "vir_novelty_unknown_atoms": vir_novelty_unknown_atoms,
        "caveat_abuse_ratio_exact": format_exact_fraction(facts.caveat_abuse_ratio_exact) if facts.caveat_abuse_ratio_exact is not None else None,
        "coverage_disguised_modules": [a.module_id for a in disguised_unknowns],
        "false_abstention_modules": [a.module_id for a in app_results if a.outcome == "FALSE_ABSTENTION"],
        "unknown_coverage_modules": [a.module_id for a in app_results if a.applicability == "UNKNOWN"],
        "non_noise_e34_atom_count": len(non_noise_e34_keys),
        "non_noise_e34_atoms_digest": sha256_canonical_json(non_noise_e34_keys),
    }

    return DeterministicEvaluationResult(
        eval_run_id=eval_run_id,
        trade_date=trade_date,
        as_of_utc=as_of_norm,
        facts_report=facts,
        entailment_results=entailments,
        ex_contradictions=ex_list,
        market_ref_check=mkt_check,
        gold_matches=gold_matches,
        applicability_results=app_results,
        metrics=metrics,
        j0_packet=j0_packet,
        j0_receipt=j0_receipt,
        diagnostics=diagnostics,
    )
