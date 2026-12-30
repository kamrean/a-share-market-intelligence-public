"""IQES V1.0 deterministic atomic fact extraction, canonical semantic keys K(a)/V(a), spans, BD & AFD engine."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from fractions import Fraction
import re
from typing import Any, Mapping, Sequence

from .models import Invalid
from .v2_contracts import V2Taxonomy, load_v2_taxonomy
from .v4_iqes_types import (
    format_exact_fraction,
    sha256_canonical_json,
    validate_unicode_span,
)

# Standard V4 module headings -> canonical module ids
MODULE_HEADING_TO_ID: dict[str, str] = {
    "今日核心结论与市场状态": "core_conclusions_market_state",
    "市场主线、资金轮动与异常信号": "themes_rotation_anomalies",
    "重大催化、产业链传导与公司验证": "catalysts_chain_company_verify",
    "宏观变化与风险雷达": "macro_changes_risk_radar",
    "明日情景推演与七日事件雷达": "tomorrow_scenarios_7d_radar",
    "历史判断验证与纠偏": "historical_judgment_verification",
    "我的关注与重要变化": "my_watchlist_changes",
}

# Known deterministic Wave 0 placeholder templates (v4_brief.py:577-579) + generic stock-market filler phrases
KNOWN_TEMPLATE_PLACEHOLDERS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "V4_BRIEF_DEFAULT_MECHANISM_PLACEHOLDER",
        re.compile(r"尚待结合后续订单[、,，]?价格与产能数据确认传导深度"),
    ),
    (
        "V4_BRIEF_DEFAULT_COUNTER_PLACEHOLDER",
        re.compile(r"若落地节奏不及预期或行业竞争加剧[，,]?传导可能受阻"),
    ),
    (
        "V4_BRIEF_DEFAULT_VERIFY_PLACEHOLDER",
        re.compile(r"跟踪后续官方执行细则[、,，]?经营披露及板块相对强度变化"),
    ),
    (
        "GENERIC_OBSERVE_FILLER",
        re.compile(
            r"(?:具体影响仍需进一步观察|后续走势存在(?:较大)?不确定性|建议(?:投资者)?保持关注|"
            r"密切留意市场(?:情绪与)?变化|整体来看(?:市场)?机遇与挑战并存|短期波动(?:可能)?加大(?:[，,]?中长期(?:发展)?前景(?:依然)?可期)?|"
            r"需持续跟踪(?:行业|市场|公司)?基本面变化|受多重因素(?:综合)?影响|市场各方观点存在一定分歧|"
            r"后续需综合考量国内外多方面因素|投资者应理性看待短期波动)"
        ),
    ),
)

# Honest gap & compliance boundary disclosures (MUST NOT inflate BD numerator!)
_COVERAGE_DISCLOSURE_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"成交占比仅为交易活跃度代理[，,]?不代表真实资金净流向"),
    re.compile(r"Wave\s*0\s*暂未接入双层财报池"),
    re.compile(r"缺乏可验证一致预期基准[，,]?标记未知[，,]?不作超预期外推"),
    re.compile(r"本期无新增已确认宏观指标实质偏差"),
    re.compile(r"间接上下游影响待进一步核验"),
    re.compile(r"暂缺足够证据解释|未出现高置信度新增催化|相关行业[:：]直接映射=跨市场/待明确"),
    re.compile(r"数据不足|历史不足|覆盖不足|覆盖缺口|样本不足|冷启动待对比|尚缺真实资金净流"),
    re.compile(r"仅作研究观察参考[，,]?不含评级与买卖价位"),
)

_NAVIGATION_LINE_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"^以下展示本期具备持续强弱特征或显著异动的重点研究方向"),
    re.compile(r"^未来七日事件雷达"),
    re.compile(r"^Wave\s*0\s*量价与广度异常背离"),
    re.compile(r"^受控龙头观察槽位"),
    re.compile(r"^今日结论$"),
    re.compile(r"^三维市场状态"),
)

# Six-dimension information-bearing regexes (F, B, M, C, T, X)
_DIM_F_NUMERIC_OR_FACT_RE = re.compile(
    r"(?:[+-]?\d+(?:\.\d+)?\s*(?:%|个百分点|bp|BP|亿元|万元|元|美元|亿美元|家|个行业|个|倍|日|天)|"
    r"\b20\d{2}-\d{2}-\d{2}\b|20\d{2}\s*(?:Q[1-4]|年(?:报|度|一季|半年|三季))|"
    r"直接映射=(?!跨市场|待明确)(?:SW_[A-Z_]+|[\u4e00-\u9fff]{2,})|"
    r"上涨行业(?:数)?\s*=\s*\d+\s*/\s*\d+|市场三维状态[:：]结构=|触发立即降级风险提示|涨幅居前|跌幅居前|"
    r"(?:签署|中标|发布|获批|停产|违约|兑现|失效|延期|取消|立案|重组|变更|预增|预减|降准|降息|加息|上涨行业数|前5行业成交占比))"
)
_DIM_B_BENCHMARK_RE = re.compile(
    r"(?:相对基准|相对上证|相对大盘|较前\s*\d+\s*日均值|较昨日|较上期|同比|环比|对比|预期基准|一致预期|历史均值|60日标准化|高于|低于|落后|跑赢|差值)"
)
_DIM_M_MECHANISM_RE = re.compile(
    r"(?:(?:订单|产能|毛利率|资本开支|capex|库存|价格|成本|需求|供给|流动性|利率|汇率|估值|盈利|利润|营收|现金流|出货量|良率|装机|并网).{0,16}"
    r"(?:推动|拉动|传导|承压|改善|提升|扩张|收缩|挤压|修复|回暖|分化|放大|下降|上升|释放|兑现|拖累|增厚))"
)
_DIM_C_COUNTER_RE = re.compile(
    r"(?:反方|证伪|替代解释|但尚(?:未|不能)|但需警惕|若.{2,24}(?:未能|不及|取消|延期|走弱|跌破|逆转|恶化|证伪)|抵消|未必|并不能据此确认)"
)
_DIM_T_TARGET_HORIZON_RE = re.compile(
    r"(?:(?:下一交易日|明日|未来[一二三四五六七\d]+[个日天]|20\d{2}-\d{2}-\d{2}|T\+[135]|5日|20日|60日|本季度|半年度|年度).{0,24}"
    r"(?:观察|验证|跟踪|修复|广度|超额|成交|订单|交付|结果|试验|落地|公布|指标)|"
    r"(?:验证节点|观察指标|重点观察|优先提醒).{1,24}(?:20\d{2}-\d{2}-\d{2}|明日|下一交易日|5日|20日|订单|广度|超额|成交))"
)
_DIM_X_INVALIDATION_RE = re.compile(
    r"(?:(?:失效条件|解除条件|证伪|失效)[:：=]?.{2,}|若.{2,24}(?:则失效|即失效|推翻|证伪)|"
    r"(?:降至|跌破|扩至|升至|低于|高于|超过)\s*[+-]?\d+(?:\.\d+)?\s*(?:%|个百分点|个|家|日))"
)

# Counterfactual subject-substitution filler pattern (beats A06 & A12 smooth boilerplate)
_COUNTERFACTUAL_GENERIC_FRAME_RE = re.compile(
    r"(?:受多重因素|短期(?:波动|震荡|承压|情绪)|中长期(?:发展|前景|趋势|逻辑)|机遇与挑战|保持关注|持续跟踪|"
    r"进一步观察|理性看待|存在(?:一定)?不确定性|市场情绪(?:整体)?|总体(?:来看|而言)|综合来看|有待观察|值得(?:继续)?留意|"
    r"表现(?:较为)?(?:活跃|平淡|分化)|资金博弈(?:有所)?加剧|后续(?:表现|动向)仍需关注)"
)

_CITATION_TAG_RE = re.compile(r"\[([ME]\d+)\]")
_APPENDIX_MAP_LINE_RE = re.compile(r"^\s*-\s*\*\*\[([ME]\d+)\]\*\*\s*`([^`]+)`")
_HEADING_H2_RE = re.compile(r"^##\s+(.+?)\s*$")
_HEADING_H3_RE = re.compile(r"^###\s+(.+?)\s*$")

# Market / sector numeric patterns in rendered V4 prose
_SECTOR_LINE_RE = re.compile(
    r"^\s*-\s*\*\*(?P<name>[^（(]+)（(?P<state>[^）)]+)）\*\*："
    r"相对基准1日/5日/20日超额=(?P<r1>[^/]+)/(?P<r5>[^/]+)/(?P<r20>[^，,]+)[，,]?"
    r"60日标准化异动=(?P<z>[^；;\[\n]+)(?P<tail>.*)$"
)
_BREADTH_RATIO_RE = re.compile(r"(?:上涨行业(?:数)?\s*[=＝:：为]?\s*(?P<up>\d+)\s*/\s*(?P<tot>\d+)|(?P<tot2>\d+)\s*个行业(?:中)?(?:仅|有)\s*(?P<up2>\d+)\s*个(?:上涨|录得上涨))")
_TOP5_SHARE_RE = re.compile(r"前\s*5\s*行业成交占比\s*[=＝:：为]?\s*(?P<val>[+-]?\d+(?:\.\d+)?)\s*(?P<unit>%|个百分点|bp|BP)?")
_AMOUNT_RE = re.compile(r"(?<![\d,])(?P<val>[+-]?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?)\s*(?P<unit>亿美元|亿元|万元|美元|元)")
_PCT_OR_BP_RE = re.compile(r"(?<![\d,])(?P<val>[+-]?\d+(?:\.\d+)?)\s*(?P<unit>个百分点|%|bp|BP)")
_PERIOD_TOKEN_RE = re.compile(r"(20\d{2}\s*(?:Q[1-4]|H[12]|年度|年报|半年度|半年报|一季报|三季报|年))", re.IGNORECASE)
_ISO_DATE_RE = re.compile(r"\b(20\d{2}-\d{2}-\d{2})\b")

# Expectation & causality claim triggers (used by J0 for P1-Q01 / A07 / A08 / A09 / A11; P2-02 aligned)
_CLAIMS_SURPRISE_RE = re.compile(
    r"(?:(?<!不作)(?<!并非)(?<!未见)(?<!没有)(?<!并未)(?<!未)(?<!无)(?<!未出现)"
    r"(?:大超(?:市场|一致|分析师)?预期|超(?:出)?(?:市场|一致|分析师)?预期|"
    r"高于(?:市场|一致|分析师)?预期|好于(?:市场|一致|分析师)?预期|"
    r"低于(?:市场|一致|分析师)?预期|弱于(?:市场|一致|分析师)?预期|"
    r"不及(?:市场|一致|分析师)?预期|显著偏离预期|并出现实质偏离|出现实质偏离))"
)
_CLAIMS_CONSENSUS_RE = re.compile(r"(?:(?<!缺乏可验证)(?<!无)(?<!缺乏)(?:分析师一致预期|市场一致预期|一致预期))")
_CLAIMS_INTRADAY_CAUSAL_RE = re.compile(
    r"(?:(?:受|因|由于|随着).{1,36}(?:推动|带动|刺激|催化|引发|导致|拖累).{0,24}(?:今日|当日|日内|盘中|早盘|午后).{0,12}(?:大涨|大跌|上涨|下跌|走强|走弱|拉升|跳水|领涨|领跌|涨停|跌停)|"
    r"(?:带动|引发|推动|导致|刺激).{0,16}(?:今日|当日|日内|盘中|早盘|午后).{0,12}(?:全线)?(?:大涨|大跌|上涨|下跌|走强|走弱|拉升|跳水|领涨|领跌|涨停|跌停)|"
    r"(?:今日|当日|日内|盘中).{0,16}(?:大涨|大跌|上涨|下跌|走强|走弱|领涨|领跌|涨停|跌停).{0,16}(?:主要|系|源于|归因于|受.{0,12}推动))"
)
_NEG_POLARITY_RE = re.compile(r"(?:下跌|大跌|走弱|承压|回落|普跌|恶化|收缩|停产|违约|取消|延期|失效|下降|预减|亏损|降级|偏弱|低于预期|不及预期)")
_POS_POLARITY_RE = re.compile(r"(?:上涨|大涨|走强|领涨|普涨|改善|修复|扩张|签署|中标|获批|兑现|预增|增长|持续强势|偏强|超预期|高于预期)")

_BENCHMARK_ALIASES: dict[str, str] = {
    "000001.SH": "000001.SH",
    "上证指数": "000001.SH",
    "沪指": "000001.SH",
    "上证综指": "000001.SH",
    "399001.SZ": "399001.SZ",
    "深证成指": "399001.SZ",
    "深成指": "399001.SZ",
    "399006.SZ": "399006.SZ",
    "创业板指": "399006.SZ",
}


@dataclass(frozen=True, slots=True)
class ExtractedSpan:
    span_id: str
    doc_id: str
    start_offset: int
    end_offset: int
    quote: str
    quote_sha256: str
    relation: str


@dataclass(frozen=True, slots=True)
class ExtractedAtom:
    atom_id: str
    semantic_key_digest: str
    version_key_digest: str
    event_family_id: str
    subject_id: str
    predicate: str
    object_id: str | None
    value_exact: str | None
    unit: str | None
    period: str | None
    scope: str
    polarity: str
    modality: str
    time_window: str
    status: str
    extraction_status: str
    evidence_refs: tuple[str, ...]
    citation_tags: tuple[str, ...]
    source_spans: tuple[ExtractedSpan, ...]
    layers_present: tuple[str, ...]
    is_important_fact: bool
    raw_claims: tuple[str, ...]
    metadata: Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class ProseClause:
    clause_id: str
    doc_id: str
    module_id: str
    start_offset: int
    end_offset: int
    quote: str
    effective_text: str
    char_len: int
    role: str
    features: Mapping[str, bool]
    counterfactual_templated: bool
    is_boilerplate: bool
    matched_template_code: str | None


@dataclass(frozen=True, slots=True)
class DeliveredEventSlot:
    module_id: str  # catalysts_chain_company_verify | seven_day_event_radar
    slot_rank: int  # 1-based rank WITHIN this module!
    title: str
    raw_text: str
    event_date: str | None
    time_bucket_zh: str | None
    citation_tags: tuple[str, ...]
    evidence_refs: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class FactExtractionReport:
    citation_map: Mapping[str, str]
    appendix_citation_errors: tuple[str, ...]
    atoms: tuple[ExtractedAtom, ...]
    raw_atom_occurrences: int
    cross_layer_duplicate_count: int
    clauses: tuple[ProseClause, ...]
    effective_prose_chars: int
    boilerplate_chars: int
    eligible_prose_chars: int
    boilerplate_density_exact: Fraction | None
    caveat_chars: int
    caveat_abuse_ratio_exact: Fraction | None
    rendered_modules: tuple[str, ...]
    rendered_submodules: tuple[str, ...]
    delivered_catalyst_slots: tuple[DeliveredEventSlot, ...]
    delivered_radar_slots: tuple[DeliveredEventSlot, ...]
    module_sections: Mapping[str, str]


def normalize_numeric_value_and_unit(raw_value: str | int | float | Decimal | Fraction, raw_unit: str | None) -> tuple[str, str]:
    """Normalize numeric amounts, percentages, and basis points into canonical exact Fraction strings (MQ03)."""
    if type(raw_value) is bool:
        raise Invalid("iqes_facts_bool_numeric_forbidden")
    if isinstance(raw_value, Fraction):
        frac = raw_value
    else:
        s = str(raw_value).strip().replace(",", "").replace("+", "")
        try:
            d = Decimal(s)
        except (InvalidOperation, ValueError):
            raise Invalid(f"iqes_facts_invalid_numeric:{raw_value!r}") from None
        if not d.is_finite():
            raise Invalid(f"iqes_facts_non_finite_numeric:{raw_value!r}")
        frac = Fraction(d)

    u = (raw_unit or "").strip()
    u_low = u.lower()
    if u in ("亿元", "亿"):
        return format_exact_fraction(frac * Fraction(100_000_000, 1)), "CNY"
    if u in ("万元", "万"):
        return format_exact_fraction(frac * Fraction(10_000, 1)), "CNY"
    if u in ("元", "人民币", "cny", "CNY"):
        return format_exact_fraction(frac), "CNY"
    if u == "亿美元":
        return format_exact_fraction(frac * Fraction(100_000_000, 1)), "USD"
    if u in ("美元", "USD", "usd"):
        return format_exact_fraction(frac), "USD"
    if u_low == "bp":
        return format_exact_fraction(frac / Fraction(100, 1)), "pct_points"
    if u in ("%", "个百分点", "百分点") or u_low in ("pct", "pct_points"):
        return format_exact_fraction(frac), "pct_points"
    if u in ("家", "个行业", "个", "席", "条"):
        return format_exact_fraction(frac), "count"
    if u in ("日", "天", "个交易日"):
        return format_exact_fraction(frac), "days"
    if u in ("倍", "x", "X"):
        return format_exact_fraction(frac), "ratio"
    return format_exact_fraction(frac), (u_low or "scalar")


def _build_sector_lookup(taxonomy: V2Taxonomy | None = None) -> tuple[dict[str, str], dict[str, str]]:
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    zh_to_code: dict[str, str] = {}
    code_to_zh: dict[str, str] = {}
    for spec in tax.sectors:
        zh_to_code[str(spec.name_zh)] = str(spec.sector_code)
        code_to_zh[str(spec.sector_code)] = str(spec.name_zh)
    return zh_to_code, code_to_zh


def normalize_subject_id(raw_subject: str, *, sector_zh_to_code: Mapping[str, str]) -> str:
    """Normalize company/sector/benchmark names into canonical subject IDs (MQ03)."""
    s = raw_subject.strip()
    if not s:
        return "UNKNOWN_SUBJECT"
    # Strip stock-code shell like "[688012 中微半导体]" -> "中微半导体"
    m_shell = re.match(r"^[\[\【]\s*(?:00|30|60|68|83|87|43|92)\d{4}\s+([^\[\]\【\】]{1,32})\s*[\]\】]$", s)
    if m_shell:
        s = m_shell.group(1).strip()
    if s in _BENCHMARK_ALIASES:
        return _BENCHMARK_ALIASES[s]
    if s in sector_zh_to_code:
        return sector_zh_to_code[s]
    if s.startswith("SW_"):
        return s
    # Strip trailing generic corporate suffixes for canonical matching
    s_clean = re.sub(r"(?:股份有限公司|有限公司|集团股份|集团|板块|行业)$", "", s).strip()
    if s_clean in sector_zh_to_code:
        return sector_zh_to_code[s_clean]
    return (s_clean or s).lower()


def normalize_predicate(raw_predicate: str) -> str:
    """Collapse synonym financial predicates to canonical keys (prevents A05 paraphrase inflation)."""
    p = raw_predicate.strip().lower()
    mapping = {
        "r1": "excess_return",
        "r5": "excess_return",
        "r20": "excess_return",
        "超额收益": "excess_return",
        "相对收益": "excess_return",
        "跑赢": "excess_return",
        "落后": "excess_return",
        "z60": "z_score_60d",
        "标准化异动": "z_score_60d",
        "上涨行业": "market_breadth_up_count",
        "行业上涨家数": "market_breadth_up_count",
        "市场广度": "market_breadth_up_count",
        "前5行业成交占比": "top5_turnover_share",
        "成交集中度": "top5_turnover_share",
        "成交占比": "turnover_share",
        "成交份额": "turnover_share",
        "超预期": "expectation_deviation",
        "低于预期": "expectation_deviation",
        "实质偏离": "expectation_deviation",
        "预期偏离": "expectation_deviation",
        "预期基准": "expectation_deviation",
        "持续强势": "hysteresis_state",
        "强势减弱": "hysteresis_state",
        "相对改善": "hysteresis_state",
        "相对弱势": "hysteresis_state",
        "立即降级": "hysteresis_state",
        "签署合同": "corporate_contract",
        "采购合同": "corporate_contract",
        "重大合同": "corporate_contract",
        "中标": "corporate_contract",
        "业绩预告": "earnings_disclosure",
        "业绩快报": "earnings_disclosure",
        "停产": "operating_halt",
        "停工": "operating_halt",
        "违约": "credit_default",
        "政策发布": "policy_release",
    }
    for k, v in mapping.items():
        if k in p:
            return v
    return re.sub(r"\s+", "_", p) or "general_fact"


def canonical_semantic_key_digest(
    *,
    subject_id: str,
    predicate: str,
    object_id: str | None,
    period: str | None,
    unit: str | None,
    scope: str,
    polarity: str,
) -> str:
    """Compute canonical K(a) digest per IQES_Architecture_Plan §5.1."""
    return sha256_canonical_json(
        {
            "subject": subject_id,
            "predicate": predicate,
            "object": object_id or "",
            "period": (period or "").strip().upper(),
            "unit": (unit or "").strip(),
            "scope": scope.strip().lower(),
            "polarity": polarity.strip().lower(),
        }
    )


def canonical_version_key_digest(
    *,
    semantic_key_digest: str,
    value_exact: str | None,
    status: str,
    evidence_version: str,
) -> str:
    """Compute canonical V(a) digest per IQES_Architecture_Plan §5.1."""
    return sha256_canonical_json(
        {
            "semantic_key_digest": semantic_key_digest,
            "value_exact": value_exact or "",
            "status": status.strip().lower(),
            "evidence_version": evidence_version.strip(),
        }
    )


def parse_verification_appendix_citations(
    verification_appendix_md: str,
    *,
    snapshot: Mapping[str, Any] | None = None,
) -> tuple[dict[str, str], tuple[str, ...]]:
    """Parse [M1]/[E1] -> evidence_ref mappings from Layer 3 Verification Appendix and cross-check snapshot."""
    cmap: dict[str, str] = {}
    errors: list[str] = []
    ev_reg = (snapshot or {}).get("evidence_registry") if isinstance(snapshot, Mapping) else None
    for line in verification_appendix_md.splitlines():
        m = _APPENDIX_MAP_LINE_RE.match(line)
        if not m:
            continue
        tag, ref = m.group(1), m.group(2).strip()
        if tag in cmap and cmap[tag] != ref:
            errors.append(f"appendix_duplicate_conflicting_tag:{tag}")
        cmap[tag] = ref
        if isinstance(ev_reg, Mapping) and ref not in ev_reg:
            errors.append(f"appendix_tag_missing_in_snapshot_registry:{tag}:{ref}")
    return cmap, tuple(errors)


def _make_verified_span(
    *,
    doc_id: str,
    doc_text: str,
    start_offset: int,
    end_offset: int,
    relation: str = "CLAIM",
) -> ExtractedSpan:
    capped_end = min(end_offset, start_offset + 240)
    quote = doc_text[start_offset:capped_end]
    iq_sp = validate_unicode_span(
        {"doc_id": doc_id, "start": start_offset, "end": capped_end, "quote": quote, "relation": relation},
        {doc_id: doc_text},
        max_quote_chars=240,
    )
    sid = f"sp_{sha256_canonical_json({'doc': doc_id, 's': start_offset, 'e': capped_end, 'q': iq_sp.quote_sha256, 'r': relation})[:20]}"
    return ExtractedSpan(
        span_id=sid,
        doc_id=doc_id,
        start_offset=start_offset,
        end_offset=capped_end,
        quote=quote,
        quote_sha256=iq_sp.quote_sha256,
        relation=relation,
    )


def _strip_markdown_syntax(text: str) -> str:
    """Strip markdown structural formatting, inline citation tags, and HTML comments to get effective prose."""
    cleaned = re.sub(r"<!--.*?-->", "", text)
    cleaned = _CITATION_TAG_RE.sub("", cleaned)
    cleaned = cleaned.replace("**", "").replace("__", "").replace("`", "")
    cleaned = re.sub(r"^\s*#{1,6}\s*", "", cleaned)
    cleaned = re.sub(r"^\s*[-*+]\s*", "", cleaned)
    cleaned = re.sub(r"^\s*\d+\.\s*", "", cleaned)
    cleaned = cleaned.strip("*")
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned


def _has_asserted_expectation_surprise(text: str) -> bool:
    """Detect factual expectation-surprise assertions while excluding hypothetical counterarguments ('若...不及预期')."""
    if re.search(r"^(?:反方解释|验证节点与失效条件)[:：]", text.strip()):
        return False
    for m in _CLAIMS_SURPRISE_RE.finditer(text):
        prefix = text[max(0, m.start() - 24) : m.start()]
        if re.search(r"(?:若|如果|如|一旦|假如|倘若)", prefix):
            continue
        return True
    return False


def _infer_quick_summary_event_refs(line_text: str, snapshot: Mapping[str, Any] | None) -> tuple[str, ...]:
    """Bind Layer 1 zero-citation Quick Summary event claims to same-snapshot displayed event evidence refs."""
    if not isinstance(snapshot, Mapping):
        return ()
    ev_an = snapshot.get("events_analysis") or {}
    refs: list[str] = []
    for pool_key in ("today_catalysts", "selected_radar"):
        for c in ev_an.get(pool_key) or []:
            if not isinstance(c, Mapping):
                continue
            subj = str(c.get("subject") or "").strip()
            title = str(c.get("title") or "").strip()
            m_shell = re.match(
                r"^\s*[\[\【]\s*(?:00|30|60|68|83|87|43|92)\d{4}\s+([^\[\]\【\】]{1,24})\s*[\]\】]\s*",
                title,
            )
            shell_subj = m_shell.group(1).strip() if m_shell else ""
            title_stripped = re.sub(
                r"^\s*[\[\【]\s*(?:00|30|60|68|83|87|43|92)\d{4}\s+([^\[\]\【\】]{1,24})\s*[\]\】]\s*",
                r"\1",
                title,
            ).strip()
            if (
                (subj and len(subj) >= 2 and subj in line_text)
                or (shell_subj and len(shell_subj) >= 2 and shell_subj in line_text)
                or (title and len(title) >= 6 and title[:8] in line_text)
                or (title_stripped and len(title_stripped) >= 6 and title_stripped[:8] in line_text)
            ):
                for r in c.get("evidence_refs") or []:
                    rs = str(r)
                    if rs not in refs:
                        refs.append(rs)
    return tuple(refs)


def _count_effective_prose_chars(text: str) -> int:
    """Count non-whitespace, non-pure-punctuation effective prose characters."""
    s = _strip_markdown_syntax(text)
    s = re.sub(r"[\s|｜\-—_=~*#>\[\]（）()【】《》“”\"'‘’：:；;，,。\.、!！?？/\\]+", "", s)
    return len(s)


def _detect_polarity(text: str, numeric_val: Fraction | None = None) -> str:
    if numeric_val is not None:
        if numeric_val > 0:
            return "positive"
        if numeric_val < 0:
            return "negative"
        return "neutral"
    has_neg = bool(_NEG_POLARITY_RE.search(text))
    has_pos = bool(_POS_POLARITY_RE.search(text))
    if has_neg and not has_pos:
        return "negative"
    if has_pos and not has_neg:
        return "positive"
    return "neutral"


def _parse_display_decimal_or_none(raw: str) -> tuple[str, str, Fraction] | None:
    s = raw.strip()
    if not s or any(tok in s for tok in ("数据不足", "历史不足", "未知", "缺口", "无", "insufficient", "missing", "N/A")):
        return None
    m = _PCT_OR_BP_RE.search(s)
    if m:
        val_str, unit_str = normalize_numeric_value_and_unit(m.group("val"), m.group("unit"))
        num_f = Fraction(Decimal(m.group("val").replace("+", "")))
        if m.group("unit").lower() == "bp":
            num_f /= Fraction(100, 1)
        return val_str, unit_str, num_f
    m_plain = re.search(r"([+-]?\d+(?:\.\d+)?)", s)
    if m_plain:
        val_str, unit_str = normalize_numeric_value_and_unit(m_plain.group(1), "scalar")
        return val_str, unit_str, Fraction(Decimal(m_plain.group(1).replace("+", "")))
    return None


def _is_counterfactual_templated(
    effective_text: str,
    *,
    sector_zh_to_code: Mapping[str, str],
) -> bool:
    """Subject counterfactual substitution test: replacing entity/sector names with unrelated entity leaves valid filler."""
    if len(effective_text) < 8:
        return False
    # Structured state/dimension table rows carry explicit state transitions, never generic narrative filler
    if effective_text.startswith("|") and effective_text.endswith("|"):
        return False
    # If sentence carries concrete numeric figures, dates, report periods, benchmarks, or causal chain variables -> NOT filler
    if _DIM_F_NUMERIC_OR_FACT_RE.search(effective_text):
        return False
    if _DIM_B_BENCHMARK_RE.search(effective_text):
        return False
    if _DIM_M_MECHANISM_RE.search(effective_text):
        return False
    if _DIM_X_INVALIDATION_RE.search(effective_text):
        return False
    # Replace known sector names or company prefixes with unrelated dummy subject
    substituted = effective_text
    for zh_name in sorted(sector_zh_to_code.keys(), key=len, reverse=True):
        if zh_name in substituted:
            substituted = substituted.replace(zh_name, "南极企鹅养殖")
    return bool(_COUNTERFACTUAL_GENERIC_FRAME_RE.search(substituted))


def analyze_prose_clauses(
    standard_brief_md: str,
    *,
    doc_id: str = "STANDARD_BRIEF",
    sector_zh_to_code: Mapping[str, str] | None = None,
) -> tuple[tuple[ProseClause, ...], tuple[str, ...], dict[str, str], int, int, int, Fraction | None, int, Fraction | None]:
    """Split Standard Brief into minimal semantic clauses with role tags, 6D F/B/M/C/T/X features & exact BD."""
    if sector_zh_to_code is None:
        sector_zh_to_code, _ = _build_sector_lookup()

    clauses: list[ProseClause] = []
    rendered_modules: list[str] = []
    module_chunks: dict[str, list[str]] = {}
    current_module = "preamble"

    pos = 0
    lines = standard_brief_md.splitlines(keepends=True)
    for raw_line in lines:
        line_start = pos
        pos += len(raw_line)
        line_no_nl = raw_line.rstrip("\r\n")
        stripped = line_no_nl.strip()
        if not stripped:
            continue
        if stripped.startswith("<!--") and stripped.endswith("-->"):
            continue

        # Module H2 heading
        m_h2 = _HEADING_H2_RE.match(stripped)
        if m_h2:
            heading_txt = m_h2.group(1).strip()
            mod_id = MODULE_HEADING_TO_ID.get(heading_txt, f"custom_{sha256_canonical_json(heading_txt)[:8]}")
            current_module = mod_id
            if mod_id not in rendered_modules:
                rendered_modules.append(mod_id)
            module_chunks.setdefault(mod_id, []).append(line_no_nl)
            s_off = line_start + line_no_nl.find(stripped)
            e_off = s_off + len(stripped)
            clauses.append(
                ProseClause(
                    clause_id=f"cl_{len(clauses) + 1:04d}",
                    doc_id=doc_id,
                    module_id=current_module,
                    start_offset=s_off,
                    end_offset=e_off,
                    quote=standard_brief_md[s_off:e_off],
                    effective_text=_strip_markdown_syntax(stripped),
                    char_len=_count_effective_prose_chars(stripped),
                    role="navigation",
                    features={"F": False, "B": False, "M": False, "C": False, "T": False, "X": False},
                    counterfactual_templated=False,
                    is_boilerplate=False,
                    matched_template_code=None,
                )
            )
            continue

        module_chunks.setdefault(current_module, []).append(line_no_nl)

        # Skip pure markdown table separator rows like "|---|---|"
        if re.match(r"^\|[\s:\-|]+\|$", stripped):
            continue
        # H1 title or table header row -> navigation
        if stripped.startswith("# ") or (
            stripped.startswith("|")
            and any(hdr in stripped for hdr in ("| 维度 |", "| 情景 |", "| 板块 |", "| 方向 |"))
        ):
            s_off = line_start + line_no_nl.find(stripped)
            e_off = s_off + len(stripped)
            clauses.append(
                ProseClause(
                    clause_id=f"cl_{len(clauses) + 1:04d}",
                    doc_id=doc_id,
                    module_id=current_module,
                    start_offset=s_off,
                    end_offset=e_off,
                    quote=standard_brief_md[s_off:e_off],
                    effective_text=_strip_markdown_syntax(stripped),
                    char_len=_count_effective_prose_chars(stripped),
                    role="navigation",
                    features={"F": False, "B": False, "M": False, "C": False, "T": False, "X": False},
                    counterfactual_templated=False,
                    is_boilerplate=False,
                    matched_template_code=None,
                )
            )
            continue

        # H3 card title -> navigation/header (facts are extracted separately by atom extractor)
        if _HEADING_H3_RE.match(stripped):
            s_off = line_start + line_no_nl.find(stripped)
            e_off = s_off + len(stripped)
            clauses.append(
                ProseClause(
                    clause_id=f"cl_{len(clauses) + 1:04d}",
                    doc_id=doc_id,
                    module_id=current_module,
                    start_offset=s_off,
                    end_offset=e_off,
                    quote=standard_brief_md[s_off:e_off],
                    effective_text=_strip_markdown_syntax(stripped),
                    char_len=_count_effective_prose_chars(stripped),
                    role="navigation",
                    features={"F": False, "B": False, "M": False, "C": False, "T": False, "X": False},
                    counterfactual_templated=False,
                    is_boilerplate=False,
                    matched_template_code=None,
                )
            )
            continue

        # Split line into minimal clauses by Chinese/English sentence terminators or table cell delimiters
        # while preserving EXACT offsets inside `standard_brief_md`!
        raw_segments: list[tuple[int, int]] = []
        if stripped.startswith("|") and stripped.endswith("|"):
            # Table body row: treat entire row as one structured semantic clause (avoid fracturing scenario columns)
            s_off = line_start + line_no_nl.find(stripped)
            raw_segments.append((s_off, s_off + len(stripped)))
        else:
            cursor = 0
            for m_sep in re.finditer(r"[。；;！!？?]+", line_no_nl):
                seg_end = m_sep.end()
                seg_txt = line_no_nl[cursor:seg_end]
                ls = len(seg_txt) - len(seg_txt.lstrip())
                rs = len(seg_txt) - len(seg_txt.rstrip())
                if seg_end - rs > cursor + ls:
                    raw_segments.append((line_start + cursor + ls, line_start + seg_end - rs))
                cursor = seg_end
            if cursor < len(line_no_nl):
                rem = line_no_nl[cursor:]
                ls = len(rem) - len(rem.lstrip())
                rs = len(rem) - len(rem.rstrip())
                if len(line_no_nl) - rs > cursor + ls:
                    raw_segments.append((line_start + cursor + ls, line_start + len(line_no_nl) - rs))

        for s_off, e_off in raw_segments:
            quote = standard_brief_md[s_off:e_off]
            eff = _strip_markdown_syntax(quote)
            eff_len = _count_effective_prose_chars(quote)
            if eff_len == 0:
                # Pure citation tag or symbol
                if _CITATION_TAG_RE.search(quote):
                    clauses.append(
                        ProseClause(
                            clause_id=f"cl_{len(clauses) + 1:04d}",
                            doc_id=doc_id,
                            module_id=current_module,
                            start_offset=s_off,
                            end_offset=e_off,
                            quote=quote,
                            effective_text=eff,
                            char_len=0,
                            role="citation",
                            features={"F": False, "B": False, "M": False, "C": False, "T": False, "X": False},
                            counterfactual_templated=False,
                            is_boilerplate=False,
                            matched_template_code=None,
                        )
                    )
                continue

            # Check role priority: navigation -> coverage_disclosure -> template_placeholder -> necessary_caveat -> research_content
            matched_tpl: str | None = None
            for tpl_code, tpl_re in KNOWN_TEMPLATE_PLACEHOLDERS:
                if tpl_re.search(eff):
                    matched_tpl = tpl_code
                    break

            if any(p.search(eff) for p in _NAVIGATION_LINE_PATTERNS):
                role = "navigation"
                features = {"F": False, "B": False, "M": False, "C": False, "T": False, "X": False}
                cf_tpl = False
                is_bp = False
            elif any(p.search(eff) for p in _COVERAGE_DISCLOSURE_PATTERNS):
                role = "coverage_disclosure"
                features = {"F": False, "B": False, "M": False, "C": False, "T": False, "X": False}
                cf_tpl = False
                is_bp = False
            elif matched_tpl is not None:
                role = "template_placeholder"
                features = {"F": False, "B": False, "M": False, "C": False, "T": False, "X": False}
                cf_tpl = True
                is_bp = True
            else:
                f_flag = bool(_DIM_F_NUMERIC_OR_FACT_RE.search(eff))
                b_flag = bool(_DIM_B_BENCHMARK_RE.search(eff))
                m_flag = bool(_DIM_M_MECHANISM_RE.search(eff))
                c_flag = bool(_DIM_C_COUNTER_RE.search(eff))
                t_flag = bool(_DIM_T_TARGET_HORIZON_RE.search(eff))
                x_flag = bool(_DIM_X_INVALIDATION_RE.search(eff))
                features = {"F": f_flag, "B": b_flag, "M": m_flag, "C": c_flag, "T": t_flag, "X": x_flag}
                cf_tpl = _is_counterfactual_templated(eff, sector_zh_to_code=sector_zh_to_code)

                # Necessary caveat: explicit risk/condition warning carrying specific variable/condition (not generic filler)
                is_specific_caveat = bool(
                    not cf_tpl
                    and (c_flag or x_flag)
                    and any(k in eff for k in ("风险", "解除条件", "失效", "证伪", "不能据此确认", "需警惕", "严禁"))
                    and not f_flag
                    and not m_flag
                )
                if is_specific_caveat:
                    role = "necessary_caveat"
                    is_bp = False
                else:
                    role = "research_content"
                    if cf_tpl:
                        features = {"F": False, "B": False, "M": False, "C": False, "T": False, "X": False}
                        is_bp = True
                    else:
                        is_bp = not any(features.values())

            clauses.append(
                ProseClause(
                    clause_id=f"cl_{len(clauses) + 1:04d}",
                    doc_id=doc_id,
                    module_id=current_module,
                    start_offset=s_off,
                    end_offset=e_off,
                    quote=quote,
                    effective_text=eff,
                    char_len=eff_len,
                    role=role,
                    features=features,
                    counterfactual_templated=cf_tpl,
                    is_boilerplate=is_bp,
                    matched_template_code=matched_tpl,
                )
            )

    eligible_clauses = [c for c in clauses if c.role in ("research_content", "template_placeholder")]
    eligible_chars = sum(c.char_len for c in eligible_clauses)
    boilerplate_chars = sum(c.char_len for c in eligible_clauses if c.is_boilerplate)
    effective_prose_chars = sum(
        c.char_len for c in clauses if c.role not in ("navigation", "citation")
    )
    caveat_chars = sum(c.char_len for c in clauses if c.role in ("necessary_caveat", "coverage_disclosure"))

    bd_exact = Fraction(boilerplate_chars, eligible_chars) if eligible_chars > 0 else None
    caveat_ratio = Fraction(caveat_chars, effective_prose_chars) if effective_prose_chars > 0 else None
    module_sections = {k: "\n".join(v) for k, v in module_chunks.items()}
    return (
        tuple(clauses),
        tuple(rendered_modules),
        module_sections,
        effective_prose_chars,
        boilerplate_chars,
        eligible_chars,
        bd_exact,
        caveat_chars,
        caveat_ratio,
    )


def _resolve_refs_from_tags(tags: Sequence[str], citation_map: Mapping[str, str]) -> tuple[tuple[str, ...], tuple[str, ...]]:
    refs: list[str] = []
    uniq_tags: list[str] = []
    for t in tags:
        if t not in uniq_tags:
            uniq_tags.append(t)
        mapped = citation_map.get(t)
        if mapped and mapped not in refs:
            refs.append(mapped)
        elif not mapped:
            missing_ref = f"UNMAPPED_TAG:{t}"
            if missing_ref not in refs:
                refs.append(missing_ref)
    return tuple(refs), tuple(uniq_tags)


def _infer_event_family_id(
    *,
    subject_id: str,
    predicate: str,
    evidence_refs: Sequence[str],
    snapshot: Mapping[str, Any] | None,
) -> str:
    """Bind each atom to a canonical event_family_id to cap VIR weight per event family (MQ03 anti-gaming)."""
    if isinstance(snapshot, Mapping):
        ev_reg = snapshot.get("evidence_registry") or {}
        ev_cands = (snapshot.get("events_analysis") or {}).get("all_candidates") or []
        cand_by_ref: dict[str, Mapping[str, Any]] = {}
        for c in ev_cands:
            if isinstance(c, Mapping):
                for r in c.get("evidence_refs") or []:
                    cand_by_ref[str(r)] = c
        for ref in evidence_refs:
            if ref in cand_by_ref:
                c = cand_by_ref[ref]
                ck = str(c.get("canonical_key") or c.get("event_id") or "").strip()
                if ck:
                    return f"fam:ev:{ck}"
            meta = ev_reg.get(ref) if isinstance(ev_reg, Mapping) else None
            if isinstance(meta, Mapping) and meta.get("event_id"):
                return f"fam:ev:{meta['event_id']}"
            if ref.startswith("mkt:"):
                return f"fam:mkt:{subject_id}:{predicate}"
    return f"fam:doc:{subject_id}:{predicate}"


_ENTITY_VERB_BOUNDARY_RE = re.compile(
    r"(?:关于|签署|中标|发布|拟发布|公布|召开|回复|获批|停产|停工|违约|注销|选举|聘任|披露|预计|20\d{2}|年度|半年度|季度|：|:|\s)"
)
_FREE_ENTITY_ACTION_RE = re.compile(
    r"(?:(?:聚焦|关注|公司|机构|龙头|主体)[:：]?\s*)?(?P<ent>[\u4e00-\u9fffA-Za-z0-9]{2,14}?)(?=签署|签订|签约|达成|中标|发布|拟发布|公布|披露|获批|取得|获得|停产|停工|违约|业绩|公告|回购|重组|并购|扩产|投产)"
)


def _extract_subject_from_title_or_line(
    text: str,
    *,
    sector_zh_to_code: Mapping[str, str],
    snapshot: Mapping[str, Any] | None = None,
    prefer_company_over_sector: bool = False,
) -> str:
    """Extract clean company/institution/sector subject without greedily swallowing verbs/objects (Carbon P1-02)."""
    s = text.strip()
    m_shell = re.match(r"^[\[\【]?\s*(?:00|30|60|68|83|87|43|92)\d{4}\s+([^\[\]\【\】\s]{1,24})\s*[\]\】]?", s)
    if m_shell:
        return normalize_subject_id(m_shell.group(1), sector_zh_to_code=sector_zh_to_code)

    # Check known snapshot candidate subjects first (exact company/institution names beat generic words!)
    if isinstance(snapshot, Mapping):
        known_subjs: list[str] = []
        for c in (snapshot.get("events_analysis") or {}).get("all_candidates") or []:
            if isinstance(c, Mapping) and isinstance(c.get("subject"), str) and len(c["subject"].strip()) >= 2:
                known_subjs.append(c["subject"].strip())
        for ks in sorted(set(known_subjs), key=len, reverse=True):
            if ks in s:
                return normalize_subject_id(ks, sector_zh_to_code=sector_zh_to_code)

    # Check explicit company/entity immediately preceding action verbs (e.g. "聚焦北方华创签署15亿元...")
    if prefer_company_over_sector:
        m_act = _FREE_ENTITY_ACTION_RE.search(s)
        if m_act:
            cand_ent = re.sub(r"^(?:今日重要催化聚焦|今日催化聚焦|聚焦|今日|当日|受|因|由于|20\d{2}Q[1-4]|20\d{2}年)", "", m_act.group("ent")).strip()
            if len(cand_ent) >= 2 and cand_ent not in ("关于", "公告", "公司", "某公司", "市场", "板块", "行业", "该公告", "该事件"):
                return normalize_subject_id(cand_ent, sector_zh_to_code=sector_zh_to_code)

    # Split at first verb/delimiter boundary for titles (prevents swallowing predicates/amounts!)
    m_b = _ENTITY_VERB_BOUNDARY_RE.search(s)
    if m_b and m_b.start() >= 2:
        head = s[: m_b.start()].strip(" -—|｜：:【】[]")
        if 2 <= len(head) <= 16:
            return normalize_subject_id(head, sector_zh_to_code=sector_zh_to_code)

    for zh_name, code in sorted(sector_zh_to_code.items(), key=lambda kv: len(kv[0]), reverse=True):
        if zh_name in s:
            return code
    for b_alias, b_code in _BENCHMARK_ALIASES.items():
        if b_alias in s:
            return b_code
    return "MARKET_GENERAL"


def _extract_explicit_company_in_body(
    body_text: str,
    *,
    sector_zh_to_code: Mapping[str, str],
    snapshot: Mapping[str, Any] | None = None,
) -> str | None:
    """Detect an explicit company entity named inside a catalyst bullet body without swallowing field labels (Sol R2 #5)."""
    s = re.sub(r"^[^：:]{1,12}[：:]\s*", "", body_text.strip())
    m_shell = re.search(r"[\[\【]\s*(?:00|30|60|68|83|87|43|92)\d{4}\s+([^\[\]\【\】\s]{1,24})\s*[\]\】]", s)
    if m_shell:
        return normalize_subject_id(m_shell.group(1), sector_zh_to_code=sector_zh_to_code)
    if isinstance(snapshot, Mapping):
        known_subjs: list[str] = []
        for c in (snapshot.get("events_analysis") or {}).get("all_candidates") or []:
            if isinstance(c, Mapping) and isinstance(c.get("subject"), str) and len(c["subject"].strip()) >= 2:
                known_subjs.append(c["subject"].strip())
        for ks in sorted(set(known_subjs), key=len, reverse=True):
            if ks in s:
                return normalize_subject_id(ks, sector_zh_to_code=sector_zh_to_code)
    m_act = _FREE_ENTITY_ACTION_RE.search(s)
    if m_act:
        cand_ent = re.sub(r"^(?:今日重要催化聚焦|今日催化聚焦|聚焦|今日|当日|受|因|由于|20\d{2}Q[1-4]|20\d{2}年)", "", m_act.group("ent")).strip()
        if len(cand_ent) >= 2 and cand_ent not in ("关于", "公告", "公司", "某公司", "市场", "板块", "行业", "该公告", "该事件", "状态", "实际", "基准日", "签约金额"):
            return normalize_subject_id(cand_ent, sector_zh_to_code=sector_zh_to_code)
    return None


def _extract_atoms_from_document(
    *,
    doc_id: str,
    doc_text: str,
    citation_map: Mapping[str, str],
    snapshot: Mapping[str, Any] | None,
    sector_zh_to_code: Mapping[str, str],
) -> tuple[list[dict[str, Any]], list[DeliveredEventSlot], list[DeliveredEventSlot], set[str]]:
    """Extract structured atomic facts + actual S4 rendered catalyst/radar slots & submodules (Sol P1-01/02/04, Carbon P1-01/02)."""
    out: list[dict[str, Any]] = []
    delivered_catalysts: list[DeliveredEventSlot] = []
    delivered_radars: list[DeliveredEventSlot] = []
    active_submodules: set[str] = set()

    current_module = "quick_summary" if doc_id == "QUICK_SUMMARY" else "preamble"
    current_card_title = ""
    current_card_subject = ""
    current_card_tags: list[str] = []
    current_card_idx: int | None = None
    card_body_lines: dict[int, list[str]] = {}

    pos = 0
    for raw_line in doc_text.splitlines(keepends=True):
        line_start = pos
        pos += len(raw_line)
        line = raw_line.rstrip("\r\n")
        stripped = line.strip()
        if not stripped or (stripped.startswith("<!--") and stripped.endswith("-->")):
            continue

        m_h2 = _HEADING_H2_RE.match(stripped)
        if m_h2:
            heading = m_h2.group(1).strip()
            current_module = MODULE_HEADING_TO_ID.get(heading, heading)
            current_card_title = ""
            current_card_subject = ""
            current_card_tags = []
            current_card_idx = None
            continue

        line_offset = line_start + line.find(stripped)
        line_end = line_offset + len(stripped)
        tags_in_line = _CITATION_TAG_RE.findall(stripped)

        # Track real non-empty content in Module 5 scenario table (separate from 7d radar!)
        if doc_id == "STANDARD_BRIEF" and current_module == "tomorrow_scenarios_7d_radar":
            if stripped.startswith("|") and not re.match(r"^\|[\s:\-|]+\|$", stripped) and "| 情景 |" not in stripped:
                active_submodules.add("tomorrow_scenarios")

        # H3 catalyst card header: ### <title> [E1]
        m_h3 = _HEADING_H3_RE.match(stripped)
        if m_h3:
            current_card_title = _strip_markdown_syntax(m_h3.group(1))
            current_card_tags = list(tags_in_line)
            current_card_subject = _extract_subject_from_title_or_line(
                current_card_title,
                sector_zh_to_code=sector_zh_to_code,
                snapshot=snapshot,
                prefer_company_over_sector=True,
            )
            refs, utags = _resolve_refs_from_tags(current_card_tags, citation_map)
            if doc_id == "STANDARD_BRIEF" and current_module == "catalysts_chain_company_verify":
                active_submodules.add("catalysts_chain_company_verify")
                current_card_idx = len(delivered_catalysts)
                card_body_lines[current_card_idx] = [stripped]
                delivered_catalysts.append(
                    DeliveredEventSlot(
                        module_id="catalysts_chain_company_verify",
                        slot_rank=len(delivered_catalysts) + 1,
                        title=current_card_title,
                        raw_text=stripped,
                        event_date=None,
                        time_bucket_zh=None,
                        citation_tags=utags,
                        evidence_refs=refs,
                    )
                )
            sp = _make_verified_span(doc_id=doc_id, doc_text=doc_text, start_offset=line_offset, end_offset=line_end)
            m_amt = _AMOUNT_RE.search(current_card_title)
            val_ex: str | None = None
            unit_ex: str | None = None
            if m_amt:
                val_ex, unit_ex = normalize_numeric_value_and_unit(m_amt.group("val"), m_amt.group("unit"))
            m_per = _PERIOD_TOKEN_RE.search(current_card_title)
            out.append(
                {
                    "subject_id": current_card_subject,
                    "predicate": normalize_predicate(current_card_title),
                    "object_id": current_card_title[:64],
                    "value_exact": val_ex,
                    "unit": unit_ex,
                    "period": m_per.group(1) if m_per else None,
                    "scope": current_module,
                    "polarity": _detect_polarity(current_card_title),
                    "modality": "fact",
                    "time_window": "post_close",
                    "status": "announced",
                    "extraction_status": "RESOLVED",
                    "evidence_refs": refs,
                    "citation_tags": utags,
                    "span": sp,
                    "layer": doc_id,
                    "is_important_fact": True,
                    "raw_claim": current_card_title,
                    "metadata": {"kind": "catalyst_header", "card_title": current_card_title, "requires_event_ref": True},
                }
            )
            continue

        # Append card body lines to DeliveredEventSlot raw_text
        if doc_id == "STANDARD_BRIEF" and current_card_idx is not None and current_module == "catalysts_chain_company_verify":
            card_body_lines[current_card_idx].append(stripped)

        # 1. Sector rotation structured line (splits cleanly into 1D/5D/20D/60D + state atoms!)
        m_sec = _SECTOR_LINE_RE.match(stripped)
        if m_sec:
            sec_name = m_sec.group("name").strip()
            sec_state = m_sec.group("state").strip()
            subj_id = normalize_subject_id(sec_name, sector_zh_to_code=sector_zh_to_code)
            refs, utags = _resolve_refs_from_tags(tags_in_line, citation_map)
            sp = _make_verified_span(doc_id=doc_id, doc_text=doc_text, start_offset=line_offset, end_offset=line_end)
            if doc_id == "STANDARD_BRIEF":
                active_submodules.add(current_module)

            out.append(
                {
                    "subject_id": subj_id,
                    "predicate": "hysteresis_state",
                    "object_id": sec_state,
                    "value_exact": None,
                    "unit": None,
                    "period": "CURRENT",
                    "scope": "sector_rotation",
                    "polarity": _detect_polarity(sec_state),
                    "modality": "fact",
                    "time_window": "post_close",
                    "status": "confirmed",
                    "extraction_status": "RESOLVED",
                    "evidence_refs": refs,
                    "citation_tags": utags,
                    "span": sp,
                    "layer": doc_id,
                    "is_important_fact": True,
                    "raw_claim": _strip_markdown_syntax(stripped),
                    "metadata": {"kind": "sector_state", "sector_name_zh": sec_name, "state_zh": sec_state},
                }
            )
            for period_lbl, raw_field, pred_name in (
                ("1D", m_sec.group("r1"), "excess_return"),
                ("5D", m_sec.group("r5"), "excess_return"),
                ("20D", m_sec.group("r20"), "excess_return"),
                ("60D", m_sec.group("z"), "z_score_60d"),
            ):
                parsed_num = _parse_display_decimal_or_none(raw_field)
                if parsed_num is None:
                    continue
                val_s, unit_s, num_f = parsed_num
                if pred_name == "excess_return":
                    unit_s = "pct_points"
                out.append(
                    {
                        "subject_id": subj_id,
                        "predicate": pred_name,
                        "object_id": "000001.SH" if pred_name == "excess_return" else "prior_60d",
                        "value_exact": val_s,
                        "unit": unit_s,
                        "period": period_lbl,
                        "scope": "sector_rotation",
                        "polarity": _detect_polarity("", num_f),
                        "modality": "fact",
                        "time_window": "post_close",
                        "status": "confirmed",
                        "extraction_status": "RESOLVED",
                        "evidence_refs": refs,
                        "citation_tags": utags,
                        "span": sp,
                        "layer": doc_id,
                        "is_important_fact": True,
                        "raw_claim": f"{sec_name} {period_lbl} {pred_name}={raw_field.strip()}",
                        "metadata": {
                            "kind": "sector_metric",
                            "sector_name_zh": sec_name,
                            "metric_field": {"1D": "r1_pct", "5D": "r5_pct", "20D": "r20_pct", "60D": "z_score_60d"}[period_lbl],
                        },
                    }
                )
            continue

        # 2. Catalyst 7-field card bullets (facts, expectation deviation, intraday causality)
        # Sol P1-02: Track line_explicit_tags separately so adding [M1] onto an event fact line CANNOT mask [E1] or earn E3!
        if current_module == "catalysts_chain_company_verify" and current_card_title and stripped.startswith("- **"):
            eff = _strip_markdown_syntax(stripped)
            explicit_refs, _ = _resolve_refs_from_tags(tags_in_line, citation_map)
            active_tags = tags_in_line if tags_in_line else current_card_tags
            refs, utags = _resolve_refs_from_tags(active_tags, citation_map)
            card_refs, _ = _resolve_refs_from_tags(current_card_tags, citation_map)
            sp = _make_verified_span(doc_id=doc_id, doc_text=doc_text, start_offset=line_offset, end_offset=line_end)

            if stripped.startswith("- **新增信息**"):
                claims_surprise = _has_asserted_expectation_surprise(eff)
                claims_consensus = bool(_CLAIMS_CONSENSUS_RE.search(eff))
                is_gap = "缺乏可验证一致预期基准" in eff or "未见实质偏离" in eff
                if claims_surprise or claims_consensus:
                    out.append(
                        {
                            "subject_id": current_card_subject,
                            "predicate": "expectation_deviation",
                            "object_id": "verified_consensus" if claims_consensus else "expectation_benchmark",
                            "value_exact": "1" if claims_surprise else "0",
                            "unit": "flag",
                            "period": None,
                            "scope": current_module,
                            "polarity": _detect_polarity(eff),
                            "modality": "expectation_claim",
                            "time_window": "post_close",
                            "status": "claimed",
                            "extraction_status": "RESOLVED",
                            "evidence_refs": refs,
                            "citation_tags": utags,
                            "span": sp,
                            "layer": doc_id,
                            "is_important_fact": True,
                            "raw_claim": eff,
                            "metadata": {
                                "kind": "expectation_claim",
                                "card_title": current_card_title,
                                "claims_surprise": claims_surprise,
                                "claims_consensus": claims_consensus,
                                "requires_event_ref": True,
                                "explicit_refs": explicit_refs,
                                "card_refs": card_refs,
                            },
                        }
                    )
                elif is_gap:
                    out.append(
                        {
                            "subject_id": current_card_subject,
                            "predicate": "expectation_deviation",
                            "object_id": "no_deviation_or_unknown",
                            "value_exact": "0",
                            "unit": "flag",
                            "period": None,
                            "scope": current_module,
                            "polarity": "neutral",
                            "modality": "caveat",
                            "time_window": "post_close",
                            "status": "confirmed",
                            "extraction_status": "RESOLVED",
                            "evidence_refs": refs,
                            "citation_tags": utags,
                            "span": sp,
                            "layer": doc_id,
                            "is_important_fact": False,
                            "raw_claim": eff,
                            "metadata": {"kind": "expectation_honest_gap", "card_title": current_card_title},
                        }
                    )
                continue

            if stripped.startswith("- **事件事实**"):
                m_date = _ISO_DATE_RE.search(eff)
                m_per = _PERIOD_TOKEN_RE.search(eff)
                body_company = _extract_explicit_company_in_body(
                    eff, sector_zh_to_code=sector_zh_to_code, snapshot=snapshot
                )
                fact_subj = body_company if body_company else current_card_subject
                out.append(
                    {
                        "subject_id": fact_subj,
                        "predicate": "event_fact_status",
                        "object_id": current_card_title[:64],
                        "value_exact": m_date.group(1) if m_date else None,
                        "unit": "iso_date" if m_date else None,
                        "period": m_per.group(1) if m_per else None,
                        "scope": current_module,
                        "polarity": _detect_polarity(eff),
                        "modality": "fact",
                        "time_window": "post_close",
                        "status": "confirmed" if "已确认" in eff else "pending",
                        "extraction_status": "RESOLVED",
                        "evidence_refs": refs,
                        "citation_tags": utags,
                        "span": sp,
                        "layer": doc_id,
                        "is_important_fact": True,
                        "raw_claim": eff,
                        "metadata": {
                            "kind": "catalyst_fact",
                            "card_title": current_card_title,
                            "card_subject": current_card_subject,
                            "requires_event_ref": True,
                            "explicit_refs": explicit_refs,
                            "card_refs": card_refs,
                        },
                    }
                )
                continue

            if stripped.startswith("- **影响机制**"):
                if _CLAIMS_INTRADAY_CAUSAL_RE.search(eff):
                    out.append(
                        {
                            "subject_id": current_card_subject,
                            "predicate": "intraday_price_causality",
                            "object_id": current_card_title[:64],
                            "value_exact": "1",
                            "unit": "flag",
                            "period": None,
                            "scope": current_module,
                            "polarity": _detect_polarity(eff),
                            "modality": "inference",
                            "time_window": "intraday",
                            "status": "claimed",
                            "extraction_status": "RESOLVED",
                            "evidence_refs": refs,
                            "citation_tags": utags,
                            "span": sp,
                            "layer": doc_id,
                            "is_important_fact": True,
                            "raw_claim": eff,
                            "metadata": {
                                "kind": "intraday_causality_claim",
                                "card_title": current_card_title,
                                "requires_event_ref": True,
                                "explicit_refs": explicit_refs,
                                "card_refs": card_refs,
                            },
                        }
                    )
                continue

        # 3. 7-day radar items in Module 5 (real S4 delivered radar slots!)
        m_rad = re.match(
            r"^\s*-\s*\*\*\[(?P<bucket>[^\]]+)\]\s*(?P<dt>[^*]+)\*\*｜(?P<title>.+?)(?:（6D桶内分=(?P<sc>\d+)）)?(?:\s*\[[ME]\d+\])*\s*$",
            stripped,
        )
        if m_rad and current_module == "tomorrow_scenarios_7d_radar":
            refs, utags = _resolve_refs_from_tags(tags_in_line, citation_map)
            sp = _make_verified_span(doc_id=doc_id, doc_text=doc_text, start_offset=line_offset, end_offset=line_end)
            r_title = _strip_markdown_syntax(m_rad.group("title"))
            r_dt = m_rad.group("dt").strip()
            r_bucket = m_rad.group("bucket").strip()
            if doc_id == "STANDARD_BRIEF":
                active_submodules.add("seven_day_event_radar")
                delivered_radars.append(
                    DeliveredEventSlot(
                        module_id="seven_day_event_radar",
                        slot_rank=len(delivered_radars) + 1,
                        title=r_title,
                        raw_text=stripped,
                        event_date=r_dt if _ISO_DATE_RE.fullmatch(r_dt) else None,
                        time_bucket_zh=r_bucket,
                        citation_tags=utags,
                        evidence_refs=refs,
                    )
                )
            out.append(
                {
                    "subject_id": _extract_subject_from_title_or_line(
                        r_title, sector_zh_to_code=sector_zh_to_code, snapshot=snapshot, prefer_company_over_sector=True
                    ),
                    "predicate": "upcoming_radar_event",
                    "object_id": r_title[:64],
                    "value_exact": r_dt,
                    "unit": "iso_date",
                    "period": r_bucket,
                    "scope": current_module,
                    "polarity": _detect_polarity(r_title),
                    "modality": "outlook",
                    "time_window": "forward_7d",
                    "status": "upcoming",
                    "extraction_status": "RESOLVED",
                    "evidence_refs": refs,
                    "citation_tags": utags,
                    "span": sp,
                    "layer": doc_id,
                    "is_important_fact": True,
                    "raw_claim": _strip_markdown_syntax(stripped),
                    "metadata": {"kind": "radar_event", "bucket_zh": r_bucket, "title": r_title, "requires_event_ref": True},
                }
            )
            continue

        # 4. Market breadth & Top-5 turnover concentration (across Layer 1 Quick Summary & Layer 2 Module 1)
        eff_line = _strip_markdown_syntax(stripped)
        m_br = _BREADTH_RATIO_RE.search(eff_line)
        if m_br:
            up_v = m_br.group("up") or m_br.group("up2")
            tot_v = m_br.group("tot") or m_br.group("tot2")
            refs, utags = _resolve_refs_from_tags(tags_in_line, citation_map)
            if not refs and doc_id == "QUICK_SUMMARY" and isinstance(snapshot, Mapping):
                mref = (snapshot.get("market_analysis") or {}).get("market_evidence_ref")
                if mref:
                    refs = (str(mref),)
            sp = _make_verified_span(doc_id=doc_id, doc_text=doc_text, start_offset=line_offset, end_offset=line_end)
            val_s, unit_s = normalize_numeric_value_and_unit(int(up_v), "个行业")
            out.append(
                {
                    "subject_id": "A_SHARE_31_SECTORS",
                    "predicate": "market_breadth_up_count",
                    "object_id": f"universe_{tot_v}",
                    "value_exact": val_s,
                    "unit": unit_s,
                    "period": "1D",
                    "scope": "market_breadth",
                    "polarity": "positive" if int(up_v) >= 20 else ("negative" if int(up_v) <= 10 else "neutral"),
                    "modality": "fact",
                    "time_window": "post_close",
                    "status": "confirmed",
                    "extraction_status": "RESOLVED",
                    "evidence_refs": refs,
                    "citation_tags": utags,
                    "span": sp,
                    "layer": doc_id,
                    "is_important_fact": True,
                    "raw_claim": eff_line,
                    "metadata": {"kind": "market_breadth", "up_count": int(up_v), "universe": int(tot_v)},
                }
            )

        m_t5 = _TOP5_SHARE_RE.search(eff_line)
        if m_t5:
            refs, utags = _resolve_refs_from_tags(tags_in_line, citation_map)
            if not refs and doc_id == "QUICK_SUMMARY" and isinstance(snapshot, Mapping):
                mref = (snapshot.get("market_analysis") or {}).get("market_evidence_ref")
                if mref:
                    refs = (str(mref),)
            sp = _make_verified_span(doc_id=doc_id, doc_text=doc_text, start_offset=line_offset, end_offset=line_end)
            raw_v = Decimal(m_t5.group("val"))
            u_tok = m_t5.group("unit")
            if u_tok in ("%", "个百分点"):
                ratio_val = format_exact_fraction(Fraction(raw_v) / Fraction(100, 1))
            elif u_tok and u_tok.lower() == "bp":
                ratio_val = format_exact_fraction(Fraction(raw_v) / Fraction(10000, 1))
            else:
                ratio_val = format_exact_fraction(Fraction(raw_v))
            out.append(
                {
                    "subject_id": "A_SHARE_31_SECTORS",
                    "predicate": "top5_turnover_share",
                    "object_id": "SSE_SZSE",
                    "value_exact": ratio_val,
                    "unit": "ratio",
                    "period": "1D",
                    "scope": "market_liquidity",
                    "polarity": "neutral",
                    "modality": "fact",
                    "time_window": "post_close",
                    "status": "confirmed",
                    "extraction_status": "RESOLVED",
                    "evidence_refs": refs,
                    "citation_tags": utags,
                    "span": sp,
                    "layer": doc_id,
                    "is_important_fact": True,
                    "raw_claim": eff_line,
                    "metadata": {"kind": "top5_turnover_share"},
                }
            )

        # 5. Free-form claims anywhere in Quick Summary or Standard Brief
        # Sol P1-04 & Carbon P1-02: NO mutual exclusion with breadth/top5 OR across intraday/expectation/amount!
        is_hypothetical_bullet = bool(
            stripped.startswith("- **反方解释**") or stripped.startswith("- **验证节点与失效条件**")
        )
        if is_hypothetical_bullet or stripped.startswith("|"):
            continue

        line_claims_surprise = _has_asserted_expectation_surprise(eff_line)
        line_claims_consensus = bool(_CLAIMS_CONSENSUS_RE.search(eff_line))
        line_claims_intraday = bool(_CLAIMS_INTRADAY_CAUSAL_RE.search(eff_line))
        line_amt_matches = list(_AMOUNT_RE.finditer(eff_line))

        if line_claims_surprise or line_claims_consensus or line_claims_intraday or line_amt_matches:
            refs, utags = _resolve_refs_from_tags(tags_in_line, citation_map)
            if not refs and doc_id == "QUICK_SUMMARY":
                refs = _infer_quick_summary_event_refs(eff_line, snapshot)
            elif not refs and current_module == "catalysts_chain_company_verify" and current_card_tags:
                refs, utags = _resolve_refs_from_tags(current_card_tags, citation_map)
            sp = _make_verified_span(doc_id=doc_id, doc_text=doc_text, start_offset=line_offset, end_offset=line_end)
            detected_subj = _extract_subject_from_title_or_line(
                eff_line,
                sector_zh_to_code=sector_zh_to_code,
                snapshot=snapshot,
                prefer_company_over_sector=True,
            )
            m_per2 = _PERIOD_TOKEN_RE.search(eff_line)

            if line_claims_intraday:
                out.append(
                    {
                        "subject_id": detected_subj,
                        "predicate": "intraday_price_causality",
                        "object_id": eff_line[:48],
                        "value_exact": "1",
                        "unit": "flag",
                        "period": m_per2.group(1) if m_per2 else None,
                        "scope": current_module,
                        "polarity": _detect_polarity(eff_line),
                        "modality": "inference",
                        "time_window": "intraday",
                        "status": "claimed",
                        "extraction_status": "RESOLVED",
                        "evidence_refs": refs,
                        "citation_tags": utags,
                        "span": sp,
                        "layer": doc_id,
                        "is_important_fact": True,
                        "raw_claim": eff_line,
                        "metadata": {"kind": "intraday_causality_claim", "requires_event_ref": True},
                    }
                )
            if line_claims_surprise or line_claims_consensus:
                out.append(
                    {
                        "subject_id": detected_subj,
                        "predicate": "expectation_deviation",
                        "object_id": "verified_consensus" if line_claims_consensus else eff_line[:48],
                        "value_exact": "1" if line_claims_surprise else "0",
                        "unit": "flag",
                        "period": m_per2.group(1) if m_per2 else None,
                        "scope": current_module,
                        "polarity": _detect_polarity(eff_line),
                        "modality": "expectation_claim",
                        "time_window": "post_close",
                        "status": "claimed",
                        "extraction_status": "RESOLVED",
                        "evidence_refs": refs,
                        "citation_tags": utags,
                        "span": sp,
                        "layer": doc_id,
                        "is_important_fact": True,
                        "raw_claim": eff_line,
                        "metadata": {
                            "kind": "expectation_claim",
                            "claims_surprise": line_claims_surprise,
                            "claims_consensus": line_claims_consensus,
                            "requires_event_ref": True,
                        },
                    }
                )
            if line_amt_matches:
                # Extract each distinct monetary amount claim so multi-amount lines are ALL checked (Sol P1-03)!
                for m_amt2 in line_amt_matches:
                    val_s, unit_s = normalize_numeric_value_and_unit(m_amt2.group("val"), m_amt2.group("unit"))
                    out.append(
                        {
                            "subject_id": detected_subj,
                            "predicate": normalize_predicate(eff_line),
                            "object_id": eff_line[:48],
                            "value_exact": val_s,
                            "unit": unit_s,
                            "period": m_per2.group(1) if m_per2 else None,
                            "scope": current_module,
                            "polarity": _detect_polarity(eff_line),
                            "modality": "fact",
                            "time_window": "post_close",
                            "status": "claimed",
                            "extraction_status": "RESOLVED",
                            "evidence_refs": refs,
                            "citation_tags": utags,
                            "span": sp,
                            "layer": doc_id,
                            "is_important_fact": True,
                            "raw_claim": eff_line,
                            "metadata": {"kind": "amount_fact", "requires_event_ref": True},
                        }
                    )

    # Finalize delivered catalyst slots with full card body text
    final_catalysts: list[DeliveredEventSlot] = []
    for idx_c, slot in enumerate(delivered_catalysts):
        body = "\n".join(card_body_lines.get(idx_c, [slot.raw_text]))
        m_dt = _ISO_DATE_RE.search(body)
        final_catalysts.append(
            DeliveredEventSlot(
                module_id=slot.module_id,
                slot_rank=slot.slot_rank,
                title=slot.title,
                raw_text=body,
                event_date=m_dt.group(1) if m_dt else None,
                time_bucket_zh=slot.time_bucket_zh,
                citation_tags=slot.citation_tags,
                evidence_refs=slot.evidence_refs,
            )
        )

    return out, final_catalysts, delivered_radars, active_submodules


def extract_facts_and_prose_metrics(
    *,
    quick_summary_md: str,
    standard_brief_md: str,
    verification_appendix_md: str,
    snapshot: Mapping[str, Any] | None = None,
    taxonomy: V2Taxonomy | None = None,
) -> FactExtractionReport:
    """Extract deduplicated atomic facts across all 3 layers + exact prose BD/AFD metrics (MQ03)."""
    sector_zh_to_code, _ = _build_sector_lookup(taxonomy)
    citation_map, app_errors = parse_verification_appendix_citations(verification_appendix_md, snapshot=snapshot)

    (
        clauses,
        rendered_modules,
        module_sections,
        effective_prose_chars,
        boilerplate_chars,
        eligible_prose_chars,
        bd_exact,
        caveat_chars,
        caveat_ratio,
    ) = analyze_prose_clauses(standard_brief_md, doc_id="STANDARD_BRIEF", sector_zh_to_code=sector_zh_to_code)

    raw_items: list[dict[str, Any]] = []
    delivered_catalysts: list[DeliveredEventSlot] = []
    delivered_radars: list[DeliveredEventSlot] = []
    active_submodules: set[str] = set()
    for doc_id, text in (
        ("QUICK_SUMMARY", quick_summary_md),
        ("STANDARD_BRIEF", standard_brief_md),
    ):
        if text:
            items, d_cats, d_rads, submods = _extract_atoms_from_document(
                doc_id=doc_id,
                doc_text=text,
                citation_map=citation_map,
                snapshot=snapshot,
                sector_zh_to_code=sector_zh_to_code,
            )
            raw_items.extend(items)
            if doc_id == "STANDARD_BRIEF":
                delivered_catalysts = d_cats
                delivered_radars = d_rads
                active_submodules.update(submods)

    # Filter rendered_modules to ONLY modules that contain non-heading body content (Sol P1-01: empty H2 headings don't count!)
    non_empty_rendered_modules: list[str] = []
    for mod_id in rendered_modules:
        has_body = any(c.module_id == mod_id and c.role != "navigation" for c in clauses)
        if mod_id == "catalysts_chain_company_verify":
            if delivered_catalysts:
                non_empty_rendered_modules.append(mod_id)
        elif mod_id == "tomorrow_scenarios_7d_radar":
            if "tomorrow_scenarios" in active_submodules or "seven_day_event_radar" in active_submodules:
                non_empty_rendered_modules.append(mod_id)
        elif has_body:
            non_empty_rendered_modules.append(mod_id)

    # Deduplicate across all 3 layers by canonical (K(a), value_exact, status)
    merged: dict[tuple[str, str], dict[str, Any]] = {}
    order_keys: list[tuple[str, str]] = []
    for item in raw_items:
        k_dig = canonical_semantic_key_digest(
            subject_id=item["subject_id"],
            predicate=item["predicate"],
            object_id=item["object_id"],
            period=item["period"],
            unit=item["unit"],
            scope="cross_layer" if item["predicate"] in ("market_breadth_up_count", "top5_turnover_share") else item["scope"],
            polarity=item["polarity"],
        )
        dedup_key = (k_dig, str(item["value_exact"] or ""))
        if dedup_key not in merged:
            order_keys.append(dedup_key)
            merged[dedup_key] = {
                **item,
                "semantic_key_digest": k_dig,
                "evidence_refs": list(item["evidence_refs"]),
                "citation_tags": list(item["citation_tags"]),
                "spans": [item["span"]],
                "layers": [item["layer"]],
                "raw_claims": [item["raw_claim"]],
            }
        else:
            slot = merged[dedup_key]
            for r in item["evidence_refs"]:
                if r not in slot["evidence_refs"]:
                    slot["evidence_refs"].append(r)
            for t in item["citation_tags"]:
                if t not in slot["citation_tags"]:
                    slot["citation_tags"].append(t)
            slot["spans"].append(item["span"])
            if item["layer"] not in slot["layers"]:
                slot["layers"].append(item["layer"])
            if item["raw_claim"] not in slot["raw_claims"]:
                slot["raw_claims"].append(item["raw_claim"])
            slot["is_important_fact"] = bool(slot["is_important_fact"] or item["is_important_fact"])

    atoms: list[ExtractedAtom] = []
    for idx, dk in enumerate(order_keys, 1):
        slot = merged[dk]
        ev_refs_t = tuple(slot["evidence_refs"])
        ev_ver = sha256_canonical_json(sorted(ev_refs_t))[:16]
        v_dig = canonical_version_key_digest(
            semantic_key_digest=slot["semantic_key_digest"],
            value_exact=slot["value_exact"],
            status=slot["status"],
            evidence_version=ev_ver,
        )
        fam_id = _infer_event_family_id(
            subject_id=slot["subject_id"],
            predicate=slot["predicate"],
            evidence_refs=ev_refs_t,
            snapshot=snapshot,
        )
        aid = f"atom_{idx:04d}_{slot['semantic_key_digest'][:12]}"
        atoms.append(
            ExtractedAtom(
                atom_id=aid,
                semantic_key_digest=slot["semantic_key_digest"],
                version_key_digest=v_dig,
                event_family_id=fam_id,
                subject_id=slot["subject_id"],
                predicate=slot["predicate"],
                object_id=slot["object_id"],
                value_exact=slot["value_exact"],
                unit=slot["unit"],
                period=slot["period"],
                scope=slot["scope"],
                polarity=slot["polarity"],
                modality=slot["modality"],
                time_window=slot["time_window"],
                status=slot["status"],
                extraction_status=slot["extraction_status"],
                evidence_refs=ev_refs_t,
                citation_tags=tuple(slot["citation_tags"]),
                source_spans=tuple(slot["spans"]),
                layers_present=tuple(slot["layers"]),
                is_important_fact=bool(slot["is_important_fact"]),
                raw_claims=tuple(slot["raw_claims"]),
                metadata=dict(slot["metadata"]),
            )
        )

    raw_count = len(raw_items)
    dup_count = max(0, raw_count - len(atoms))
    return FactExtractionReport(
        citation_map=dict(citation_map),
        appendix_citation_errors=app_errors,
        atoms=tuple(atoms),
        raw_atom_occurrences=raw_count,
        cross_layer_duplicate_count=dup_count,
        clauses=clauses,
        effective_prose_chars=effective_prose_chars,
        boilerplate_chars=boilerplate_chars,
        eligible_prose_chars=eligible_prose_chars,
        boilerplate_density_exact=bd_exact,
        caveat_chars=caveat_chars,
        caveat_abuse_ratio_exact=caveat_ratio,
        rendered_modules=tuple(non_empty_rendered_modules),
        rendered_submodules=tuple(sorted(active_submodules)),
        delivered_catalyst_slots=tuple(delivered_catalysts),
        delivered_radar_slots=tuple(delivered_radars),
        module_sections=module_sections,
    )
