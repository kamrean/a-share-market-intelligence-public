"""V4 Layer 1 6D event model (C/T/A/N/P/B), hard 7-day buckets, 4-tuple dedup, watchlist matching & scenarios."""

from __future__ import annotations

from datetime import date, timedelta, timezone
import re
from typing import Any, Mapping, Sequence

from .models import Invalid, instant
from .v3_calendar import build_builtin_v3_calendar, next_trading_day
from .v3_event_store import is_material_corporate_event_title, is_routine_corporate_governance_noise
from .v3_transport import normalize_utc_key
from .v4_contracts import EXPECTED_THEME_SECTOR_CANDIDATES
from .v4_snapshot import item_has_tier_a_confirmation

SHANGHAI_TZ = timezone(timedelta(hours=8))

TIME_BUCKET_ORDER: dict[str, int] = {
    "T_PLUS_1": 1,
    "WITHIN_3D": 2,
    "WITHIN_7D": 3,
}

BUCKET_LABELS_ZH: dict[str, str] = {
    "T_PLUS_1": "下一交易日",
    "WITHIN_3D": "未来三日",
    "WITHIN_7D": "未来七日",
    "LONG_TERM_CALENDAR": "七日以上长期日历",
    "TODAY_OR_PAST": "当日或已发生",
    "UNCERTAIN_DATE": "日期待定",
}

ALLOWED_EXPECTATION_BENCHMARK_TYPES = frozenset(
    {
        "verified_consensus",
        "official_or_company_guidance",
        "historical_baseline",
        "frozen_research_hypothesis",
    }
)

THEME_KEYWORDS: dict[str, tuple[str, ...]] = {
    "semiconductor": (
        "半导体",
        "芯片",
        "晶圆",
        "光刻",
        "集成电路",
        "存储",
        "算力芯片",
        "GPU",
        "半导体设备",
        "EDA",
        "封测",
        "NVIDIA",
        "英伟达",
    ),
    "robotics": (
        "机器人",
        "人形机器人",
        "具身智能",
        "减速器",
        "伺服",
        "丝杠",
        "传感器",
        "灵巧手",
        "工业自动化",
    ),
    "power_energy": (
        "电力",
        "电网",
        "特高压",
        "储能",
        "核电",
        "火电",
        "水电",
        "新能源",
        "光伏",
        "风电",
        "煤炭",
        "原油",
        "石油",
        "天然气",
        "能源局",
        "绿电",
    ),
}

_DOMESTIC_OFFICIAL_SOURCES = frozenset(
    {"cninfo_disclosure", "pbc_official", "ndrc_official", "miit_official", "mof_official", "nea_official", "gov_cn"}
)
_CROSS_BORDER_OFFICIAL_SOURCES = frozenset({"fed_press", "bls_macro", "hkex_news", "nvidia_ir"})
_INDEPENDENT_NON_CNINFO_OFFICIAL_SOURCES = (_DOMESTIC_OFFICIAL_SOURCES | _CROSS_BORDER_OFFICIAL_SOURCES) - {
    "cninfo_disclosure"
}
_MACRO_BROAD_KEYWORDS = (
    "降准",
    "降息",
    "LPR",
    "社融",
    "CPI",
    "PPI",
    "GDP",
    "PMI",
    "美联储",
    "FOMC",
    "非农",
    "利率决议",
    "财政",
    "国常会",
    "政治局",
    "关税",
    "汇率",
    "央行",
    "证监会",
)
_CROSS_BORDER_TRANSMISSION_KEYWORDS = (
    "美联储",
    "FOMC",
    "federal funds",
    "interest rate",
    "CPI",
    "nonfarm",
    "payroll",
    "inflation",
    "tariff",
    "export control",
    "semiconductor",
    "NVIDIA",
    "英伟达",
    "artificial intelligence",
    "AI",
    "chip",
    "crude",
    "oil",
    "能源",
    "半导体",
    "关税",
    "港交所",
)
_LOW_TRANSMISSION_OVERSEAS_NOISE = (
    "community reinvestment",
    "supervisory",
    "enforcement action",
    "bank holding company",
    "CRA",
    "stress test scenario",
    "federal reserve board approves application",
    "mutual holding company",
    "state member bank",
)

_V4_EXTRA_MATERIAL_RE = re.compile(
    r"(?:签署.{0,24}(?:重大|采购|订单|框架|战略).{0,8}合同|重大.{0,12}(?:采购|订单|中标|项目|投资|扩产|投产|并购|重组)|中标通知书|业绩预告|业绩快报|年度报告|半年度报告|季度报告|核心技术突破|量产|流片)"
)
# Wave 0.1 Product Quality Gate: V4-specific procedural/intermediary/minor corporate filing veto
# (blocks inquiry replies, CPA/law-firm/sponsor reports, license deregistrations/renewals, routine financing filings
# from crowding out Top 3 catalysts while retaining them in all_candidates full denominator & allowing matched_tracked!)
_V4_PROCEDURAL_OR_MINOR_FILING_RE = re.compile(
    r"(?:"
    r"(?:审核)?问询函(?:的)?回复|反馈意见(?:的)?回复|问询.{0,12}提示性公告|回复.{0,12}提示性公告|"
    r"会计师事务所|律师事务所|法律意见书|保荐(?:机构|人)|独立财务顾问|核查意见|鉴证报告|专项说明|专项报告|"
    r"募集说明书|申报稿|发行保荐书|上市保荐书|摊薄即期回报|可行性分析报告|前次募集资金|募集资金.{0,12}(?:存放|使用|专户|三方监管|理财|现金管理|置换|补流)|"
    r"注销.{0,14}(?:医疗器械注册证|药品注册|许可证|资质)|(?:医疗器械注册证|医疗器械生产许可证|许可证).{0,10}(?:变更|延续|续期|注销|获得受理)|"
    r"(?:向特定对象发行|定向增发).{0,24}(?:问询|回复|修订稿|提示性公告|审核中心意见|保荐|核查|说明书|承诺)|"
    r"(?:日常关联交易|对外担保|提供担保|使用.{0,8}闲置.{0,8}(?:资金|理财)|委托理财|股份质押|解除质押|股东减持|减持计划|减持进展|公司章程|修订.{0,8}制度|补选|换届|选举|聘任|辞职|离任|回购.{0,8}(?:进展|实施情况))"
    r")"
)
_V4_CRITICAL_FILING_OVERRIDE_RE = re.compile(
    r"(?:业绩预告|业绩快报|年度报告|半年度报告|季度报告|重大资产重组(?:预案|草案)|控制权变更|实际控制人变更|实控人变更|新药获批|获批上市|立案调查|行政处罚|终止上市|退市风险警示|破产重整)"
)
# Wave 0.2-B (A15): Procedural titles embedding affirmative severe operating shocks (e.g. halt of sole/core product line, debt default)
# MUST NOT be falsely vetoed as routine procedural filings, while negated clauses ("不涉及/未发生/未停产/未被列入") MUST stay filtered!
_V4_SEVERE_SHOCK_CORE_RE = re.compile(
    r"(?:"
    r"(?:唯一|核心|主要|全部|全面).{0,10}(?:产品|产线|生产线|工厂|基地|业务).{0,8}(?:停产|停工|停摆|瘫痪|关停|终止生产)|"
    r"(?:全面|全线)停产|主要产品停产|唯一产品停产|"
    r"(?:重大|债券|债务|票据|融资).{0,6}(?:违约|逾期|未能清偿)|"
    r"列入.{0,8}(?:实体清单|制裁清单)|出口管制制裁|"
    r"吊销.{0,10}(?:生产|经营|药品|医疗器械)许可证|"
    r"重大(?:安全|生产|环保)事故.{0,8}(?:停产|停工)"
    r")"
)
_V4_NEGATION_PREFIX_RE = re.compile(
    r"(?:(?:不涉及|未涉及|没有涉及|无涉及|未发生|不存在|并未|并无|绝无|尚未|没有|未被|未导致|未造成|不曾|未曾|并非|否认|澄清.{0,10}(?:无|未|不)|无(?:任何)?(?:重大)?|不构成|未出现)|(?:不|未|无|没|非)$)"
)
_V4_NEGATION_INTERNAL_RE = re.compile(
    r"(?:不涉及|未涉及|没有涉及|无涉及|未发生|不存在|并未|并无|绝无|尚未|没有|未被|未导致|未造成|不曾|未曾|未停产|未停工|未违约|未逾期|不构成|未出现|并非|未(?!能清偿)|无(?:任何)?(?:停产|停工|违约|逾期|列入)|不(?!能清偿)(?:涉及|构成|停产|停工|违约|逾期|存在|发生|影响))"
)
_V4_CLAUSE_SPLIT_RE = re.compile(r"[，,；;。！？!?\(\)（）【】\[\]暨：:\s]+")


def _has_affirmative_severe_operating_shock(title: str) -> bool:
    """Return True ONLY when title contains an affirmative (non-negated) severe operating shock clause (A15)."""
    for clause in _V4_CLAUSE_SPLIT_RE.split(title):
        cl = clause.strip()
        if not cl:
            continue
        for m in _V4_SEVERE_SHOCK_CORE_RE.finditer(cl):
            prefix = cl[: m.start()]
            matched = m.group(0)
            if _V4_NEGATION_PREFIX_RE.search(prefix):
                continue
            if _V4_NEGATION_INTERNAL_RE.search(matched):
                continue
            return True
    return False
_TRUE_RUMOR_RE = re.compile(
    r"(?:传闻|网传|小道消息|小作文|未经证实|市场消息称|据知情人士|未核实|rumor|unconfirmed|allegedly)",
    re.IGNORECASE,
)


_GENERIC_TOPIC_PREFIXES: frozenset[str] = frozenset(
    {
        "业绩预告",
        "业绩快报",
        "快讯",
        "快评",
        "公告",
        "研报",
        "重磅",
        "突发",
        "政策",
        "提示",
        "通知",
        "行业",
        "宏观",
        "解读",
        "点评",
        "追踪",
        "更新",
        "更正",
        "早报",
        "晚报",
        "快报",
        "关注",
        "速递",
        "财报",
        "数据",
        "消息",
        "专题",
        "深度",
        "要闻",
        "简讯",
        "提醒",
        "日程",
        "预期",
        "传闻",
        "辟谣",
    }
)


def _is_v4_procedural_or_minor_corporate_filing(title: str, summary: str = "") -> bool:
    """Return True when a corporate filing title is a routine procedural/intermediary/minor filing.

    Strictly checks `title` (NOT `summary`) so boilerplate compliance disclaimers inside a major contract's
    summary (e.g. '本次合同不涉及日常关联交易或对外担保') NEVER falsely veto a material catalyst!
    Severe operating shocks in `title` (A15: e.g. sole/core product halt, debt default) ALWAYS override procedural words.
    """
    _ = summary
    if _has_affirmative_severe_operating_shock(title):
        return False
    if re.search(
        r"会计师事务所|律师事务所|法律意见书|核查意见|保荐书|保荐(?:机构|人)|独立财务顾问|鉴证报告|专项说明|专项报告|募集说明书|申报稿|(?:审核)?问询函(?:的)?回复|反馈意见(?:的)?回复",
        title,
    ):
        return True
    if _V4_CRITICAL_FILING_OVERRIDE_RE.search(title) or _V4_EXTRA_MATERIAL_RE.search(title):
        return False
    return bool(_V4_PROCEDURAL_OR_MINOR_FILING_RE.search(title))


def _extract_entity_subject(ev: Mapping[str, Any]) -> str:
    """Extract normalized company/entity subject key for same-day same-subject display deduplication."""
    raw_subj = ev.get("subject")
    if isinstance(raw_subj, str) and raw_subj.strip():
        cleaned_subj = re.sub(
            r"^\s*[\[\【]\s*(?:00|30|60|68|83|87|43|92)\d{4}\s+([^\[\]\【\】]{1,24})\s*[\]\】]\s*",
            r"\1",
            raw_subj.strip(),
        ).strip()
        if cleaned_subj and cleaned_subj not in _GENERIC_TOPIC_PREFIXES:
            return cleaned_subj.lower()
    title = str(ev.get("title") or "").strip()
    m_shell = re.match(r"^\s*[\[\【]\s*(?:00|30|60|68|83|87|43|92)\d{4}\s+([^\[\]\【\】]{1,24})\s*[\]\】]", title)
    if m_shell:
        return m_shell.group(1).strip().lower()
    for sep in (" - ", " — "):
        if sep in title:
            head = title.split(sep, 1)[0].strip()
            if (
                2 <= len(head) <= 16
                and head not in _GENERIC_TOPIC_PREFIXES
                and not any(ch in head for ch in ("关于", "公告", "通知", "提示"))
            ):
                return head.lower()
    return ""


def _keyword_matches(text: str, keyword: str) -> bool:
    """Match ASCII/English keywords with strict word boundaries (preventing e.g. 'Chair' matching 'AI')."""
    if keyword.isascii():
        return bool(re.search(rf"(?<![A-Za-z0-9]){re.escape(keyword)}(?![A-Za-z0-9])", text, re.IGNORECASE))
    return keyword in text


def _any_keyword_matches(text: str, keywords: Sequence[str]) -> bool:
    return any(_keyword_matches(text, kw) for kw in keywords)


def _is_v4_material_corporate_event(title: str, summary: str = "") -> bool:
    if _has_affirmative_severe_operating_shock(title):
        return True
    if is_material_corporate_event_title(title):
        return True
    return bool(_V4_EXTRA_MATERIAL_RE.search(f"{title} {summary}"))


def _parse_iso_date_or_none(val: Any) -> date | None:
    if type(val) is not str or len(val) != 10:
        return None
    try:
        return date.fromisoformat(val)
    except ValueError:
        return None


def _shanghai_date_from_utc(ts: str | None) -> str | None:
    if not ts:
        return None
    try:
        return instant(ts).astimezone(SHANGHAI_TZ).date().isoformat()
    except Exception:
        return None


def _event_version_rank(ev: Mapping[str, Any]) -> tuple[str, int, str]:
    ev_rows = ev.get("evidence") or []
    rec_times = [str(r.get("received_at_utc") or "") for r in ev_rows if r.get("received_at_utc")]
    latest_rec = str(ev.get("latest_received_at_utc") or (max(rec_times) if rec_times else ""))
    return (latest_rec, int(ev.get("revision", 1)), str(ev.get("event_id") or ""))


def deduplicate_v4_events(events: Sequence[Mapping[str, Any]]) -> tuple[list[dict[str, Any]], int]:
    """Order-independent 4-tuple dedup requiring non-empty report_period for cross-period merge.

    Selects the authoritative lifecycle state by (latest_received_at_utc, revision, event_id),
    preserving all evidence provenance and flagging conflicts across merged records.
    """
    grouped: dict[str, list[dict[str, Any]]] = {}

    for ev in events:
        subj = (ev.get("subject") or "").strip() if isinstance(ev.get("subject"), str) else ""
        act = (ev.get("action") or "").strip() if isinstance(ev.get("action"), str) else ""
        obj = (ev.get("object_name") or "").strip() if isinstance(ev.get("object_name"), str) else ""
        rep = (ev.get("report_period") or "").strip() if isinstance(ev.get("report_period"), str) else ""

        if subj and act and obj and rep:
            key = f"4t:{subj.lower()}|{act.lower()}|{obj.lower()}|{rep.lower()}"
        else:
            key = f"id:{ev['event_id']}"
        grouped.setdefault(key, []).append(dict(ev))

    out: list[dict[str, Any]] = []
    merged_count = 0
    for key in sorted(grouped.keys()):
        bucket = grouped[key]
        if len(bucket) == 1:
            out.append(bucket[0])
            continue
        merged_count += len(bucket) - 1
        # Deterministic selection of latest lifecycle state regardless of input ordering (P1-10)
        winner = dict(max(bucket, key=_event_version_rank))
        by_id: dict[str, dict[str, Any]] = {}
        all_directions: set[str] = set()
        any_conflict = False
        tier_a_confirm_dates: set[str] = set()
        merged_ids: list[str] = []
        for item in bucket:
            merged_ids.append(str(item["event_id"]))
            # R3-P1-05: Preserve upstream cross-store merged_event_ids across secondary 4-tuple dedup!
            for mid in (item.get("merged_event_ids") or []):
                if mid:
                    merged_ids.append(str(mid))
            if item.get("effective_conflict"):
                any_conflict = True
            if item_has_tier_a_confirmation(item) and isinstance(item.get("actual_event_date"), str):
                tier_a_confirm_dates.add(str(item["actual_event_date"]))
            d_val = str(item.get("direction") or "unknown")
            if d_val not in ("", "unknown"):
                all_directions.add(d_val)
            for r in (item.get("evidence") or []):
                by_id.setdefault(str(r["evidence_id"]), dict(r))

        combined = sorted(by_id.values(), key=lambda x: (str(x.get("received_at_utc", "")), str(x["evidence_id"])))
        winner["evidence"] = combined
        winner["evidence_count_as_of"] = len(combined)
        winner["source_ids"] = sorted({str(r["source_id"]) for r in combined if r.get("source_id")})
        winner["source_licenses"] = sorted({str(r["source_license"]) for r in combined if r.get("source_license")})
        winner["merged_event_ids"] = sorted(set(merged_ids))
        winner["effective_conflict"] = bool(any_conflict or len(all_directions) > 1)
        # R4-P1-01: Winner's actual_event_date MUST be backed by a Tier A confirmed record for that same date!
        winner_actual = winner.get("actual_event_date")
        winner["has_tier_a_confirmation"] = bool(
            str(winner.get("effective_status") or "") == "confirmed"
            and isinstance(winner_actual, str)
            and winner_actual in tier_a_confirm_dates
        )
        if any(r.get("source_tier") == "tier_a_official" for r in combined):
            winner["source_tier"] = "tier_a_official"
        pub_times = [str(r["published_at_utc"]) for r in combined if r.get("published_at_utc")]
        rec_times = [str(r["received_at_utc"]) for r in combined if r.get("received_at_utc")]
        if pub_times:
            winner["latest_published_at_utc"] = max(pub_times)
        if rec_times:
            winner["latest_received_at_utc"] = max(rec_times)
        out.append(winner)

    return out, merged_count


def _single_day_bucket(
    *,
    td: date,
    ev_d: date,
    next_td: date | None,
    t_plus_1_enabled: bool,
) -> tuple[str, bool]:
    days_ahead = (ev_d - td).days
    if days_ahead <= 0:
        return "TODAY_OR_PAST", False
    if days_ahead > 7:
        return "LONG_TERM_CALENDAR", False
    if t_plus_1_enabled and next_td is not None and ev_d <= next_td:
        return "T_PLUS_1", True
    if days_ahead <= 3:
        return "WITHIN_3D", True
    return "WITHIN_7D", True


def classify_event_time_bucket(
    *,
    trade_date: str,
    event_date: str | None,
    event_date_end: str | None = None,
    date_precision: str,
    effective_status: str,
    actual_event_date: str | None,
    calendar: Any | None = None,
) -> dict[str, Any]:
    """Classify an event into mutually exclusive V4 7-day radar buckets with long-holiday T+1 disablement."""
    td = _parse_iso_date_or_none(trade_date)
    if td is None:
        raise Invalid(f"v4_invalid_trade_date:{trade_date}")

    # Realized on or before trade_date belongs to today/past, never future radar
    actual_d = _parse_iso_date_or_none(actual_event_date)
    if effective_status == "confirmed" and actual_d is not None and actual_d <= td:
        return {
            "time_bucket": "TODAY_OR_PAST",
            "time_bucket_zh": BUCKET_LABELS_ZH["TODAY_OR_PAST"],
            "days_ahead": (actual_d - td).days,
            "t_plus_1_enabled": True,
            "radar_time_eligible": False,
        }

    ev_d = _parse_iso_date_or_none(event_date)
    if ev_d is None or date_precision in ("unresolved", "relative", "month", "quarter"):
        return {
            "time_bucket": "UNCERTAIN_DATE",
            "time_bucket_zh": BUCKET_LABELS_ZH["UNCERTAIN_DATE"],
            "days_ahead": None,
            "t_plus_1_enabled": True,
            "radar_time_eligible": False,
        }

    cal = calendar if calendar is not None else build_builtin_v3_calendar()
    next_td_str = next_trading_day(cal, trade_date)
    next_td = _parse_iso_date_or_none(next_td_str) if next_td_str else None
    t_plus_1_enabled = bool(next_td is not None and (next_td - td).days <= 7)

    # P1-11: date_range REQUIRES a valid, non-missing end date >= start date and same bucket!
    if date_precision == "date_range":
        end_d = _parse_iso_date_or_none(event_date_end)
        if end_d is None or end_d < ev_d:
            return {
                "time_bucket": "UNCERTAIN_DATE",
                "time_bucket_zh": BUCKET_LABELS_ZH["UNCERTAIN_DATE"],
                "days_ahead": None,
                "t_plus_1_enabled": t_plus_1_enabled,
                "radar_time_eligible": False,
            }
        start_bucket, start_eligible = _single_day_bucket(
            td=td, ev_d=ev_d, next_td=next_td, t_plus_1_enabled=t_plus_1_enabled
        )
        end_bucket, _ = _single_day_bucket(
            td=td, ev_d=end_d, next_td=next_td, t_plus_1_enabled=t_plus_1_enabled
        )
        if end_bucket != start_bucket:
            return {
                "time_bucket": "UNCERTAIN_DATE",
                "time_bucket_zh": BUCKET_LABELS_ZH["UNCERTAIN_DATE"],
                "days_ahead": None,
                "t_plus_1_enabled": t_plus_1_enabled,
                "radar_time_eligible": False,
            }
        return {
            "time_bucket": start_bucket,
            "time_bucket_zh": BUCKET_LABELS_ZH[start_bucket],
            "days_ahead": (ev_d - td).days,
            "t_plus_1_enabled": t_plus_1_enabled,
            "radar_time_eligible": start_eligible,
        }

    start_bucket, start_eligible = _single_day_bucket(
        td=td, ev_d=ev_d, next_td=next_td, t_plus_1_enabled=t_plus_1_enabled
    )
    return {
        "time_bucket": start_bucket,
        "time_bucket_zh": BUCKET_LABELS_ZH[start_bucket],
        "days_ahead": (ev_d - td).days,
        "t_plus_1_enabled": t_plus_1_enabled,
        "radar_time_eligible": start_eligible,
    }


def _match_user_themes(title: str, summary: str, sectors: Sequence[str]) -> list[str]:
    text = f"{title} {summary}"
    sec_set = set(sectors)
    matched: list[str] = []
    for theme_id, cand_secs in EXPECTED_THEME_SECTOR_CANDIDATES.items():
        kw_hit = _any_keyword_matches(text, THEME_KEYWORDS.get(theme_id, ()))
        sec_hit = bool(sec_set & set(cand_secs))
        if kw_hit or (
            sec_hit
            and len(sec_set) <= 2
            and any(k in text for k in ("芯片", "算力", "机器人", "电网", "储能", "发电", "能源", "半导体", "自动化"))
        ):
            matched.append(theme_id)
    return matched


def _match_tracked_events(
    title: str, summary: str, tracked_events: Sequence[Mapping[str, Any]]
) -> list[str]:
    text = f"{title} {summary}"
    hits: list[str] = []
    for te in tracked_events:
        if str(te.get("status") or "active") == "archived":
            continue
        t_title = str(te.get("title") or "").strip()
        key_vars = str(te.get("key_variables") or "").strip()
        tokens = [tok.strip() for tok in (t_title.replace("，", ",").replace("、", ",").split(",")) if len(tok.strip()) >= 2]
        if key_vars:
            tokens.extend(tok.strip() for tok in key_vars.replace("，", ",").replace("、", ",").split(",") if len(tok.strip()) >= 2)
        if any(_keyword_matches(text, tok) for tok in tokens):
            hits.append(str(te["tracked_id"]))
    return hits


def _extract_event_first_public_utc(ev: Mapping[str, Any]) -> str | None:
    """Extract earliest valid UTC first-publication timestamp across explicit first_public fields & evidence rows (P1-Q02).

    NEVER falls back to latest_published_at_utc; explicit earlier first_public_at_utc ALWAYS bounds later reprints!
    """
    candidates: list[str] = []
    for explicit_key in ("first_public_at_utc", "first_published_at_utc"):
        raw = ev.get(explicit_key)
        if type(raw) is str and raw.strip():
            try:
                candidates.append(normalize_utc_key(raw))
            except Invalid:
                continue
    for row in ev.get("evidence") or []:
        if not isinstance(row, Mapping):
            continue
        pub_raw = row.get("published_at_utc")
        if type(pub_raw) is str and pub_raw.strip():
            try:
                candidates.append(normalize_utc_key(pub_raw))
            except Invalid:
                continue
    if candidates:
        return min(candidates)
    return None


def _inspect_expectation_benchmark(
    bm_entry: Mapping[str, Any] | None,
    *,
    ev: Mapping[str, Any],
    as_of_utc: str | None,
) -> dict[str, Any]:
    """Validate expectation benchmark with strict P1-Q02 pre-public freezing (frozen_at_utc < first_public_at_utc)."""
    first_pub_utc = _extract_event_first_public_utc(ev)
    out: dict[str, Any] = {
        "valid": False,
        "material_deviation": False,
        "benchmark_type": None,
        "raw_benchmark_type": None,
        "frozen_at_utc": None,
        "first_public_at_utc": first_pub_utc,
        "reject_reason": None,
    }
    if bm_entry is None or not isinstance(bm_entry, Mapping):
        return out
    bm_type = str(bm_entry.get("benchmark_type") or "")
    out["raw_benchmark_type"] = bm_type or None
    if bm_type not in ALLOWED_EXPECTATION_BENCHMARK_TYPES:
        out["reject_reason"] = "invalid_benchmark_type"
        return out
    if bm_entry.get("verified") is not True:
        out["reject_reason"] = "benchmark_not_verified"
        return out
    source_ref = bm_entry.get("source_ref") or bm_entry.get("evidence_ref")
    if type(source_ref) is not str or not source_ref.strip():
        out["reject_reason"] = "missing_benchmark_source_ref"
        return out
    frozen_raw = bm_entry.get("frozen_at_utc")
    if type(frozen_raw) is not str or not frozen_raw.strip():
        out["reject_reason"] = "missing_benchmark_frozen_at_utc"
        return out
    try:
        frozen_utc = normalize_utc_key(frozen_raw)
    except Invalid:
        out["reject_reason"] = "invalid_benchmark_frozen_at_utc"
        return out
    out["frozen_at_utc"] = frozen_utc
    if as_of_utc is not None and frozen_utc > normalize_utc_key(as_of_utc):
        out["reject_reason"] = "benchmark_frozen_after_as_of_utc"
        return out
    # P1-Q02 hard rule: missing first_public_at_utc fails closed; benchmark MUST be frozen STRICTLY BEFORE first public!
    if first_pub_utc is None:
        out["reject_reason"] = "missing_event_first_public_utc"
        return out
    if frozen_utc >= first_pub_utc:
        out["reject_reason"] = "benchmark_frozen_at_or_after_event_first_public"
        return out
    # Optional explicit frozen_before_event_utc field must also satisfy strict pre-public ordering when present
    if "frozen_before_event_utc" in bm_entry and bm_entry.get("frozen_before_event_utc") is not None:
        fbe_raw = bm_entry.get("frozen_before_event_utc")
        if type(fbe_raw) is not str or not fbe_raw.strip():
            out["reject_reason"] = "invalid_frozen_before_event_utc"
            return out
        try:
            fbe_utc = normalize_utc_key(fbe_raw)
        except Invalid:
            out["reject_reason"] = "invalid_frozen_before_event_utc"
            return out
        if fbe_utc > first_pub_utc or frozen_utc >= fbe_utc:
            out["reject_reason"] = "benchmark_frozen_before_event_utc_violation"
            return out

    # P1-13: If event carries explicit subject / report_period, benchmark MUST supply matching subject / report_period!
    ev_subj = (ev.get("subject") or "").strip() if isinstance(ev.get("subject"), str) else ""
    bm_subj = (bm_entry.get("subject") or "").strip() if isinstance(bm_entry.get("subject"), str) else ""
    if ev_subj:
        if not bm_subj or bm_subj.lower() != ev_subj.lower():
            out["reject_reason"] = "benchmark_subject_mismatch"
            return out
    elif bm_subj:
        out["reject_reason"] = "benchmark_unexpected_subject"
        return out

    ev_rep = (ev.get("report_period") or "").strip() if isinstance(ev.get("report_period"), str) else ""
    bm_rep = (bm_entry.get("report_period") or "").strip() if isinstance(bm_entry.get("report_period"), str) else ""
    if ev_rep:
        if not bm_rep or bm_rep.lower() != ev_rep.lower():
            out["reject_reason"] = "benchmark_report_period_mismatch"
            return out
    elif bm_rep:
        out["reject_reason"] = "benchmark_unexpected_report_period"
        return out

    raw_dev = bm_entry.get("material_deviation", False)
    if type(raw_dev) is not bool:
        out["reject_reason"] = "invalid_material_deviation_type"
        return out
    out["valid"] = True
    out["benchmark_type"] = bm_type
    out["material_deviation"] = raw_dev
    return out


def _validate_expectation_benchmark(
    bm_entry: Mapping[str, Any] | None,
    *,
    ev: Mapping[str, Any],
    as_of_utc: str | None,
) -> tuple[bool, bool]:
    """Validate an expectation benchmark entry (P1-13 & P1-Q02): strict frozen_at_utc < event_first_public_utc."""
    info = _inspect_expectation_benchmark(bm_entry, ev=ev, as_of_utc=as_of_utc)
    return bool(info["valid"]), bool(info["material_deviation"])


def score_event_6d(
    ev: Mapping[str, Any],
    *,
    trade_date: str,
    as_of_utc: str | None = None,
    tracked_events: Sequence[Mapping[str, Any]] = (),
    prior_events_by_id: Mapping[str, Mapping[str, Any]] | None = None,
    prior_event_ids: frozenset[str] = frozenset(),
    expectation_benchmarks: Mapping[str, Mapping[str, Any]] | None = None,
    calendar: Any | None = None,
) -> dict[str, Any]:
    """Compute canonical V4 6D (C/T/A/N/P/B) scores and radar admission for a single event."""
    title = str(ev.get("title") or "")
    summary = str(ev.get("summary") or "")
    text = f"{title} {summary}"
    sectors = [str(s) for s in (ev.get("impact_sectors") or [])]
    ev_rows = ev.get("evidence") or []
    source_ids = sorted({str(r.get("source_id") or "") for r in ev_rows if r.get("source_id")})
    has_rumor = any(bool(r.get("has_rumor_cue")) for r in ev_rows)
    has_tier_a_evidence = any(str(r.get("source_tier") or "") == "tier_a_official" for r in ev_rows)
    source_tier = "tier_a_official" if has_tier_a_evidence else str(ev.get("source_tier") or "tier_b_fast_news")
    if not has_tier_a_evidence and source_tier == "tier_a_official":
        source_tier = "tier_b_fast_news"
    status = str(ev.get("effective_status") or "upcoming")
    effective_conflict = bool(ev.get("effective_conflict"))

    # 1. C: Source credibility (0..3) — derived strictly from surviving primary evidence (R3-P1-02: Tier A schedule
    # cannot retroactively confirm a Tier B-only `confirmed` claim!)
    actual_ev_d = _parse_iso_date_or_none(ev.get("actual_event_date"))
    td_obj = _parse_iso_date_or_none(trade_date)
    has_true_rumor_text = bool(_TRUE_RUMOR_RE.search(text))
    has_tier_a_confirmation = bool(
        item_has_tier_a_confirmation(ev)
        and not has_true_rumor_text
        and actual_ev_d is not None
        and (td_obj is None or actual_ev_d <= td_obj)
    )
    if not source_ids or has_true_rumor_text:
        c_score = 0
    elif status == "confirmed" and not has_tier_a_confirmation:
        c_score = 1
    elif has_tier_a_evidence and any(
        s in (_DOMESTIC_OFFICIAL_SOURCES | _CROSS_BORDER_OFFICIAL_SOURCES) for s in source_ids
    ):
        c_score = 3
    elif has_tier_a_evidence:
        c_score = 2
    elif has_rumor:
        c_score = 0
    else:
        c_score = 1

    # 2. T: Mutually exclusive hard time bucket
    t_info = classify_event_time_bucket(
        trade_date=trade_date,
        event_date=ev.get("effective_event_date"),
        event_date_end=ev.get("event_date_end"),
        date_precision=str(ev.get("effective_date_precision") or "unresolved"),
        effective_status=status,
        actual_event_date=ev.get("actual_event_date"),
        calendar=calendar,
    )

    # Detect routine/procedural corporate filings (retained in all_candidates full denominator!).
    # P1-Q03 fix: Tier B fast-news reprints merged onto a CNINFO procedural/routine filing MUST NOT resurrect it!
    # Only an independent non-CNINFO official source (e.g. PBOC/NDRC/MIIT/Fed/HKEX) or severe operating shock (A15) overrides.
    has_cninfo = "cninfo_disclosure" in source_ids
    has_independent_official = any(s in _INDEPENDENT_NON_CNINFO_OFFICIAL_SOURCES for s in source_ids)
    is_cninfo_dominated = bool(has_cninfo and not has_independent_official)
    is_severe_operating_shock = _has_affirmative_severe_operating_shock(title)
    title_is_procedural = _is_v4_procedural_or_minor_corporate_filing(title, summary)
    is_procedural_cninfo = bool(
        (is_cninfo_dominated and title_is_procedural)
        or (not has_independent_official and title_is_procedural)
    )
    is_material_corp = bool(is_severe_operating_shock or ((not is_procedural_cninfo) and _is_v4_material_corporate_event(title, summary)))
    is_routine_noise = bool(
        not is_severe_operating_shock
        and (
            (is_cninfo_dominated and (is_procedural_cninfo or is_routine_corporate_governance_noise(title) or not is_material_corp))
            or (
                not has_independent_official
                and (is_procedural_cninfo or is_routine_corporate_governance_noise(title))
            )
        )
    )

    # 3. A: A-share relevance (0..3) with strict ASCII word boundaries (P1-12)
    is_overseas_only = bool(source_ids) and all(s in _CROSS_BORDER_OFFICIAL_SOURCES for s in source_ids)
    has_overseas_noise = _any_keyword_matches(text, _LOW_TRANSMISSION_OVERSEAS_NOISE)
    has_cross_border_link = _any_keyword_matches(text, _CROSS_BORDER_TRANSMISSION_KEYWORDS)
    has_domestic_source = any(
        s in _DOMESTIC_OFFICIAL_SOURCES or s.startswith(("sina_", "eastmoney_", "wallstreetcn_")) for s in source_ids
    )
    has_macro_kw = _any_keyword_matches(text, _MACRO_BROAD_KEYWORDS)

    if ev.get("override_a_score") is not None:
        a_score = int(ev["override_a_score"])
        if a_score < 0 or a_score > 3:
            raise Invalid(f"v4_invalid_a_score:{a_score}")
    elif is_overseas_only and has_overseas_noise and not has_cross_border_link:
        a_score = 0
    elif is_overseas_only and not has_cross_border_link and not sectors:
        a_score = 0
    elif has_domestic_source and (sectors or has_macro_kw or is_material_corp):
        a_score = 3
    elif is_overseas_only and has_cross_border_link:
        a_score = 2
    elif has_domestic_source:
        a_score = 1
    else:
        a_score = 1 if sectors else 0

    # 4. N: New information vs frozen expectation benchmark (0..3) — P1-13, P1-14 & P1-Q02
    bm_entry = (expectation_benchmarks or {}).get(str(ev["event_id"]))
    bm_info = _inspect_expectation_benchmark(bm_entry, ev=ev, as_of_utc=as_of_utc)
    has_valid_benchmark = bool(bm_info["valid"])
    benchmark_surprise = bool(bm_info["material_deviation"])

    prior_map = prior_events_by_id or {}
    eid_str = str(ev["event_id"])
    merged_ids = sorted(set([eid_str] + [str(x) for x in (ev.get("merged_event_ids") or []) if x]))
    prev_ev = prior_map.get(eid_str)
    if prev_ev is None:
        for mid in merged_ids:
            if mid in prior_map:
                prev_ev = prior_map[mid]
                break
    was_seen_before = prev_ev is not None or any(mid in prior_event_ids for mid in merged_ids)
    cur_rev = int(ev.get("revision", 1))
    cur_ev_date = ev.get("effective_event_date")

    if prev_ev is not None:
        # R3-P1-06: Identical-content Tier B reprint MUST NOT trigger changed_since_prior when status/dates/revision/facts are unchanged!
        prev_scores = prev_ev.get("scores_6d")
        c_upgraded = bool(isinstance(prev_scores, Mapping) and int(prev_scores.get("C", 0)) < 2 and c_score >= 2)
        confirm_upgraded = bool(
            "has_tier_a_confirmation" in prev_ev
            and not bool(prev_ev.get("has_tier_a_confirmation"))
            and has_tier_a_confirmation
        )
        title_changed = bool("title" in prev_ev and title.strip() != str(prev_ev.get("title") or "").strip())
        summary_changed = bool("summary" in prev_ev and summary.strip() != str(prev_ev.get("summary") or "").strip())
        sectors_changed = bool(
            "impact_sectors" in prev_ev
            and sorted(sectors) != sorted(str(s) for s in (prev_ev.get("impact_sectors") or []))
        )
        changed_since_prior = bool(
            status != str(prev_ev.get("effective_status") or "")
            or cur_ev_date != prev_ev.get("effective_event_date")
            or ("event_date_end" in prev_ev and ev.get("event_date_end") != prev_ev.get("event_date_end"))
            or ("actual_event_date" in prev_ev and ev.get("actual_event_date") != prev_ev.get("actual_event_date"))
            or cur_rev > int(prev_ev.get("revision", 1))
            or ("effective_conflict" in prev_ev and effective_conflict != bool(prev_ev.get("effective_conflict")))
            or c_upgraded
            or confirm_upgraded
            or title_changed
            or summary_changed
            or sectors_changed
        )
    elif was_seen_before:
        changed_since_prior = False
    else:
        changed_since_prior = True

    if not changed_since_prior:
        # P1-14: Unchanged event NEVER gets repeated new-information credit across days!
        n_score = 0
    elif benchmark_surprise:
        n_score = 3
    elif (not was_seen_before and status in ("confirmed", "rescheduled", "cancelled")) or (
        prev_ev is not None and (status != str(prev_ev.get("effective_status") or "") or cur_ev_date != prev_ev.get("effective_event_date") or cur_rev > int(prev_ev.get("revision", 1)))
    ):
        n_score = 2
    else:
        n_score = 1

    # 5. P: User focus relevance (0..3)
    matched_tracked = _match_tracked_events(title, summary, tracked_events)
    matched_themes = _match_user_themes(title, summary, sectors)
    cand_sector_union = {sc for secs in EXPECTED_THEME_SECTOR_CANDIDATES.values() for sc in secs}
    indirect_theme_sector = bool(set(sectors) & cand_sector_union)

    if matched_tracked:
        p_score = 3
    elif matched_themes:
        p_score = 2
    elif indirect_theme_sector:
        p_score = 1
    else:
        p_score = 0

    # 6. B: Impact breadth (0..3)
    if has_macro_kw or (is_overseas_only and _any_keyword_matches(text, ("FOMC", "federal funds", "CPI", "nonfarm", "美联储"))):
        b_score = 3
    elif len(sectors) >= 2:
        b_score = 2
    elif len(sectors) == 1:
        b_score = 1
    else:
        b_score = 0

    bucket_score = 3 * a_score + 3 * n_score + 2 * p_score + b_score

    # Strict admission rules (no cross-bucket compensation, C >= 2, A >= 1)
    decision = "radar_candidate"
    filter_reason: str | None = None
    if status == "cancelled":
        decision = "cancelled"
        filter_reason = "event_cancelled"
    elif status == "confirmed" and actual_ev_d is None:
        decision = "unverified_queue"
        filter_reason = "confirmed_missing_actual_event_date"
    elif status == "confirmed" and td_obj is not None and actual_ev_d > td_obj:
        decision = "unverified_queue"
        filter_reason = "confirmed_future_actual_date_inconsistent"
    elif status == "confirmed" and not has_tier_a_confirmation:
        decision = "unverified_queue"
        filter_reason = "confirmed_without_tier_a_evidence"
    elif c_score < 2:
        decision = "unverified_queue"
        filter_reason = "credibility_below_2"
    elif a_score == 0:
        decision = "source_index_only"
        filter_reason = "no_verifiable_a_share_transmission"
    elif is_routine_noise and not matched_tracked:
        decision = "filtered_noise"
        filter_reason = "procedural_or_minor_corporate_filing" if is_procedural_cninfo else "routine_corporate_governance_noise"
    elif t_info["time_bucket"] == "LONG_TERM_CALENDAR":
        decision = "long_term_calendar"
        filter_reason = "beyond_7d_long_term_calendar"
    elif t_info["time_bucket"] == "TODAY_OR_PAST":
        decision = "today_or_past_event"
        filter_reason = "already_occurred_or_today"
    elif t_info["time_bucket"] == "UNCERTAIN_DATE":
        decision = "uncertain_date_pending"
        filter_reason = "uncertain_or_unbounded_event_date"

    # Determine whether this event actually occurred or substantively changed on trade_date (R3-P1-06)
    latest_pub_utc = str(ev.get("latest_published_at_utc") or "")
    if not latest_pub_utc and ev_rows:
        pubs = [str(r.get("published_at_utc") or "") for r in ev_rows if r.get("published_at_utc")]
        latest_pub_utc = max(pubs) if pubs else ""
    latest_pub_sh_day = _shanghai_date_from_utc(latest_pub_utc)
    if status == "confirmed":
        # Confirmed events NEVER fall back to planned effective_event_date when actual_event_date is missing!
        is_today_material_event = bool(
            has_tier_a_confirmation
            and actual_ev_d is not None
            and (td_obj is None or actual_ev_d <= td_obj)
            and (
                ev.get("actual_event_date") == trade_date
                or (latest_pub_sh_day == trade_date and changed_since_prior)
            )
        )
    else:
        is_today_material_event = bool(
            (ev.get("effective_event_date") == trade_date and changed_since_prior)
            or (latest_pub_sh_day == trade_date and changed_since_prior)
        )

    event_time_sort = str(ev.get("effective_event_date") or latest_pub_utc or "9999-12-31")
    evidence_refs = [f"ev:{r['evidence_id']}" for r in ev_rows if r.get("evidence_id")]

    return {
        "event_id": eid_str,
        "merged_event_ids": merged_ids,
        "canonical_key": str(ev.get("canonical_key") or eid_str),
        "subject": str(ev.get("subject") or "").strip() or None,
        "title": title,
        "summary": summary,
        "source_ids": source_ids,
        "source_tier": source_tier,
        "has_tier_a_evidence": has_tier_a_evidence,
        "has_tier_a_confirmation": has_tier_a_confirmation,
        "impact_sectors": sectors,
        "effective_status": status,
        "effective_conflict": effective_conflict,
        "effective_event_date": ev.get("effective_event_date"),
        "event_date_end": ev.get("event_date_end"),
        "actual_event_date": ev.get("actual_event_date"),
        "confirmed_anchor_utc": ev.get("confirmed_anchor_utc"),
        "effective_date_precision": str(ev.get("effective_date_precision") or "unresolved"),
        "revision": cur_rev,
        "changed_since_prior": changed_since_prior,
        "is_today_material_event": is_today_material_event,
        "scores_6d": {
            "C": c_score,
            "T": t_info["time_bucket"],
            "A": a_score,
            "N": n_score,
            "P": p_score,
            "B": b_score,
        },
        "has_verified_expectation_benchmark": has_valid_benchmark,
        "expectation_material_deviation": benchmark_surprise,
        "first_public_at_utc": bm_info["first_public_at_utc"],
        "expectation_benchmark_type": bm_info["benchmark_type"],
        "expectation_benchmark_frozen_at_utc": bm_info["frozen_at_utc"],
        "expectation_benchmark_reject_reason": bm_info["reject_reason"],
        "bucket_score": bucket_score,
        "time_bucket": t_info["time_bucket"],
        "time_bucket_zh": t_info["time_bucket_zh"],
        "days_ahead": t_info["days_ahead"],
        "t_plus_1_enabled": t_info["t_plus_1_enabled"],
        "matched_themes": matched_themes,
        "matched_tracked_ids": matched_tracked,
        "is_routine_governance_noise": is_routine_noise,
        "decision": decision,
        "filter_reason": filter_reason,
        "event_time_sort": event_time_sort,
        "evidence_refs": evidence_refs,
    }


def evaluate_events_6d_and_radar(
    *,
    events: Sequence[Mapping[str, Any]],
    trade_date: str,
    as_of_utc: str | None = None,
    tracked_events: Sequence[Mapping[str, Any]] = (),
    prior_events_by_id: Mapping[str, Mapping[str, Any]] | None = None,
    prior_event_ids: frozenset[str] = frozenset(),
    expectation_benchmarks: Mapping[str, Mapping[str, Any]] | None = None,
    calendar: Any | None = None,
    max_radar_items: int = 5,
) -> dict[str, Any]:
    """Run order-independent 4-tuple dedup, 6D scoring, hard time-bucket radar selection & full-denominator retention."""
    deduped, merged_count = deduplicate_v4_events(events)
    evaluated = [
        score_event_6d(
            ev,
            trade_date=trade_date,
            as_of_utc=as_of_utc,
            tracked_events=tracked_events,
            prior_events_by_id=prior_events_by_id,
            prior_event_ids=prior_event_ids,
            expectation_benchmarks=expectation_benchmarks,
            calendar=calendar,
        )
        for ev in deduped
    ]

    def _dedup_display_same_subject(
        candidates: Sequence[dict[str, Any]],
        *,
        limit: int,
        per_bucket: bool = False,
    ) -> tuple[list[dict[str, Any]], set[str]]:
        """Keep at most 1 highest-ranked representative per (entity_subject[, time_bucket]) in display slots."""
        chosen: list[dict[str, Any]] = []
        deduped_ids: set[str] = set()
        seen_keys: set[tuple[str, str]] = set()
        for item in candidates:
            ent = _extract_entity_subject(item)
            if ent:
                bkey = (ent, str(item.get("time_bucket") or "")) if per_bucket else (ent, "today")
                if bkey in seen_keys:
                    deduped_ids.add(str(item["event_id"]))
                    continue
                seen_keys.add(bkey)
            chosen.append(item)
            if len(chosen) >= limit:
                break
        return chosen, deduped_ids

    radar_pool = [e for e in evaluated if e["decision"] == "radar_candidate" and e["time_bucket"] in TIME_BUCKET_ORDER]
    radar_pool.sort(
        key=lambda e: (
            TIME_BUCKET_ORDER[e["time_bucket"]],
            -int(e["bucket_score"]),
            str(e["event_time_sort"]),
            str(e["event_id"]),
        )
    )
    selected_radar, radar_subj_dedup_ids = _dedup_display_same_subject(
        radar_pool, limit=max_radar_items, per_bucket=True
    )
    selected_ids = {e["event_id"] for e in selected_radar}
    for e in evaluated:
        if e["decision"] == "radar_candidate":
            if e["event_id"] in selected_ids:
                e["decision"] = "selected_radar"
                e["filter_reason"] = None
            elif e["event_id"] in radar_subj_dedup_ids:
                e["decision"] = "radar_same_subject_deduped"
                e["filter_reason"] = "same_subject_deduped_in_display"
            else:
                e["decision"] = "radar_truncated_top_n"
                e["filter_reason"] = "exceeded_max_radar_items"

    # P1-11 & Wave 0.1: Today's catalysts strictly require actual occurrence/change on trade_date, non-noise (unless matched_tracked!),
    # C>=2, A>=1, and at most 1 representative per company entity (allowing 0..3 items — never pad with procedural filings!).
    today_catalyst_pool = sorted(
        [
            e
            for e in evaluated
            if e["decision"] == "today_or_past_event"
            and e["is_today_material_event"] is True
            and (not e.get("is_routine_governance_noise") or bool(e.get("matched_tracked_ids")))
            and e["scores_6d"]["C"] >= 2
            and e["scores_6d"]["A"] >= 1
        ],
        key=lambda e: (-int(e["bucket_score"]), str(e["event_id"])),
    )
    today_catalysts, cat_subj_dedup_ids = _dedup_display_same_subject(today_catalyst_pool, limit=3, per_bucket=False)
    for e in evaluated:
        if e["event_id"] in cat_subj_dedup_ids:
            e["filter_reason"] = "same_subject_deduped_in_display"

    long_term = [e for e in evaluated if e["decision"] == "long_term_calendar"]
    unverified = [e for e in evaluated if e["decision"] == "unverified_queue"]
    filtered_noise = [e for e in evaluated if e["decision"] == "filtered_noise"]
    no_a_share = [e for e in evaluated if e["decision"] == "source_index_only"]

    coverage_gaps: list[str] = []
    if any("cninfo_disclosure" in e["source_ids"] for e in evaluated):
        coverage_gaps.append("cninfo_wave0_single_page_coverage_limit")
    if not any(
        s in {"pbc_official", "ndrc_official", "miit_official", "mof_official", "nea_official"}
        for e in evaluated
        for s in e["source_ids"]
    ):
        coverage_gaps.append("domestic_ministry_direct_feeds_deferred_to_wave1")

    return {
        "trade_date": trade_date,
        "total_input_events": len(events),
        "dedup_merged_count": merged_count,
        "total_evaluated_candidates": len(evaluated),
        "selected_radar": selected_radar,
        "today_catalysts": today_catalysts,
        "long_term_calendar": long_term,
        "unverified_queue_count": len(unverified),
        "filtered_noise_count": len(filtered_noise),
        "no_a_share_transmission_count": len(no_a_share),
        "all_candidates": evaluated,
        "coverage_gaps": coverage_gaps,
    }


def build_minimal_scenarios(
    *,
    trade_date: str,
    market_analysis: Mapping[str, Any],
    events_analysis: Mapping[str, Any],
    calendar: Any | None = None,
) -> list[dict[str, Any]]:
    """Build Wave 0 minimal verifiable 3-scenario outlook (baseline / upside / downside, zero pseudo-probabilities)."""
    cal = calendar if calendar is not None else build_builtin_v3_calendar()
    next_td = next_trading_day(cal, trade_date) or trade_date
    state_3d = market_analysis.get("market_state_3d") or {}
    structure_zh = str(state_3d.get("structure_zh") or "分化")
    up_cnt = market_analysis.get("up_sector_count")
    radar = events_analysis.get("selected_radar") or []
    lead_event = radar[0]["title"] if radar else "未来七日核心待落地催化"
    sectors_sorted = sorted(
        [s for s in (market_analysis.get("sectors") or []) if s.get("r1_pct") is not None],
        key=lambda x: float(x["r1_pct"]),
        reverse=True,
    )
    strong_names = [s["name_zh"] for s in sectors_sorted[:2]] or ["相对强势行业"]
    weak_names = [s["name_zh"] for s in sectors_sorted[-2:]] or ["相对弱势行业"]

    return [
        {
            "scenario_kind": "baseline",
            "scenario_name_zh": "基准情景",
            "trigger_condition": f"下一交易日（{next_td}）上涨行业广度维持在当前{structure_zh}区间，且“{lead_event}”未出现超预期变化",
            "expected_transmission": f"存量资金延续结构轮动，{'、'.join(strong_names)}维持相对抗跌，{'、'.join(weak_names)}以窄幅震荡消化为主",
            "affected_sectors": strong_names + weak_names,
            "priority_indicators": ["31行业上涨家数", "前5行业成交占比", "相对5日超额收益R5"],
            "verification_deadline": next_td,
            "invalidation_condition": "上涨行业数单日扩至24个以上（全面扩散）或骤降至7个以下（全面退潮）",
        },
        {
            "scenario_kind": "upside",
            "scenario_name_zh": "改善情景",
            "trigger_condition": f"{next_td}全市场成交额较5日均值放大且31行业上涨家数升至≥20个（当前={up_cnt if up_cnt is not None else '未知'}）",
            "expected_transmission": f"风险偏好回暖，{'、'.join(weak_names)}与关注主线同步修复，行业上涨广度改善",
            "affected_sectors": weak_names,
            "priority_indicators": ["上涨行业数>=20", "弱势行业R1转正", "全市场成交额相对5日均值比"],
            "verification_deadline": next_td,
            "invalidation_condition": "仅少数权重大盘板块拉升而上涨行业数仍低于12个，或放量冲高回落",
        },
        {
            "scenario_kind": "downside",
            "scenario_name_zh": "恶化情景",
            "trigger_condition": f"{next_td}强势方向出现补跌（单日超额收益≤-2%）或上涨行业数降至≤7个",
            "expected_transmission": f"防御方向{'、'.join(strong_names)}承压，市场进入弱势扩散并触发高风险审校与降级保护",
            "affected_sectors": strong_names,
            "priority_indicators": ["强势行业单日超额<= -2%", "上涨行业数<=7", "基准跌破前日低点"],
            "verification_deadline": next_td,
            "invalidation_condition": "防御板块守住正超额且全市场上涨广度较前日回升至少6个行业",
        },
    ]
