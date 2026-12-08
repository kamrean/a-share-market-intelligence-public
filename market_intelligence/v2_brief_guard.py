"""Context-aware zero-source and V2 safety guard for Stage 5 rendered briefs."""

from __future__ import annotations

import re
from typing import Any, Iterable, Mapping
import unicodedata

from .v2_free_text_guard import guard_v2_text

_ZERO_WIDTH_RE = re.compile(r"[\u00ad\u034f\u180e\u200b-\u200f\u202a-\u202e\u2060-\u206f\ufeff]")
_BENCHMARK_CODE_RE = re.compile(
    r"(?<![A-Za-z0-9_.-])(?:000001\.SH|399001\.SZ|399006\.SZ)(?![A-Za-z0-9_.-])",
    re.IGNORECASE,
)

# Machine source identifiers known across V1 and V2 pipelines (unconditionally blocked).
KNOWN_SOURCE_IDS: tuple[str, ...] = (
    "sina_7x24_finance",
    "eastmoney_fast_news",
    "wallstreetcn_lives",
    "cninfo_disclosure",
    "swsresearch_sw_l1",
    "eastmoney_market_board",
    "local_daily_table_import",
    "api.369.top",
    "data369",
    "fed_press",
    "hkex_news",
    "nvidia_ir",
    "bls_macro",
    "baostock_standard_free",
    "tencent_daily_index",
    "market_csv",
    "paid_provider",
    "synthetic_primary",
    "synthetic_secondary",
    "synthetic_lead",
)

# Dedicated vendor / newsroom / data-feed names (blocked regardless of phrasing).
DEDICATED_SOURCE_NAMES: tuple[str, ...] = (
    "巨潮资讯网",
    "巨潮资讯",
    "财联社",
    "东方财富网",
    "东方财富",
    "新浪财经",
    "华尔街见闻",
    "同花顺",
    "万得资讯",
    "万得",
    "彭博社",
    "彭博",
    "路透社",
    "路透",
    "腾讯财经",
    "金十数据",
    "格隆汇",
    "雪球",
    "证券时报",
    "中国证券报",
    "上海证券报",
    "第一财经",
    "财新网",
    "财新",
    "CNINFO",
    "Eastmoney",
    "Wallstreetcn",
    "Sina Finance",
    "Bloomberg",
    "Reuters",
    "BaoStock",
    "Data369",
    "Wind",
    "Choice",
)

# Institutions that may legitimately appear as event subjects, blocked only in attribution context.
DUAL_USE_INSTITUTIONS: tuple[str, ...] = (
    "美国劳工统计局",
    "国家能源局",
    "国家统计局",
    "人民银行",
    "Federal Reserve",
    "美联储",
    "中国央行",
    "央行",
    "证监会",
    "上交所",
    "深交所",
    "北交所",
    "港交所",
    "财政部",
    "发改委",
    "工信部",
    "统计局",
    "商务部",
    "国务院",
    "能源局",
    "英伟达",
    "NVIDIA",
    "HKEX",
    "BLS",
    "SSE",
    "SZSE",
)

_DEDICATED_SOURCE_RE = re.compile(
    "(?:"
    + "|".join(
        rf"\b{re.escape(name)}\b" if re.fullmatch(r"[A-Za-z0-9 ]+", name) else re.escape(name)
        for name in sorted(DEDICATED_SOURCE_NAMES, key=len, reverse=True)
    )
    + ")",
    re.IGNORECASE,
)

_KNOWN_SOURCE_ID_RE = re.compile(
    r"(?<![A-Za-z0-9_])(?:"
    + "|".join(re.escape(src) for src in sorted(KNOWN_SOURCE_IDS, key=len, reverse=True))
    + r")(?![A-Za-z0-9_])",
    re.IGNORECASE,
)

_INST_ALTERNATION = "|".join(
    rf"\b{re.escape(name)}\b" if re.fullmatch(r"[A-Za-z ]+", name) else re.escape(name)
    for name in sorted(DUAL_USE_INSTITUTIONS, key=len, reverse=True)
)

_ATTR_PREFIX_RE = re.compile(
    rf"(?:^|[\s，,；;（(])(?:据|来自|引自|源自|援引|转自)\s*(?:{_INST_ALTERNATION})"
)
_ATTR_LABEL_RE = re.compile(
    r"(?:来源|消息源|信息源|数据来源|出处|报道来源|资料来源)\s*[:：]\s*\S+"
)
_ATTR_OUTLET_SUFFIX_RE = re.compile(
    rf"(?:{_INST_ALTERNATION})\s*(?:[^\n，,。；;）)]{{0,6}})?(?:官网|官方网站|网站|新闻页|新闻网|快讯频道|RSS|Feed|API|接口|披露网站|资讯平台)",
    re.IGNORECASE,
)
_ATTR_PAREN_BARE_RE = re.compile(
    rf"[（(]\s*(?:{_INST_ALTERNATION})\s*(?:官网|官方网站|网站|公告|报道|快讯|新闻|消息|电)?\s*[）)]"
)
_ATTR_PAREN_PREFIX_RE = re.compile(
    rf"[（(]\s*(?:据|来自|引自|源自|援引|来源[:：]?|出处[:：]?|报道[:：]?)\s*(?:{_INST_ALTERNATION})[^）)]*[）)]"
)

_URL_OR_LINK_RE = re.compile(
    r"(?:"
    r"(?:https?|ftp|file)://|"
    r"\bwww\.[A-Za-z0-9.-]+|"
    r"!\[[^\]]*\]\([^)]*\)|"
    r"\[[^\]]+\]\([^)]+\)|"
    r"^\s*\[[^\]]+\]:\s*\S+|"
    r"<(?:https?|ftp|file):[^>]+>|"
    r"<[A-Za-z0-9.-]+\.[A-Za-z]{2,}[^>]*>"
    r")",
    re.IGNORECASE | re.MULTILINE,
)

_DOMAIN_RE = re.compile(
    r"(?:"
    r"\bapi\.369\.top\b|"
    r"(?<![A-Za-z0-9_.-])[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.(?:com|cn|net|org|gov|edu|io|top|hk|us|info|biz|tv|cc)\b|"
    r"(?<![0-9.])\d{1,3}(?:\.\d{1,3}){3}:\d{2,5}\b"
    r")",
    re.IGNORECASE,
)

_INTERNAL_ID_RE = re.compile(
    r"(?:"
    r"\[E\d{2,}\]|"
    r"\b(?:evidence_id|batch_id|run_id|source_id|source_license|locator|canonical_key)\b|"
    r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b|"
    r"\b[0-9a-f]{32,64}\b"
    r")",
    re.IGNORECASE,
)

_FOOTNOTE_RE = re.compile(r"(?:\[\^[^\]]+\]|\[[0-9]{1,3}\])")

_SECRET_OR_PATH_RE = re.compile(
    r"(?:"
    r"\b(?:DEEPSEEK_API_KEY|GEMINI_API_KEY|DATA369_API_KEY)\b|"
    r"\bsk-[A-Za-z0-9]{10,}|"
    r"(?<![A-Za-z0-9])[A-Za-z]:[\\/]|"
    r"~/|"
    r"/(?:Users|home|tmp|var|etc)/"
    r")",
    re.IGNORECASE,
)


def _normalize_views(raw_text: str) -> tuple[str, str, str]:
    nfkc = unicodedata.normalize("NFKC", raw_text)
    stripped_zw = _ZERO_WIDTH_RE.sub("", nfkc)
    return raw_text, nfkc, stripped_zw


def _mask_benchmarks(text_val: str) -> str:
    return _BENCHMARK_CODE_RE.sub(" __BENCHMARK__ ", text_val)


def _clause_split(text_val: str) -> list[str]:
    return [part.strip() for part in re.split(r"[。；;\n!?！？]+", text_val) if part.strip()]


def scan_brief_text(
    text_val: str,
    *,
    block_name: str,
    dynamic_forbidden_tokens: Iterable[str] = (),
    run_v2_safety_guard: bool = True,
) -> list[dict[str, str]]:
    """Scan one text block or field across raw, NFKC, and zero-width-stripped views.

    Returns a list of `{"block": block_name, "rule_code": code}` diagnostics without
    ever echoing raw forbidden substrings, URLs, or credentials.
    """
    if type(text_val) is not str:
        return [{"block": block_name, "rule_code": "invalid_text_type"}]

    views = _normalize_views(text_val)
    found_codes: list[str] = []
    seen_codes: set[str] = set()

    def _add(code: str) -> None:
        if code not in seen_codes:
            seen_codes.add(code)
            found_codes.append(code)

    for view in views:
        masked = _mask_benchmarks(view)
        if _URL_OR_LINK_RE.search(view):
            _add("url_or_markdown_link_forbidden")
        if _DOMAIN_RE.search(masked):
            _add("domain_forbidden")
        if _INTERNAL_ID_RE.search(view):
            _add("internal_id_or_evidence_id_forbidden")
        if _FOOTNOTE_RE.search(view):
            _add("footnote_tag_forbidden")
        if _SECRET_OR_PATH_RE.search(view):
            _add("secret_or_local_path_forbidden")
        if _KNOWN_SOURCE_ID_RE.search(view):
            _add("known_source_id_forbidden")
        if _DEDICATED_SOURCE_RE.search(view):
            _add("dedicated_source_name_forbidden")

        for clause in _clause_split(view):
            if (
                _ATTR_PREFIX_RE.search(clause)
                or _ATTR_LABEL_RE.search(clause)
                or _ATTR_OUTLET_SUFFIX_RE.search(clause)
                or _ATTR_PAREN_BARE_RE.search(clause)
                or _ATTR_PAREN_PREFIX_RE.search(clause)
            ):
                _add("context_aware_attribution_forbidden")

        for raw_tok in dynamic_forbidden_tokens:
            if type(raw_tok) is not str:
                continue
            tok = raw_tok.strip()
            if len(tok) < 4:
                continue
            tok_norm = _ZERO_WIDTH_RE.sub("", unicodedata.normalize("NFKC", tok))
            if len(tok_norm) < 4:
                continue
            if re.fullmatch(r"[A-Za-z0-9_.-]+", tok_norm):
                pat = re.compile(rf"(?<![A-Za-z0-9_]){re.escape(tok_norm)}(?![A-Za-z0-9_])", re.IGNORECASE)
                if pat.search(masked):
                    _add("dynamic_provenance_token_forbidden")
            elif tok_norm in view:
                _add("dynamic_provenance_token_forbidden")

        if run_v2_safety_guard:
            for line in view.splitlines():
                stripped = line.strip()
                if not stripped:
                    continue
                v2_errs = guard_v2_text(stripped, block_name, max_len=2000)
                for err in v2_errs:
                    _, _, rule = err.partition(":")
                    _add(rule or err)

    return [{"block": block_name, "rule_code": code} for code in found_codes]


def validate_brief_markdown(
    markdown_text: str,
    *,
    sections: Mapping[str, str] | None = None,
    dynamic_forbidden_tokens: Iterable[str] = (),
) -> dict[str, Any]:
    """Run final zero-source and safety checks on rendered sections and assembled Markdown."""
    diagnostics: list[dict[str, str]] = []
    seen_pairs: set[tuple[str, str]] = set()

    def _extend(items: list[dict[str, str]]) -> None:
        for item in items:
            key = (item["block"], item["rule_code"])
            if key not in seen_pairs:
                seen_pairs.add(key)
                diagnostics.append(item)

    if sections:
        for block_name, block_text in sections.items():
            if not block_text:
                continue
            _extend(
                scan_brief_text(
                    block_text,
                    block_name=block_name,
                    dynamic_forbidden_tokens=dynamic_forbidden_tokens,
                    run_v2_safety_guard=True,
                )
            )

    _extend(
        scan_brief_text(
            markdown_text,
            block_name="full_markdown",
            dynamic_forbidden_tokens=dynamic_forbidden_tokens,
            run_v2_safety_guard=True,
        )
    )

    return {
        "passed": len(diagnostics) == 0,
        "violation_count": len(diagnostics),
        "diagnostics": diagnostics,
    }
