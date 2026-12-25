"""V3 Stage 5b context-aware zh/en zero-source guard, 7-block layout check, and Block 5 watchlist code slot."""

from __future__ import annotations

import re
from typing import Any, Iterable, Mapping, Sequence
import unicodedata

from .models import Invalid
from .v2_brief_guard import (
    DEDICATED_SOURCE_NAMES,
    DUAL_USE_INSTITUTIONS,
    KNOWN_SOURCE_IDS,
    scan_brief_text,
)
from .v3_contracts import V3ExtensionContract, load_v3_extension_contract
from .v3_watchlist import validate_watchlist_observe_only

V3_BRIEF_TITLE_PREFIX = "# 盘后实盘研究简报 · "
V3_ADDENDUM_TITLE_PREFIX = "# 盘后实盘研究简报更正附页 · "

V3_BLOCK_SPECS: tuple[tuple[str, str], ...] = (
    ("block_1_market", "## 大盘数据"),
    ("block_2_macro_risk", "## 宏观与风险环境"),
    ("block_3_today_events", "## 今日重要事件"),
    ("block_4_sectors", "## 板块数据"),
    ("block_5_top3_signals", "## Top 3 板块研判与分级建议"),
    ("block_6_upcoming_events", "## 即将发生的重大事件"),
    ("block_7_tracking_corrections", "## 近期追踪与更正速览"),
)
V3_OMITTABLE_BLOCK_ID = "block_3_today_events"
V3_HEADING_TO_BLOCK: dict[str, str] = {heading: bid for bid, heading in V3_BLOCK_SPECS}
V3_WATCHLIST_LINE_PREFIX = "  - 观察名单（仅观察）："

V3_ADDENDUM_HEADINGS: tuple[str, ...] = (
    "## 更正概览",
    "## 事实勘误明细",
    "## 结论与评估影响说明",
)

_ZERO_WIDTH_RE = re.compile(r"[\u00ad\u034f\u180e\u200b-\u200f\u202a-\u202e\u2060-\u206f\ufeff]")
_BENCHMARK_CODE_RE = re.compile(
    r"(?<![A-Za-z0-9_.-])(?:000001\.SH|399001\.SZ|399006\.SZ)(?![A-Za-z0-9_.-])",
    re.IGNORECASE,
)
_SINGLE_DECIMAL_RE = re.compile(r"(?<![\d.])-?\d+\.\d+(?![\d.])")
_DATE_TOKEN_RE = re.compile(r"\b20\d{2}-\d{2}-\d{2}\b")
_NON_BENCH_STOCK_CODE_RE = re.compile(
    r"(?<!\d)(?:\d{6}\s*\.\s*(?:SH|SZ|BJ)|"
    r"(?:00[0-4]\d{3}|200\d{3}|30[012]\d{3}|43\d{4}|60[0135]\d{3}|68[89]\d{3}|8[378]\d{4}|900\d{3}|920\d{3}))(?!\d)",
    re.IGNORECASE,
)

# V3-specific machine source identifiers, providers, and internal IDs (unconditionally blocked in user Markdown)
V3_EXTRA_SOURCE_OR_INTERNAL_RE = re.compile(
    r"(?:"
    r"(?<![A-Za-z0-9_])(?:tushare_pro|tushare|akshare_isolated|akshare|sws_history_l1|swsresearch|"
    r"api\.tushare\.pro|api\.deepseek\.com|TUSHARE_TOKEN|DEEPSEEK_API_KEY|DATA369_API_KEY|"
    r"v3_market|v3_events|v3_eval|v3_brief|v3_corrections|v3_budget|v2_events|v2_market|"
    r"ev3-[0-9a-f]{16}|v2imp-[a-z]+-[0-9a-f-]{36}|res-[0-9a-f]{16}|hres-[0-9a-f]{16}|"
    r"r0q-[0-9a-f]{16}|corr-[A-Za-z0-9._-]{3,80}|root-[0-9a-f]{16}|rev-[0-9a-f]{16})(?![A-Za-z0-9_])|"
    r"deepseek\s+api\s+key|"
    r"\.sqlite3?\b|"
    r"\[E\d+\]"
    r")",
    re.IGNORECASE,
)

# English attribution guard (Defense 5: require_english_attribution_guard = true)
_EN_OUTLET_OR_INST = (
    r"(?:Reuters|Bloomberg|CNINFO|Eastmoney|Wallstreetcn|Sina\s+Finance|Wind|Choice|"
    r"Tushare|AkShare|SWS|Data369|BaoStock|Federal\s+Reserve|Fed|BLS|HKEX|SSE|SZSE|NVIDIA|"
    r"CNBC|WSJ|FT|Financial\s+Times|Caixin|Yicai|Xinhua|PBOC|CSRC|NBS|MOF|NDRC|MIIT|"
    r"official\s+(?:data|filings?|press|release|report|statement|website|feed)|"
    r"press\s+release|media\s+reports?|news\s+reports?|exchange\s+filings?|market\s+sources?)"
)
_EN_ATTR_LEADING_RE = re.compile(
    r"(?:"
    r"\baccording\s+to\s+(?:the\s+)?[A-Za-z][A-Za-z0-9 .&'/-]{1,48}|"
    r"(?:^|[\s(\[;,:])sources?\s*:\s*[A-Za-z\u4e00-\u9fff][^\n;。；)\]]{1,48}|"
    r"\breported\s+by\s+(?:the\s+)?[A-Za-z][A-Za-z0-9 .&'/-]{1,48}|"
    r"\bas\s+reported\s+(?:by|in)\s+(?:the\s+)?[A-Za-z][A-Za-z0-9 .&'/-]{1,48}|"
    r"\bciting\s+(?:the\s+)?[A-Za-z][A-Za-z0-9 .&'/-]{1,48}|"
    r"\bvia\s+(?:the\s+)?" + _EN_OUTLET_OR_INST + r"\b|"
    r"\bper\s+(?:the\s+)?" + _EN_OUTLET_OR_INST + r"\b|"
    r"\bfrom\s+(?:the\s+)?" + _EN_OUTLET_OR_INST + r"\s*(?:website|feed|rss|api|press|filing|release|report)?\b|"
    r"\b" + _EN_OUTLET_OR_INST + r"\s+(?:website|feed|rss|api|press\s+release|news\s+page|disclosure\s+portal)\b|"
    r"[(\[]\s*(?:source\s*:|via\s+|per\s+)?" + _EN_OUTLET_OR_INST + r"[^)\]]*[)\]]"
    r")",
    re.IGNORECASE,
)

# Controlled Block 5 watchlist line parser: "  - 观察名单（仅观察）：名称（6位代码）｜客观说明"
_WATCHLIST_ENTRY_RE = re.compile(
    r"^  - 观察名单（仅观察）：([^（()）\n]{1,64})（(\d{6})）｜([^\n]{4,240})$"
)
_WATCHLIST_FORBIDDEN_TEXT_RE = re.compile(
    r"(?:"
    r"(?<![A-Za-z0-9_])L[1-5](?![A-Za-z0-9_])|评级|个股评级|强烈推荐|谨慎推荐|"
    r"买入|卖出|建议买|建议卖|逢低买|抄底|追高|减持|增持|建仓|清仓|满仓|半仓|重仓|仓位|"
    r"目标价|止损|止盈|买卖点|挂单|下单|委托|"
    r"\b(?:buy|sell|short|target\s*price|price\s*target|stop\s*loss|take\s*profit|position\s*size|allocation|order)\b"
    r")",
    re.IGNORECASE,
)

_NUMBERED_HEADING_RE = re.compile(r"^\s*##\s*(?:[0-9一二三四五六七八九十]+[、.．)）\s])")
_ANY_ATX_HEADING_RE = re.compile(r"^[ \t]{0,3}(#{1,6})(?:\s+|$)")
_MD_INLINE_MARKUP_RE = re.compile(r"(?:\*\*|__|~~|[`*_])")


class V3BriefGuardFailed(Invalid):
    """Raised when V3 zero-source, English attribution, layout, or watchlist slot guards fail."""

    def __init__(self, diagnostics: Sequence[Mapping[str, str]]):
        self.diagnostics = [dict(d) for d in diagnostics]
        summary = ",".join(f"{d['block']}:{d['rule_code']}" for d in self.diagnostics[:10])
        super().__init__(f"v3_brief_guard_failed:{summary}")


def _normalize_views(raw_text: str) -> tuple[str, str, str, str]:
    nfkc = unicodedata.normalize("NFKC", raw_text)
    stripped_zw = _ZERO_WIDTH_RE.sub("", nfkc)
    # Strip inline Markdown emphasis/code delimiters so split tokens like `600**519**` or `According **to**` are caught
    stripped_md = _MD_INLINE_MARKUP_RE.sub("", stripped_zw)
    return raw_text, nfkc, stripped_zw, stripped_md


def _mask_safe_numbers_and_benchmarks(text_val: str) -> str:
    masked = _BENCHMARK_CODE_RE.sub(" __BENCHMARK__ ", text_val)
    masked = _DATE_TOKEN_RE.sub(" __DATE__ ", masked)
    masked = _SINGLE_DECIMAL_RE.sub(" __DEC__ ", masked)
    return masked


def scan_v3_brief_text(
    text_val: str,
    *,
    block_name: str,
    dynamic_forbidden_tokens: Iterable[str] = (),
    run_v2_safety_guard: bool = True,
    allow_stock_codes: bool = False,
) -> list[dict[str, str]]:
    """Scan a single V3 brief block or field for zh/en attribution, leaks, V3 IDs, and stock codes."""
    if type(text_val) is not str:
        return [{"block": block_name, "rule_code": "invalid_text_type"}]

    # Reuse V2 context-aware zero-source + V2 safety guard
    base_diags = scan_brief_text(
        text_val,
        block_name=block_name,
        dynamic_forbidden_tokens=dynamic_forbidden_tokens,
        run_v2_safety_guard=run_v2_safety_guard,
    )
    found: list[dict[str, str]] = []
    seen: set[str] = set()

    def _add(code: str) -> None:
        if code not in seen:
            seen.add(code)
            found.append({"block": block_name, "rule_code": code})

    for d in base_diags:
        rule_code = str(d.get("rule_code") or "")
        # When scanning a verified controlled watchlist slot line, only suppress V2's generic stock-code rule
        if allow_stock_codes and "stock_code" in rule_code:
            continue
        _add(rule_code)

    for view in _normalize_views(text_val):
        if V3_EXTRA_SOURCE_OR_INTERNAL_RE.search(view):
            _add("v3_source_or_internal_id_forbidden")
        for line in view.splitlines():
            if _EN_ATTR_LEADING_RE.search(line):
                _add("english_attribution_forbidden")
        if not allow_stock_codes:
            masked = _mask_safe_numbers_and_benchmarks(view)
            if _NON_BENCH_STOCK_CODE_RE.search(masked):
                _add("stock_code_forbidden_outside_block5_watchlist")

    return found


def _split_markdown_blocks(markdown_text: str) -> tuple[str | None, list[tuple[str, str]], list[str]]:
    """Parse `# title` and ordered `## heading` sections strictly without guessing."""
    lines = markdown_text.splitlines()
    title_line: str | None = None
    blocks: list[tuple[str, str]] = []
    layout_errors: list[str] = []

    cur_heading: str | None = None
    cur_lines: list[str] = []
    seen_nonempty = False

    for raw_line in lines:
        stripped = raw_line.strip()
        if not seen_nonempty and not stripped:
            continue
        m_atx = _ANY_ATX_HEADING_RE.match(raw_line)
        if not seen_nonempty:
            seen_nonempty = True
            if raw_line.startswith("# ") and not raw_line.startswith("## "):
                title_line = stripped
                continue
            layout_errors.append("missing_h1_title")
            # Continue parsing so all errors surface cleanly
        if m_atx is not None:
            hashes = m_atx.group(1)
            is_indented = raw_line[0] in (" ", "\t")
            if is_indented:
                layout_errors.append("indented_markdown_heading_forbidden")
                continue
            if hashes == "#":
                layout_errors.append("duplicate_h1_title")
                continue
            if hashes == "##":
                if _NUMBERED_HEADING_RE.match(raw_line):
                    layout_errors.append("numbered_block_heading_forbidden")
                if cur_heading is not None:
                    blocks.append((cur_heading, "\n".join(cur_lines)))
                cur_heading = stripped
                cur_lines = []
                continue
            layout_errors.append("unexpected_heading_level_forbidden")
            continue
        if cur_heading is None:
            if stripped:
                layout_errors.append("stray_text_before_first_h2_block")
        else:
            cur_lines.append(raw_line)

    if cur_heading is not None:
        blocks.append((cur_heading, "\n".join(cur_lines)))
    return title_line, blocks, layout_errors


def _validate_7block_headings(
    title_line: str | None,
    blocks: Sequence[tuple[str, str]],
    layout_errors: Sequence[str],
) -> list[dict[str, str]]:
    diags: list[dict[str, str]] = [
        {"block": "layout", "rule_code": err} for err in layout_errors
    ]
    if not title_line or not title_line.startswith(V3_BRIEF_TITLE_PREFIX):
        diags.append({"block": "layout", "rule_code": "invalid_v3_brief_title"})
    else:
        date_part = title_line[len(V3_BRIEF_TITLE_PREFIX):].strip()
        if not re.fullmatch(r"20\d{2}-\d{2}-\d{2}", date_part):
            diags.append({"block": "layout", "rule_code": "invalid_v3_brief_title_date"})

    headings = [h for h, _ in blocks]
    if len(headings) != len(set(headings)):
        diags.append({"block": "layout", "rule_code": "duplicate_block_heading"})

    unknown = [h for h in headings if h not in V3_HEADING_TO_BLOCK]
    if unknown:
        diags.append({"block": "layout", "rule_code": "unknown_block_heading"})

    expected_full = [h for _, h in V3_BLOCK_SPECS]
    expected_without_b3 = [h for bid, h in V3_BLOCK_SPECS if bid != V3_OMITTABLE_BLOCK_ID]
    if headings != expected_full and headings != expected_without_b3:
        diags.append({"block": "layout", "rule_code": "invalid_7block_sequence_or_missing_required_block"})

    return diags


def _build_certified_watchlist_lookup(
    expected_watchlist: Mapping[str, Any] | None,
    v3_contract: V3ExtensionContract,
) -> tuple[dict[tuple[str, str], dict[str, Any]], int, list[dict[str, str]]]:
    """Validate F24 watchlist structure and index certified `(stock_name, stock_code_6)` entries."""
    diags: list[dict[str, str]] = []
    if expected_watchlist is None:
        return {}, 0, diags
    try:
        validate_watchlist_observe_only(expected_watchlist, v3_contract=v3_contract)
    except Invalid:
        diags.append({"block": "block_5_top3_signals", "rule_code": "watchlist_contract_validation_failed"})
        return {}, 0, diags

    allowed_pairs: dict[tuple[str, str], dict[str, Any]] = {}
    max_per_sector = int(v3_contract.watchlist["max_stocks_per_sector"])
    total_max = 0
    for blk in expected_watchlist.get("rendered_blocks") or ():
        items = blk.get("items") or ()
        if len(items) > max_per_sector:
            diags.append({"block": "block_5_top3_signals", "rule_code": "watchlist_sector_cap_exceeded"})
            continue
        total_max += len(items)
        for it in items:
            sname = str(it.get("stock_name") or "").strip()
            code6 = str(it.get("stock_code_6") or "").strip()
            allowed_pairs[(sname, code6)] = dict(it)
    return allowed_pairs, total_max, diags


def _scan_block5_with_controlled_watchlist(
    block_body: str,
    *,
    allowed_pairs: Mapping[tuple[str, str], Mapping[str, Any]],
    max_watchlist_lines: int,
    dynamic_forbidden_tokens: Iterable[str],
) -> tuple[list[dict[str, str]], str]:
    """Validate Block 5: allow verified 6-digit codes ONLY inside certified watchlist lines, block elsewhere."""
    diags: list[dict[str, str]] = []
    free_lines: list[str] = []
    masked_lines: list[str] = []
    seen_pairs: set[tuple[str, str]] = set()
    wl_line_count = 0

    for raw_line in block_body.splitlines():
        if raw_line.startswith(V3_WATCHLIST_LINE_PREFIX):
            wl_line_count += 1
            m = _WATCHLIST_ENTRY_RE.fullmatch(raw_line)
            if not m:
                diags.append({"block": "block_5_top3_signals", "rule_code": "malformed_watchlist_slot_line"})
                masked_lines.append(raw_line)
                continue
            sname, code6, obj_note = m.group(1).strip(), m.group(2), m.group(3).strip()
            pair = (sname, code6)
            if pair not in allowed_pairs:
                diags.append({"block": "block_5_top3_signals", "rule_code": "uncertified_watchlist_stock_code"})
                masked_lines.append(raw_line)
                continue
            if pair in seen_pairs:
                diags.append({"block": "block_5_top3_signals", "rule_code": "duplicate_watchlist_stock_entry"})
            seen_pairs.add(pair)

            # Bind objective_note strictly to certified F24 objective_note so free-text ratings cannot be smuggled
            certified_note = str(allowed_pairs[pair].get("objective_note") or "").strip()
            if certified_note and obj_note != certified_note:
                diags.append({"block": "block_5_top3_signals", "rule_code": "watchlist_note_mismatch_with_certified"})

            # Enforce strict Observe-Only red lines on the watchlist line itself
            if _WATCHLIST_FORBIDDEN_TEXT_RE.search(sname) or _WATCHLIST_FORBIDDEN_TEXT_RE.search(obj_note):
                diags.append({"block": "block_5_top3_signals", "rule_code": "watchlist_observe_only_violation"})
            # Objective note itself must NOT embed any additional 6-digit stock code
            if _NON_BENCH_STOCK_CODE_RE.search(_mask_safe_numbers_and_benchmarks(obj_note)):
                diags.append({"block": "block_5_top3_signals", "rule_code": "watchlist_note_embedded_stock_code_forbidden"})

            # Mask ONLY the verified code6 slot and run full zero-source + V2 safety scan on the watchlist line
            masked_line = f"{V3_WATCHLIST_LINE_PREFIX}{sname}（__VERIFIED_WATCHLIST_CODE__）｜{obj_note}"
            diags.extend(
                scan_v3_brief_text(
                    masked_line,
                    block_name="block_5_top3_signals_watchlist",
                    dynamic_forbidden_tokens=dynamic_forbidden_tokens,
                    run_v2_safety_guard=True,
                    allow_stock_codes=False,
                )
            )
            masked_lines.append(masked_line)
        else:
            # Free text inside Block 5 MUST NOT contain ANY 6-digit stock code
            free_lines.append(raw_line)
            masked_lines.append(raw_line)

    if wl_line_count > max_watchlist_lines:
        diags.append({"block": "block_5_top3_signals", "rule_code": "watchlist_line_count_exceeds_certified"})

    if free_lines:
        diags.extend(
            scan_v3_brief_text(
                "\n".join(free_lines),
                block_name="block_5_top3_signals",
                dynamic_forbidden_tokens=dynamic_forbidden_tokens,
                run_v2_safety_guard=True,
                allow_stock_codes=False,
            )
        )
    return diags, "\n".join(masked_lines)


def validate_v3_brief_markdown(
    markdown_text: str,
    *,
    expected_watchlist: Mapping[str, Any] | None = None,
    dynamic_forbidden_tokens: Iterable[str] = (),
    v3_contract: V3ExtensionContract | None = None,
) -> dict[str, Any]:
    """Run complete V3 7-block layout, zh/en zero-source, V2 safety, and controlled Block 5 slot checks."""
    v3_con = v3_contract if v3_contract is not None else load_v3_extension_contract()
    if int(v3_con.brief_layout_v3["block_count"]) != 7:
        raise Invalid("v3_contract_block_count_mismatch")
    if v3_con.brief_layout_v3.get("require_english_attribution_guard") is not True:
        raise Invalid("v3_contract_requires_english_attribution_guard")

    diagnostics: list[dict[str, str]] = []
    seen_pairs: set[tuple[str, str]] = set()

    def _extend(items: Sequence[Mapping[str, str]]) -> None:
        for item in items:
            key = (str(item["block"]), str(item["rule_code"]))
            if key not in seen_pairs:
                seen_pairs.add(key)
                diagnostics.append({"block": key[0], "rule_code": key[1]})

    if type(markdown_text) is not str or not markdown_text.strip():
        _extend([{"block": "full_markdown", "rule_code": "empty_or_invalid_markdown"}])
        return {"passed": False, "violation_count": len(diagnostics), "diagnostics": diagnostics}

    title_line, blocks, layout_errors = _split_markdown_blocks(markdown_text)
    _extend(_validate_7block_headings(title_line, blocks, layout_errors))

    allowed_wl_pairs, max_wl_lines, wl_init_diags = _build_certified_watchlist_lookup(
        expected_watchlist,
        v3_con,
    )
    _extend(wl_init_diags)

    masked_full_parts: list[str] = [title_line or ""]
    for heading, body in blocks:
        block_id = V3_HEADING_TO_BLOCK.get(heading, "unknown_block")
        masked_full_parts.append(heading)
        if block_id == "block_5_top3_signals":
            b5_diags, b5_masked = _scan_block5_with_controlled_watchlist(
                body,
                allowed_pairs=allowed_wl_pairs,
                max_watchlist_lines=max_wl_lines,
                dynamic_forbidden_tokens=dynamic_forbidden_tokens,
            )
            _extend(b5_diags)
            masked_full_parts.append(b5_masked)
        else:
            _extend(
                scan_v3_brief_text(
                    body,
                    block_name=block_id,
                    dynamic_forbidden_tokens=dynamic_forbidden_tokens,
                    run_v2_safety_guard=True,
                    allow_stock_codes=False,
                )
            )
            masked_full_parts.append(body)

    # Full-document scan on watchlist-slot-masked Markdown catches cross-boundary leaks
    _extend(
        scan_v3_brief_text(
            "\n".join(masked_full_parts),
            block_name="full_markdown",
            dynamic_forbidden_tokens=dynamic_forbidden_tokens,
            run_v2_safety_guard=False,
            allow_stock_codes=False,
        )
    )

    return {
        "passed": len(diagnostics) == 0,
        "violation_count": len(diagnostics),
        "diagnostics": diagnostics,
        "block_count": len(blocks),
        "omitted_block_3": "## 今日重要事件" not in [h for h, _ in blocks],
    }


def validate_v3_correction_addendum_markdown(
    markdown_text: str,
    *,
    dynamic_forbidden_tokens: Iterable[str] = (),
) -> dict[str, Any]:
    """Validate M3 zero-source correction addendum Markdown (NO 6-digit stock codes allowed anywhere)."""
    diagnostics: list[dict[str, str]] = []
    seen_pairs: set[tuple[str, str]] = set()

    def _extend(items: Sequence[Mapping[str, str]]) -> None:
        for item in items:
            key = (str(item["block"]), str(item["rule_code"]))
            if key not in seen_pairs:
                seen_pairs.add(key)
                diagnostics.append({"block": key[0], "rule_code": key[1]})

    if type(markdown_text) is not str or not markdown_text.strip():
        _extend([{"block": "addendum", "rule_code": "empty_or_invalid_addendum"}])
        return {"passed": False, "violation_count": len(diagnostics), "diagnostics": diagnostics}

    title_line, blocks, layout_errors = _split_markdown_blocks(markdown_text)
    for err in layout_errors:
        _extend([{"block": "addendum_layout", "rule_code": err}])

    if not title_line or not title_line.startswith(V3_ADDENDUM_TITLE_PREFIX):
        _extend([{"block": "addendum_layout", "rule_code": "invalid_addendum_title"}])
    else:
        date_part = title_line[len(V3_ADDENDUM_TITLE_PREFIX):].strip()
        if not re.fullmatch(r"20\d{2}-\d{2}-\d{2}", date_part):
            _extend([{"block": "addendum_layout", "rule_code": "invalid_addendum_title_date"}])

    headings = tuple(h for h, _ in blocks)
    if headings != V3_ADDENDUM_HEADINGS:
        _extend([{"block": "addendum_layout", "rule_code": "invalid_addendum_headings"}])

    for heading, body in blocks:
        _extend(
            scan_v3_brief_text(
                body,
                block_name=f"addendum:{heading}",
                dynamic_forbidden_tokens=dynamic_forbidden_tokens,
                run_v2_safety_guard=True,
                allow_stock_codes=False,
            )
        )
    _extend(
        scan_v3_brief_text(
            markdown_text,
            block_name="addendum_full",
            dynamic_forbidden_tokens=dynamic_forbidden_tokens,
            run_v2_safety_guard=False,
            allow_stock_codes=False,
        )
    )

    return {
        "passed": len(diagnostics) == 0,
        "violation_count": len(diagnostics),
        "diagnostics": diagnostics,
    }


__all__ = [
    "DEDICATED_SOURCE_NAMES",
    "DUAL_USE_INSTITUTIONS",
    "KNOWN_SOURCE_IDS",
    "V3BriefGuardFailed",
    "V3_ADDENDUM_HEADINGS",
    "V3_ADDENDUM_TITLE_PREFIX",
    "V3_BLOCK_SPECS",
    "V3_BRIEF_TITLE_PREFIX",
    "V3_HEADING_TO_BLOCK",
    "V3_OMITTABLE_BLOCK_ID",
    "V3_WATCHLIST_LINE_PREFIX",
    "scan_v3_brief_text",
    "validate_v3_brief_markdown",
    "validate_v3_correction_addendum_markdown",
]
