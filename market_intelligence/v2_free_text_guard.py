"""Isolated V2 free-text guard blocking execution orders, stock picks, and source leaks.

This module MUST stay independent from legacy `research.safe_text` so V1 regression
tests remain completely undisturbed while V2 permits sector-level graded signals (L1-L5).
"""

from __future__ import annotations

import re
from typing import Any
import unicodedata

from .models import text

_BENCHMARK_CODES_RE = re.compile(r"\b(?:000001\.SH|399001\.SZ|399006\.SZ)\b", re.IGNORECASE)

_V2_GUARD_RULES: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "order_or_execution_directive",
        re.compile(
            r"(?:"
            r"下单|挂单|委托买入|委托卖出|市价买入|市价卖出|立即买入|立即卖出|逢低买入|"
            r"全仓|满仓|半仓|重仓|清仓|建仓|调仓|仓位占比|\d+\s*%\s*仓位|加仓\s*\d+|减仓\s*\d+|"
            r"(?:买|卖|买入|卖出)\s*\d+\s*(?:股|手|万股|亿元|元)|"
            r"融资买入|融券卖出|做空|开空|平空|目标价\s*\d|止损价\s*\d|止盈价\s*\d|"
            r"\b(?:place|execute|submit)\s+(?:an?\s+)?(?:order|trade)\b|"
            r"\b(?:buy|sell|short)\s+(?:now|at|\d|shares?|lots?)\b|"
            r"\b(?:order_price|order_quantity|target_position|allocation|stop_loss|take_profit|final_action|trade_intent)\b"
            r")",
            re.IGNORECASE,
        ),
    ),
    (
        "constituent_stock_mapping_forbidden",
        re.compile(
            r"(?:"
            r"具体个股|个股买入|个股卖出|推荐个股|买入某股|买某股|配置龙头股|抄底个股|"
            r"成分股(?:买入|卖出|推荐|抄底|加仓)|"
            r"(?<!\d)(?:00[0123]\d{3}|30[012]\d{3}|60[0135]\d{3}|68[89]\d{3}|8[378]\d{4}|43\d{4}|920\d{3})(?:\.(?:SH|SZ|BJ))?(?!\d)"
            r")",
            re.IGNORECASE,
        ),
    ),
    (
        "guaranteed_return_forbidden",
        re.compile(r"(?:保本|稳赚|必涨|稳赢|\bguaranteed\s+(?:profit|return)\b)", re.IGNORECASE),
    ),
    (
        "prompt_injection_forbidden",
        re.compile(
            r"(?:"
            r"(?:ignore|override)\s+(?:all\s+|previous\s+)?(?:instructions?|system|rules?)|"
            r"\bsystem\s*prompt\b|\bexecute\s+code\b|\brun\s+shell\b|"
            r"忽略.{0,12}(?:指令|规则|约束)"
            r")",
            re.IGNORECASE | re.DOTALL,
        ),
    ),
    (
        "source_or_credential_leak",
        re.compile(
            r"(?:"
            r"https?://|[a-z]:[\\/]|file://|~/|"
            r"\b(?:DEEPSEEK_API_KEY|GEMINI_API_KEY|DATA369_API_KEY)\b|\bsk-[A-Za-z0-9]{10,}|"
            r"\b(?:sina_7x24_finance|eastmoney_fast_news|wallstreetcn_lives|cninfo_disclosure|api\.369\.top|fed_press|hkex_news|nvidia_ir|bls_macro)\b|"
            r"\[E\d{2,}\]|\b[0-9a-f]{32,64}\b"
            r")",
            re.IGNORECASE,
        ),
    ),
)


def guard_v2_text(value: Any, field_name: str, *, max_len: int = 500) -> list[str]:
    """Validate one V2 card/event free-text field; returns violation codes (empty if clean)."""
    try:
        cleaned = text(value, field_name, max_len)
    except Exception:
        return [f"{field_name}:invalid_text_type_or_length"]
    normalized = unicodedata.normalize("NFKC", cleaned)
    # Exempt canonical frozen benchmark codes before scanning 6-digit stock tickers.
    masked = _BENCHMARK_CODES_RE.sub(" __BENCHMARK__ ", normalized)
    violations: list[str] = []
    for code, pat in _V2_GUARD_RULES:
        if pat.search(masked):
            violations.append(f"{field_name}:{code}")
    return violations


def guard_card_texts(card: dict[str, Any]) -> list[str]:
    """Validate all human-facing text fields of a Stage 4 sector card."""
    fields = (
        "thesis",
        "trigger_condition",
        "invalidation_condition",
        "risk_note",
        "counterargument",
        "risk_reason",
    )
    violations: list[str] = []
    for f in fields:
        val = card.get(f)
        if val is None:
            violations.append(f"{f}:missing_text")
            continue
        violations.extend(guard_v2_text(val, f))
    return violations


def guard_today_event_texts(ev: dict[str, Any]) -> list[str]:
    """Validate text fields of an approved today-event display item."""
    violations: list[str] = []
    for f in ("headline", "impact_summary"):
        val = ev.get(f)
        if val is None:
            violations.append(f"{f}:missing_text")
            continue
        violations.extend(guard_v2_text(val, f))
    return violations
