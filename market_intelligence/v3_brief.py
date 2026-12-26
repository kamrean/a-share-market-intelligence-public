"""V3 Stage 5b minimal 7-block zero-source brief renderer, immutable artifact publisher, and rendered-only ACK."""

from __future__ import annotations

from contextlib import contextmanager
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
from typing import Any, Callable, Iterator, Mapping, Sequence

from .models import Invalid, canonical, digest, text, utc_now, stamp
from .store import CHECKOUT, external_path
from .v2_brief import F9_STATE_LABELS_ZH, LEVEL_LABELS_ZH
from .v2_contracts import V2Contract, V2Taxonomy, load_v2_contract, load_v2_taxonomy
from .v2_daily import current_thresholds_sha256
from .v3_brief_guard import (
    V3BriefGuardFailed,
    V3_BRIEF_TITLE_PREFIX,
    V3_WATCHLIST_LINE_PREFIX,
    scan_v3_brief_text,
    validate_v3_brief_markdown,
)
from .v3_calendar import TradingCalendar, load_v3_calendar
from .v3_contracts import V3ExtensionContract, load_v3_extension_contract
from .v3_evaluation import FORMAL_TOP3_RANKING_VERSION, freeze_inputs
from .v3_event_store import V3EventStore, strip_stock_codes_for_sector_aggregation
from .v3_formulas import evaluate_v3_formulas
from .v3_market_store import ALLOWED_RECORD_KINDS, V3MarketStore
from .v3_transport import advisory_file_lock, atomic_write_json, normalize_utc_key
from .v3_watchlist import validate_watchlist_observe_only

V3_BRIEF_SCHEMA_VERSION = 1
UPCOMING_ZH_TRANSLATION_VERSION = "v31_zh_v1"
_ONE_YI = Decimal("100000000")
_HUNDRED = Decimal("100")
_BENCHMARK_LABELS_ZH: Mapping[str, str] = {
    "000001.SH": "上证指数",
    "399001.SZ": "深证成指",
    "399006.SZ": "创业板指",
}
_DISCLOSURE_LABELS_ZH: Mapping[str, str] = {
    "exchange_official": "交易所披露",
    "proxy_estimate": "代理估算",
    "missing": "暂缺",
}
_REGIME_LABELS_ZH: Mapping[str, str] = {
    "easing": "偏宽松",
    "neutral": "中性",
    "tightening": "偏紧缩",
    "mixed": "分化",
}
_FLOW_LABELS_ZH: Mapping[str, str] = {
    "market_margin_balance": "沪深两市融资余额",
    "market_margin_buy": "沪深两市当日融资额",
    "sse_margin_balance": "上交所融资余额",
    "sse_margin_buy": "上交所当日融资额",
    "szse_margin_balance": "深交所融资余额",
    "szse_margin_buy": "深交所当日融资额",
    "northbound_net_buy": "北向资金净流入",
    "northbound_proxy": "北向资金代理",
}
_HIDDEN_MACRO_SERIES: frozenset[str] = frozenset({"CN_SHIBOR_3M"})
_ANOMALY_ONLY_MACRO_THRESHOLDS_PCT: Mapping[str, Decimal] = {
    "CN_SHIBOR_1W": Decimal("0.05"),
    "CN_SHIBOR_ON": Decimal("0.05"),
}
_MACRO_SERIES_LABELS_ZH: Mapping[str, str] = {
    "CES0000000001": "美国非农就业人数",
    "CUUR0000SA0": "美国消费者物价指数",
    "US_CPI_YOY": "美国消费者物价指数同比",
    "US_UST_10Y": "美国10年期国债收益率",
    "CN_LPR_1Y": "1年期贷款市场报价利率",
    "CN_LPR_5Y": "5年期以上贷款市场报价利率",
    "CN_SHIBOR_1W": "银行间1周同业拆借利率",
    "CN_SHIBOR_ON": "银行间隔夜同业拆借利率",
    "CN_DR007": "银行间7天质押回购利率",
    "CN_MLF_1Y": "1年期中期借贷便利利率",
    "CN_TSF_YOY": "社会融资规模存量同比",
    "CN_SOC_FIN_YOY": "社会融资规模存量同比",
    "CN_M2_YOY": "广义货币供应量同比",
    "CN_CGB_10Y": "中国10年期国债收益率",
    "CN_BOND_10Y": "中国10年期国债收益率",
    "CN_CGB_2Y": "中国2年期国债收益率",
    "CN_BOND_2Y": "中国2年期国债收益率",
    "CN_CGB_1Y": "中国1年期国债收益率",
    "CN_BOND_1Y": "中国1年期国债收益率",
    "CN_TERM_SPREAD_10Y_2Y": "中债10年与2年期限利差",
    "CN_TERM_SPREAD_10Y_1Y": "中债10年与1年期限利差",
}
_MACRO_UNIT_LABELS_ZH: Mapping[str, str] = {
    "pct": "个百分点",
    "percent": "个百分点",
    "%": "个百分点",
    "bp": "个基点",
    "bps": "个基点",
    "thousands_persons": "千人",
    "thousands": "千人",
    "index": "点",
    "index_1982_84_100": "点",
    "points": "点",
    "cny": "元",
}
_IMPACT_ORDER: Mapping[str, int] = {"high": 0, "medium": 1, "low": 2, "unknown": 3}

_EN_MULTI_WORD_RE = re.compile(r"[A-Za-z]{3,}(?:\s+[A-Za-z]{2,})+")
_EN_SINGLE_WORD_RE = re.compile(r"[A-Za-z]{3,}")
_LATIN_CHAR_RE = re.compile(r"[A-Za-z]")
_CJK_CHAR_RE = re.compile(r"[\u4e00-\u9fff]")
_YEAR_4_RE = re.compile(r"(?<!\d)(?:19|20)\d{2}(?!\d)")
_PERCENT_NUM_RE = re.compile(r"(?<![\d.+-])([+-]?\d+(?:\.\d+)?)\s*(?:%|个百分点)")
_UPCOMING_PREMATURE_REALIZED_RE = re.compile(
    r"(?:已经?(?:正式)?(?:落地|公布|发布|实施|生效|批准|维持|通过|完成|提高|上调|下调|调整|于)|确认落地)"
)
_EN_MONTH_MAP: Mapping[str, int] = {
    "january": 1, "jan": 1,
    "february": 2, "feb": 2,
    "march": 3, "mar": 3,
    "april": 4, "apr": 4,
    "may": 5,
    "june": 6, "jun": 6,
    "july": 7, "jul": 7,
    "august": 8, "aug": 8,
    "september": 9, "sep": 9, "sept": 9,
    "october": 10, "oct": 10,
    "november": 11, "nov": 11,
    "december": 12, "dec": 12,
}
_EN_DATE_RE = re.compile(
    r"\b(January|Jan\.?|February|Feb\.?|March|Mar\.?|April|Apr\.?|May|June|Jun\.?|"
    r"July|Jul\.?|August|Aug\.?|September|Sept?\.?|October|Oct\.?|November|Nov\.?|December|Dec\.?)"
    r"\s+(\d{1,2})(?:\s*,\s*|\s+)((?:19|20)\d{2})\b",
    re.IGNORECASE,
)
_EN_MONTH_YEAR_RE = re.compile(
    r"\b(January|Jan\.?|February|Feb\.?|March|Mar\.?|April|Apr\.?|May|June|Jun\.?|"
    r"July|Jul\.?|August|Aug\.?|September|Sept?\.?|October|Oct\.?|November|Nov\.?|December|Dec\.?)"
    r"\s+((?:19|20)\d{2})\b",
    re.IGNORECASE,
)
_ISO_DATE_RE = re.compile(r"\b((?:19|20)\d{2})-(\d{2})-(\d{2})\b")
_ZH_YMD_RE = re.compile(r"((?:19|20)\d{2})\s*年\s*(\d{1,2})\s*月\s*(\d{1,2})\s*日")
_US_SCOPE_RE = re.compile(
    r"\b(?:u\.?s\.?a?\.?|united\s+states|bureau\s+of\s+labor\s+statistics|bls)\b",
    re.IGNORECASE,
)
_NON_US_SCOPE_RE = re.compile(
    r"\b(?:u\.?k\.?|united\s+kingdom|britain|british|euro\s*zone|eurozone|european\s+union|"
    r"china|chinese|japan|japanese|canada|canadian|australia|australian|germany|german|france|french|"
    r"india|indian|korea|korean|hong\s+kong|singapore|switzerland|swiss)\b",
    re.IGNORECASE,
)
_EN_QUARTER_MAP: Mapping[str, str] = {
    "first": "一", "1st": "一", "q1": "一",
    "second": "二", "2nd": "二", "q2": "二",
    "third": "三", "3rd": "三", "q3": "三",
    "fourth": "四", "4th": "四", "q4": "四",
}
_NVIDIA_Q_RE = re.compile(
    r"\b(first|second|third|fourth|1st|2nd|3rd|4th|q1|q2|q3|q4)\s+quarter"
    r"(?:\s+and)?(?:\s+fiscal(?:\s+year)?)?\s+((?:19|20)\d{2})\b",
    re.IGNORECASE,
)
_UPCOMING_NON_REALIZED_STATUSES: frozenset[str] = frozenset(
    {"upcoming", "scheduled", "rescheduled", "needs_verification", "awaiting_verification"}
)


@contextmanager
def _managed_market_ro(
    market_store: str | Path | V3MarketStore,
    *,
    taxonomy: V2Taxonomy,
    v3_contract: V3ExtensionContract,
) -> Iterator[V3MarketStore]:
    if isinstance(market_store, V3MarketStore):
        yield market_store
        return
    opened = V3MarketStore.open_readonly(market_store, taxonomy=taxonomy, contract=v3_contract)
    try:
        yield opened
    finally:
        opened.close()


@contextmanager
def _managed_event_store(
    event_store: str | Path | V3EventStore,
    *,
    taxonomy: V2Taxonomy,
    read_only: bool,
) -> Iterator[V3EventStore]:
    if isinstance(event_store, V3EventStore):
        yield event_store
        return
    if read_only:
        opened = V3EventStore.open_readonly(event_store, taxonomy=taxonomy)
    else:
        opened = V3EventStore(event_store, taxonomy=taxonomy, read_only=False)
    try:
        yield opened
    finally:
        opened.close()


def _validate_external_dir(path_arg: str | Path) -> Path:
    path = Path(path_arg)
    if not path.is_absolute():
        raise Invalid("absolute_external_output_dir_required")
    for part in (path, *path.parents):
        if part.is_symlink() or part.is_junction():
            raise Invalid("linked_output_dir_forbidden")
    resolved = path.resolve()
    if resolved == CHECKOUT or CHECKOUT in resolved.parents:
        raise Invalid("v3_brief_artifacts_must_be_outside_checkout")
    if any((parent / ".git").exists() for parent in resolved.parents):
        raise Invalid("v3_brief_artifacts_must_be_outside_git_checkout")
    if path.exists() and not path.is_dir():
        raise Invalid("output_dir_must_be_directory")
    path.mkdir(parents=True, exist_ok=True)
    return path.resolve()


def resolve_v3_brief_run_dir(output_dir: str | Path, record_kind: str, run_id: str) -> Path:
    """Compute the deterministic brief run directory without creating it on disk."""
    if record_kind not in ALLOWED_RECORD_KINDS:
        raise Invalid(f"invalid_record_kind:{record_kind}")
    clean_run_id = text(run_id, "run_id", 120).strip()
    base = Path(output_dir)
    if not base.is_absolute():
        raise Invalid("absolute_external_output_dir_required")
    slug = re.sub(r"[^A-Za-z0-9._-]+", "_", clean_run_id).strip("._-") or "run"
    slug = slug[:40]
    suffix = hashlib.sha256(clean_run_id.encode("utf-8")).hexdigest()[:12]
    return base.resolve() / "runs" / record_kind / f"{slug}_{suffix}"


def _safe_run_dir(output_root: Path, record_kind: str, run_id: str) -> Path:
    if record_kind not in ALLOWED_RECORD_KINDS:
        raise Invalid(f"invalid_record_kind:{record_kind}")
    clean_run_id = text(run_id, "run_id", 120).strip()
    kind_root = output_root / "runs" / record_kind
    _validate_external_dir(kind_root)
    slug = re.sub(r"[^A-Za-z0-9._-]+", "_", clean_run_id).strip("._-") or "run"
    slug = slug[:40]
    suffix = hashlib.sha256(clean_run_id.encode("utf-8")).hexdigest()[:12]
    run_dir = kind_root / f"{slug}_{suffix}"
    _validate_external_dir(run_dir)
    if run_dir.resolve().parent != kind_root.resolve():
        raise Invalid("invalid_v3_brief_run_dir")
    return run_dir


def _exclusive_write_immutable_bytes(dest_path: Path, payload: bytes) -> str:
    """Atomically publish a brand-new immutable artifact via temp+fsync+os.link (never truncates, never overwrites)."""
    checked = external_path(dest_path)
    checked.parent.mkdir(parents=True, exist_ok=True)
    if checked.exists():
        raise Invalid(f"immutable_artifact_already_exists:{checked.name}")
    expected_sha = hashlib.sha256(payload).hexdigest()
    fd, tmp_name = tempfile.mkstemp(prefix=".v3imm_", suffix=".tmp", dir=str(checked.parent))
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        try:
            os.link(tmp_name, checked)
        except FileExistsError:
            raise Invalid(f"immutable_artifact_already_exists:{checked.name}") from None
    finally:
        if os.path.exists(tmp_name):
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
    readback_sha = hashlib.sha256(checked.read_bytes()).hexdigest()
    if readback_sha != expected_sha:
        raise Invalid("v3_brief_artifact_hash_mismatch_after_write")
    return expected_sha


def _atomic_write_manifest_json(dest_path: Path, obj: Mapping[str, Any]) -> str:
    checked = external_path(dest_path)
    checked.parent.mkdir(parents=True, exist_ok=True)
    payload = (json.dumps(dict(obj), ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8")
    expected_sha = hashlib.sha256(payload).hexdigest()
    fd, tmp_name = tempfile.mkstemp(prefix=".v3m_", suffix=".tmp", dir=str(checked.parent))
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, checked)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
    if hashlib.sha256(checked.read_bytes()).hexdigest() != expected_sha:
        raise Invalid("v3_manifest_hash_mismatch_after_write")
    return expected_sha


def _dec_opt(val: Any) -> Decimal | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        d = Decimal(str(val))
    except (InvalidOperation, ValueError):
        return None
    return d if d.is_finite() else None


def _fmt_pct(val: Any, *, already_percent: bool = False, signed: bool = True) -> str:
    d = _dec_opt(val)
    if d is None:
        return "暂无"
    pct = d if already_percent else (d * _HUNDRED)
    q = pct.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    sign = "+" if (signed and q > 0) else ""
    return f"{sign}{q}%"


def _fmt_ratio(val: Any, suffix: str = "倍") -> str:
    d = _dec_opt(val)
    if d is None:
        return "暂无"
    q = d.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    return f"{q}{suffix}"


def _fmt_yi(val_cny: Any, *, signed: bool = False) -> str:
    d = _dec_opt(val_cny)
    if d is None:
        return "暂无"
    q = (d / _ONE_YI).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    sign = "+" if (signed and q > 0) else ""
    return f"{sign}{q}亿元"


def _fmt_num(val: Any, digits: str = "0.01") -> str:
    d = _dec_opt(val)
    if d is None:
        return "暂无"
    return str(d.quantize(Decimal(digits), rounding=ROUND_HALF_UP))


def _fmt_macro_delta_zh(val: Any, raw_unit: str) -> tuple[str, Decimal | None, str]:
    d = _dec_opt(val)
    unit_low = str(raw_unit or "").strip().lower()
    unit_zh = _MACRO_UNIT_LABELS_ZH.get(unit_low, "")
    if not unit_zh and unit_low.startswith("index"):
        unit_zh = "点"
    if d is None:
        return "暂无", None, unit_zh
    norm = d.normalize()
    s = format(norm, "f")
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    sign = "+" if d > 0 else ""
    return f"{sign}{s}", d, unit_zh


def _extract_en_date_zh(text_val: str) -> str | None:
    m = _EN_DATE_RE.search(text_val)
    if m:
        mon_k = m.group(1).rstrip(".").lower()
        mon = _EN_MONTH_MAP.get(mon_k)
        if mon is not None:
            return f"{m.group(3)}年{mon}月{int(m.group(2))}日"
    m_iso = _ISO_DATE_RE.search(text_val)
    if m_iso:
        return f"{m_iso.group(1)}年{int(m_iso.group(2))}月{int(m_iso.group(3))}日"
    return None


def _extract_en_month_year_zh(text_val: str) -> str | None:
    m = _EN_MONTH_YEAR_RE.search(text_val)
    if m:
        mon = _EN_MONTH_MAP.get(m.group(1).rstrip(".").lower())
        if mon is not None:
            return f"{m.group(2)}年{mon}月"
    return None


def _extract_exact_dates(text_val: str) -> set[tuple[int, int, int]]:
    out: set[tuple[int, int, int]] = set()
    for m in _EN_DATE_RE.finditer(text_val):
        mon = _EN_MONTH_MAP.get(m.group(1).rstrip(".").lower())
        if mon is not None:
            out.add((int(m.group(3)), mon, int(m.group(2))))
    for m in _ISO_DATE_RE.finditer(text_val):
        out.add((int(m.group(1)), int(m.group(2)), int(m.group(3))))
    return out


def _extract_percent_decimals(text_val: str) -> set[Decimal]:
    vals: set[Decimal] = set()
    for m in _PERCENT_NUM_RE.finditer(text_val):
        d = _dec_opt(m.group(1))
        if d is not None:
            vals.add(d.normalize())
    return vals


def needs_chinese_translation(raw_title: str) -> bool:
    """Return True when a title contains untranslated English prose or pure-English terms (incl. short words)."""
    clean = strip_stock_codes_for_sector_aggregation(str(raw_title or "")).strip()
    if not clean:
        return False
    if _EN_MULTI_WORD_RE.search(clean):
        return True
    cjk_cnt = len(_CJK_CHAR_RE.findall(clean))
    if cjk_cnt == 0 and _EN_SINGLE_WORD_RE.search(clean):
        return True
    latin_cnt = len(_LATIN_CHAR_RE.findall(clean))
    return latin_cnt >= 10 and cjk_cnt < 4


def zh_translation_cache_key(raw_title: str) -> str:
    """Deterministic cache key bound to normalized source title and translation template version."""
    norm = re.sub(r"\s+", " ", strip_stock_codes_for_sector_aggregation(str(raw_title or "")).strip())
    payload = f"{UPCOMING_ZH_TRANSLATION_VERSION}\n{norm}".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def translate_official_title_deterministic(raw_title: str, *, event_date: str | None = None) -> str | None:
    """Layer-1 zero-token deterministic Chinese translator for high-frequency official English headlines."""
    clean = strip_stock_codes_for_sector_aggregation(str(raw_title or "")).strip()
    if not clean or not needs_chinese_translation(clean):
        return None
    low = clean.lower()
    cand: str | None = None
    is_explicit_us = bool(_US_SCOPE_RE.search(clean)) and not bool(_NON_US_SCOPE_RE.search(clean))
    period_zh = _extract_en_date_zh(clean) or _extract_en_month_year_zh(clean)
    period_prefix = period_zh if period_zh else ""

    if ("federal reserve" in low or "fomc" in low) and "pricing" in low and "payment services" in low:
        eff_zh = _extract_en_date_zh(clean) or (_extract_en_date_zh(str(event_date)) if event_date else None)
        suffix = f"（拟自{eff_zh}起生效）" if eff_zh else ""
        if "check services" in low:
            cand = f"美联储调整对银行及信用社支付服务定价与支票结算安排{suffix}"
        else:
            cand = f"美联储调整支付服务定价安排{suffix}"
    elif "federal reserve" in low and "capital requirement" in low:
        end_zh = _extract_en_date_zh(clean)
        ref_m = re.search(r"\bat\s+((?:19|20)\d{2})\s+levels?\b", clean, re.IGNORECASE)
        if ref_m and end_zh:
            cand = f"美联储拟将大型复杂银行额外资本要求维持在{ref_m.group(1)}年水平至{end_zh}"
        elif end_zh:
            cand = f"美联储调整大型银行资本监管要求安排（截至{end_zh}）"
        else:
            cand = "美联储发布大型银行资本监管要求调整安排"
    elif "fomc" in low or "federal open market committee" in low:
        if "minutes" in low:
            cand = f"美联储公布{period_prefix}议息会议纪要"
        elif "statement" in low:
            cand = f"美联储发布{period_prefix}议息会议政策声明"
        else:
            cand = f"美联储{period_prefix}议息会议政策日程安排"
    elif "federal reserve" in low and any(k in low for k in ("interest rate", "federal funds", "discount rate")):
        cand = f"美联储公布{period_prefix}利率政策安排"
    elif is_explicit_us and ("employment situation" in low or "nonfarm payroll" in low):
        cand = f"美国{period_prefix}非农就业与失业率月度数据发布"
    elif is_explicit_us and ("consumer price index" in low or re.search(r"\bcpi\b", low)):
        cand = f"美国{period_prefix}消费者物价指数月度数据发布"
    elif is_explicit_us and ("producer price index" in low or re.search(r"\bppi\b", low)):
        cand = f"美国{period_prefix}生产者物价指数月度数据发布"
    elif "nvidia" in low and any(k in low for k in ("financial results", "quarterly results", "earnings")):
        qm = _NVIDIA_Q_RE.search(clean)
        is_call = any(k in low for k in ("conference call", "sets ", "to announce", "upcoming", "will announce"))
        if qm:
            q_zh = _EN_QUARTER_MAP.get(qm.group(1).lower(), "")
            yr = qm.group(2)
            cand = (
                f"英伟达拟召开{yr}财年第{q_zh}季度业绩说明会"
                if is_call
                else f"英伟达{yr}财年第{q_zh}季度财务业绩发布"
            )
        else:
            cand = "英伟达季度财务业绩发布日程"

    if cand is None:
        return None
    if scan_v3_brief_text(cand, block_name="block_6_upcoming_events", run_v2_safety_guard=True, allow_stock_codes=False):
        return None
    return cand


def validate_translated_upcoming_title(
    raw_title: str,
    translated_zh: str,
    *,
    event_status: str = "upcoming",
    dynamic_forbidden_tokens: Sequence[str] = (),
) -> tuple[bool, str]:
    """Validate Layer-2 LLM Chinese translation: Chinese-only, exact year/date/percent fidelity, no upgrade, zero-source."""
    if type(translated_zh) is not str:
        return False, "invalid_type"
    zh = translated_zh.strip()
    if len(zh) < 4 or len(zh) > 180:
        return False, "invalid_length"
    if len(_CJK_CHAR_RE.findall(zh)) < 4:
        return False, "insufficient_chinese_chars"
    if needs_chinese_translation(zh):
        return False, "untranslated_english_remaining"

    raw_clean = strip_stock_codes_for_sector_aggregation(str(raw_title or ""))
    # Exact 4-digit year preservation
    for yr in sorted(set(_YEAR_4_RE.findall(raw_clean))):
        if not re.search(rf"(?<!\d){re.escape(yr)}(?!\d)", zh):
            return False, f"missing_year:{yr}"

    # Exact year-month-day preservation for explicit dates in raw_title (contiguous YYYY年M月D日 or YYYY-MM-DD)
    raw_dates = _extract_exact_dates(raw_clean)
    if raw_dates:
        zh_ymd_dates = {(int(m.group(1)), int(m.group(2)), int(m.group(3))) for m in _ZH_YMD_RE.finditer(zh)}
        zh_iso_dates = {(int(m.group(1)), int(m.group(2)), int(m.group(3))) for m in _ISO_DATE_RE.finditer(zh)}
        zh_all_dates = zh_ymd_dates | zh_iso_dates
        for yr_i, mon_i, day_i in sorted(raw_dates):
            if (yr_i, mon_i, day_i) not in zh_all_dates:
                return False, f"date_mismatch:{yr_i}-{mon_i:02d}-{day_i:02d}"

    # Exact percentage value set equality (blocks 5% -> 15% substring false pass & hallucinated percentages)
    raw_pcts = _extract_percent_decimals(raw_clean)
    zh_pcts = _extract_percent_decimals(zh)
    if raw_pcts != zh_pcts:
        return False, "percent_value_mismatch"

    if str(event_status or "upcoming").lower() in _UPCOMING_NON_REALIZED_STATUSES:
        if _UPCOMING_PREMATURE_REALIZED_RE.search(zh):
            return False, "premature_realized_wording"

    diags = scan_v3_brief_text(
        zh,
        block_name="block_6_upcoming_events",
        dynamic_forbidden_tokens=dynamic_forbidden_tokens,
        run_v2_safety_guard=True,
        allow_stock_codes=False,
    )
    if diags:
        return False, f"brief_guard_blocked:{diags[0]['rule_code']}"
    return True, "ok"


def fallback_chinese_upcoming_title(
    item: Mapping[str, Any],
    *,
    sector_name_map: Mapping[str, str] | None = None,
) -> str:
    """Layer-3 safe Chinese fallback when deterministic template and LLM translation are unavailable."""
    raw = strip_stock_codes_for_sector_aggregation(str(item.get("title") or "")).strip()
    low = raw.lower()
    ev_date = str(item.get("event_date") or "").strip()
    date_zh = _extract_en_date_zh(raw) or (_extract_en_date_zh(ev_date) if ev_date else None)
    if any(k in low for k in ("federal reserve", "fomc", "central bank", "monetary policy")):
        return f"海外央行政策或监管安排（预计{date_zh}生效或落地）" if date_zh else "海外央行政策或监管安排"
    if any(k in low for k in ("payroll", "employment", "cpi", "inflation", "ppi", "gdp", "consumer price")):
        return "海外重要宏观经济指标发布日程"
    if any(k in low for k in ("nvidia", "earnings", "financial results", "quarter", "semiconductor")):
        return "海外重点科技企业季度业绩或业务更新日程"
    secs = [
        (sector_name_map or {}).get(str(sc), "")
        for sc in (item.get("impact_sectors") or ())
        if (sector_name_map or {}).get(str(sc))
    ]
    if secs:
        return f"{'、'.join(secs[:2])}相关海外重要日程事项"
    return "海外重要宏观或市场日程事项"


def load_zh_translation_cache(cache_path: str | Path | None) -> dict[str, str]:
    """Read-only load of verified Chinese title translations from external cache file."""
    if cache_path is None:
        return {}
    path = Path(cache_path)
    if not path.is_file():
        return {}
    try:
        checked = external_path(path)
        obj = json.loads(checked.read_text(encoding="utf-8"))
    except (Invalid, OSError, UnicodeDecodeError, json.JSONDecodeError):
        return {}
    if not isinstance(obj, Mapping) or obj.get("version") != UPCOMING_ZH_TRANSLATION_VERSION:
        return {}
    raw_entries = obj.get("entries")
    if not isinstance(raw_entries, Mapping):
        return {}
    cleaned: dict[str, str] = {}
    for k, v in raw_entries.items():
        if (
            type(k) is str
            and len(k) == 64
            and type(v) is str
            and 4 <= len(v.strip()) <= 180
            and not needs_chinese_translation(v)
            and not scan_v3_brief_text(v, block_name="block_6_upcoming_events", run_v2_safety_guard=True, allow_stock_codes=False)
        ):
            cleaned[k] = v.strip()
    return cleaned


def update_zh_translation_cache(cache_path: str | Path, new_entries: Mapping[str, str]) -> int:
    """Append-only concurrency-safe update of external Chinese title translation cache (preserves prior versions & aborts on unreadable file)."""
    if not new_entries:
        return 0
    checked = external_path(cache_path)
    checked.parent.mkdir(parents=True, exist_ok=True)
    lock_path = checked.parent / f".{checked.name}.lock"
    added = 0
    with advisory_file_lock(lock_path):
        archived_versions: dict[str, dict[str, str]] = {}
        existing_entries: dict[str, str] = {}
        if checked.exists():
            try:
                raw_doc = json.loads(checked.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                # Never overwrite an existing unreadable/corrupt/non-UTF-8 cache file
                return 0
            if not isinstance(raw_doc, Mapping):
                return 0
            if isinstance(raw_doc.get("archived_versions"), Mapping):
                for av_k, av_v in raw_doc["archived_versions"].items():
                    if type(av_k) is str and isinstance(av_v, Mapping):
                        archived_versions[av_k] = {str(ek): str(ev) for ek, ev in av_v.items()}
            prev_ver = str(raw_doc.get("version") or "").strip()
            raw_prev_entries = raw_doc.get("entries")
            if isinstance(raw_prev_entries, Mapping):
                if prev_ver == UPCOMING_ZH_TRANSLATION_VERSION:
                    existing_entries = {str(ek): str(ev) for ek, ev in raw_prev_entries.items()}
                elif raw_prev_entries:
                    arch_key = prev_ver or "unversioned"
                    merged_arch = dict(archived_versions.get(arch_key) or {})
                    for ek, ev in raw_prev_entries.items():
                        merged_arch.setdefault(str(ek), str(ev))
                    archived_versions[arch_key] = merged_arch

        merged = dict(existing_entries)
        for k, v in sorted(new_entries.items()):
            if k in merged:
                continue
            if (
                type(k) is str
                and len(k) == 64
                and type(v) is str
                and 4 <= len(v.strip()) <= 180
                and not needs_chinese_translation(v)
                and not scan_v3_brief_text(v, block_name="block_6_upcoming_events", run_v2_safety_guard=True, allow_stock_codes=False)
            ):
                merged[k] = v.strip()
                added += 1
        if added > 0:
            doc_out: dict[str, Any] = {
                "schema_version": 1,
                "version": UPCOMING_ZH_TRANSLATION_VERSION,
                "entries": merged,
            }
            if archived_versions:
                doc_out["archived_versions"] = archived_versions
            atomic_write_json(checked, doc_out)
    return added


def _sanitize_watchlist_note_for_brief(raw_note: str) -> str:
    """Return certified F24 objective_note verbatim (already validated by validate_watchlist_observe_only)."""
    cleaned = str(raw_note or "").strip()
    return cleaned if cleaned else "仅观察"


def _validate_review_report_shape(review_report: Mapping[str, Any]) -> dict[str, Any]:
    if not isinstance(review_report, Mapping):
        raise Invalid("review_report_must_be_mapping")
    required = {
        "schema_version",
        "run_id",
        "trade_date",
        "as_of_utc",
        "record_kind",
        "input_record_kind",
        "taxonomy_version",
        "v3_contract_fingerprint",
        "content_fingerprint",
        "execution_mode",
        "approved_cards",
        "approved_today_events",
        "sector_rows_31",
        "watchlist",
        "upcoming_events_passthrough",
        "role2_hit_rates",
        "stage3_report",
    }
    missing = sorted(required - set(review_report.keys()))
    if missing:
        raise Invalid(f"review_report_missing_keys:{','.join(missing)}")
    if review_report.get("schema_version") != 1:
        raise Invalid("unsupported_review_report_schema_version")
    rk = str(review_report["record_kind"])
    in_rk = str(review_report["input_record_kind"])
    if rk not in ALLOWED_RECORD_KINDS or in_rk not in ALLOWED_RECORD_KINDS:
        raise Invalid("invalid_review_report_record_kind")
    if len(review_report["sector_rows_31"]) != 31:
        raise Invalid(f"review_report_requires_31_sector_rows:{len(review_report['sector_rows_31'])}")
    return dict(review_report)


def _scan_raw_dynamic_fields(
    *,
    approved_today_events: Sequence[Mapping[str, Any]],
    approved_cards: Sequence[Mapping[str, Any]],
    recent_corrections: Sequence[Mapping[str, Any]],
    dynamic_forbidden_tokens: Sequence[str],
) -> list[dict[str, str]]:
    diags: list[dict[str, str]] = []
    for ev in approved_today_events:
        for fld in ("headline", "impact_summary"):
            diags.extend(
                scan_v3_brief_text(
                    str(ev.get(fld) or ""),
                    block_name=f"block_3_today_events.{fld}",
                    dynamic_forbidden_tokens=dynamic_forbidden_tokens,
                    run_v2_safety_guard=True,
                    allow_stock_codes=False,
                )
            )
    for card in approved_cards:
        for fld in (
            "thesis",
            "trigger_condition",
            "invalidation_condition",
            "risk_note",
            "counterargument",
            "risk_reason",
        ):
            diags.extend(
                scan_v3_brief_text(
                    str(card.get(fld) or ""),
                    block_name=f"block_5_top3_signals.{fld}",
                    dynamic_forbidden_tokens=dynamic_forbidden_tokens,
                    run_v2_safety_guard=True,
                    allow_stock_codes=False,
                )
            )
    for corr in recent_corrections:
        diags.extend(
            scan_v3_brief_text(
                str(corr.get("public_summary_zh") or ""),
                block_name="block_7_tracking_corrections.correction_summary",
                dynamic_forbidden_tokens=dynamic_forbidden_tokens,
                run_v2_safety_guard=True,
                allow_stock_codes=False,
            )
        )
    return diags


def render_v3_brief(
    *,
    review_report: Mapping[str, Any],
    market_store: str | Path | V3MarketStore,
    event_store: str | Path | V3EventStore,
    recent_corrections: Sequence[Mapping[str, Any]] = (),
    eval_tracking_summary: Mapping[str, Any] | None = None,
    dynamic_forbidden_tokens: Sequence[str] = (),
    translation_cache_path: str | Path | None = None,
    calendar: TradingCalendar | None = None,
    v2_contract: V2Contract | None = None,
    v2_taxonomy: V2Taxonomy | None = None,
    v3_contract: V3ExtensionContract | None = None,
) -> dict[str, Any]:
    """Render minimal 7-block zero-source Chinese Markdown from frozen V3-S5a report & PIT stores."""
    rep = _validate_review_report_shape(review_report)
    tax = v2_taxonomy if v2_taxonomy is not None else load_v2_taxonomy()
    v2_con = v2_contract if v2_contract is not None else load_v2_contract()
    v3_con = v3_contract if v3_contract is not None else load_v3_extension_contract(
        v2_contract=v2_con,
        v2_taxonomy=tax,
    )
    cal = calendar if calendar is not None else load_v3_calendar()

    td = str(rep["trade_date"])
    cutoff_utc = normalize_utc_key(str(rep["as_of_utc"]))
    rk = str(rep["record_kind"])
    in_rk = str(rep["input_record_kind"])
    allow_replay = str(rep.get("replay_tag") or "") == "backfill_assisted_replay"

    # Re-load strictly point-in-time frozen snapshot & V3 formulas at exact review cutoff (no newer data)
    with (
        _managed_market_ro(market_store, taxonomy=tax, v3_contract=v3_con) as m_store,
        _managed_event_store(event_store, taxonomy=tax, read_only=True) as e_store,
    ):
        frozen = freeze_inputs(
            run_id=str(rep["run_id"]),
            trade_date=td,
            as_of_utc=cutoff_utc,
            market_store=m_store,
            event_store=e_store,
            record_kind=rk,
            input_record_kind=in_rk,
            allow_backfill_replay=allow_replay,
            calendar=cal,
            v2_contract=v2_con,
            v2_taxonomy=tax,
            v3_contract=v3_con,
        )
        if frozen.content_fingerprint != rep["content_fingerprint"]:
            raise Invalid("v3_brief_frozen_content_fingerprint_mismatch")
        v3_bundle = evaluate_v3_formulas(
            frozen=frozen,
            market_store=m_store,
            record_kind=rk,
            input_record_kind=in_rk,
            allow_backfill_replay=allow_replay,
            calendar=cal,
            v2_contract=v2_con,
            v2_taxonomy=tax,
            v3_contract=v3_con,
        )
        raw_events_as_of = e_store.load_events_as_of(cutoff_utc, record_kind=in_rk, active_only=False)
        raw_event_by_id = {str(e["event_id"]): e for e in raw_events_as_of}
        day_snap = m_store.load_market_snapshot_as_of(
            td,
            cutoff_utc,
            record_kind=in_rk,
            allow_backfill_replay=allow_replay,
        )

    # Validate F24 watchlist contract before rendering Block 5 slots
    watchlist = dict(rep["watchlist"])
    validate_watchlist_observe_only(watchlist, v3_contract=v3_con)
    wl_by_sector = {str(b["sector_code"]): b for b in watchlist.get("rendered_blocks") or ()}

    # --- Block 1: 大盘数据 ---
    b1_lines: list[str] = ["## 大盘数据"]
    bench_map = {str(b["symbol"]): b for b in (day_snap.get("benchmarks") or ())} if day_snap else {}
    for sym in ("000001.SH", "399001.SZ", "399006.SZ"):
        label = _BENCHMARK_LABELS_ZH[sym]
        brow = bench_map.get(sym)
        if brow is None:
            b1_lines.append(f"- {label}：收盘 暂无｜涨跌幅 暂无")
        else:
            ohlc_part = (
                f"｜开 {_fmt_num(brow.get('open'))} 高 {_fmt_num(brow.get('high'))} 低 {_fmt_num(brow.get('low'))}"
                if brow.get("ohlc_status") == "obtained"
                else ""
            )
            b1_lines.append(
                f"- {label}：收盘 {_fmt_num(brow.get('close'))}｜涨跌幅 {_fmt_pct(brow.get('pct_change'), already_percent=True)}{ohlc_part}"
            )
    mf = rep["stage3_report"]["market_formulas"]
    m_sum = day_snap.get("market_summary") if day_snap else None
    tot_turn_str = _fmt_yi(m_sum.get("total_turnover_cny")) if m_sum else "暂无"
    f2_5d = _fmt_ratio(mf["f2_ratio_5d"]["value"], suffix="倍")
    f2_20d = _fmt_ratio(mf["f2_ratio_20d"]["value"], suffix="倍")
    b1_lines.append(f"- 全市场总成交额：{tot_turn_str}｜5日均额比 {f2_5d}｜20日均额比 {f2_20d}")

    f21 = v3_bundle.f21_market_breadth
    if f21.status == "ok":
        adv = f21.details.get("up_count")
        dec = f21.details.get("down_count")
        flat = f21.details.get("flat_count")
        top5_share = _fmt_pct(f21.details.get("top5_turnover_concentration"), signed=False)
        flat_part = f"、平盘 {flat} 个" if (type(flat) is int and flat > 0) else ""
        b1_lines.append(
            f"- 行业广度：31 行业中上涨 {adv} 个、下跌 {dec} 个{flat_part}｜前五大行业成交额集中度 {top5_share}"
        )
    else:
        b1_lines.append("- 行业广度：当日覆盖不足，暂缺完整宽度统计")

    ok_flows = {fk: fcomp for fk, fcomp in v3_bundle.f23_flow_proxy.items() if fcomp.status == "ok"}
    has_mkt_bal = "market_margin_balance" in ok_flows
    has_mkt_buy = "market_margin_buy" in ok_flows
    flow_order = (
        "market_margin_balance",
        "market_margin_buy",
        "northbound_net_buy",
        "northbound_proxy",
        "sse_margin_balance",
        "szse_margin_balance",
        "sse_margin_buy",
        "szse_margin_buy",
    )
    flow_parts: list[str] = []
    for fk in flow_order:
        fcomp = ok_flows.get(fk)
        if fcomp is None:
            continue
        if has_mkt_bal and fk in ("sse_margin_balance", "szse_margin_balance"):
            continue
        if has_mkt_buy and fk in ("sse_margin_buy", "szse_margin_buy"):
            continue
        label_zh = _FLOW_LABELS_ZH.get(fk)
        if not label_zh:
            continue
        dtag = _DISCLOSURE_LABELS_ZH.get(str(fcomp.details.get("disclosure_tag") or ""), "暂缺")
        as_of_d = str(fcomp.window_end or "").strip()
        date_prefix = f"截至{as_of_d}，" if as_of_d else ""
        flow_parts.append(f"{label_zh}较前日变动 {_fmt_yi(fcomp.value, signed=True)}（{date_prefix}{dtag}）")
    if flow_parts:
        b1_lines.append("- 融资与资金变动：" + "；".join(flow_parts))
    else:
        b1_lines.append("- 融资与资金变动：暂无可核验融资或北向代理变动数据")

    # --- Block 2: 宏观与风险环境 ---
    b2_lines: list[str] = ["## 宏观与风险环境"]
    f16 = v3_bundle.f16_macro_regime
    if f16.status == "ok":
        reg_zh = _REGIME_LABELS_ZH.get(str(f16.value or ""), str(f16.value or "中性"))
        b2_lines.append(f"- 宏观流动性与利差环境：{reg_zh}")
    else:
        b2_lines.append("- 宏观流动性与利差环境：暂缺完整宏观序列，维持中性风控观察")

    f14_parts: list[str] = []
    for sid, comp in sorted(v3_bundle.f14_macro.items()):
        if comp.status != "ok" or comp.value is None or sid in _HIDDEN_MACRO_SERIES:
            continue
        label_zh = _MACRO_SERIES_LABELS_ZH.get(sid)
        if not label_zh:
            continue
        val_str, d_val, unit_zh = _fmt_macro_delta_zh(comp.value, comp.unit)
        if d_val is None or d_val == Decimal("0"):
            continue
        anom_thr = _ANOMALY_ONLY_MACRO_THRESHOLDS_PCT.get(sid)
        if anom_thr is not None:
            unit_low = str(comp.unit or "").strip().lower()
            cmp_abs = abs(d_val) / Decimal("100") if unit_low in ("bp", "bps") else abs(d_val)
            if cmp_abs < anom_thr:
                continue
        f14_parts.append(f"{label_zh}两期变动 {val_str}{unit_zh}")
    if f14_parts:
        b2_lines.append("- 宏观数值变动：" + "；".join(f14_parts[:6]))

    f5_vol = _fmt_pct(mf["f5_log_vol_20d"]["value"], signed=False)
    f5_dd = _fmt_pct(mf["f5_max_drawdown_20d"]["value"], signed=True)
    atr_alerts = [
        sc
        for sc, c in sorted(v3_bundle.f19_tr_atr14.items())
        if c.status == "ok" and c.value_decimal is not None and c.value_decimal > Decimal("1.5")
    ]
    atr_note = f"{len(atr_alerts)} 个行业真实波幅扩张高于 1.5倍" if atr_alerts else "未触发显著真实波幅扩张预警"
    b2_lines.append(f"- 市场波动与回撤预警：20日对数波动率 {f5_vol}｜20日最大回撤 {f5_dd}｜{atr_note}")

    val_high = [
        sc
        for sc, c in sorted(v3_bundle.f15_valuation.items())
        if c.status == "ok" and str(c.details.get("risk_flag") or "") == "valuation_extreme_high"
    ]
    val_ok_cnt = sum(1 for c in v3_bundle.f15_valuation.values() if c.status == "ok")
    if val_ok_cnt > 0:
        b2_lines.append(f"- 估值与拥挤度状态：{val_ok_cnt}/31 行业具备历史估值分位，其中高估预警 {len(val_high)} 个行业")
    else:
        b2_lines.append("- 估值与拥挤度状态：历史估值窗口不足三年，暂以短窗量价与回撤旗标为主")

    # --- Block 3: 今日重要事件 (omittable when 0 qualifying severe/medium events) ---
    max_today = int(v2_con.brief_layout["max_today_events"])
    sec_name_map = {s.sector_code: s.name_zh for s in tax.sectors}
    enriched_today: list[tuple[int, str, dict[str, Any]]] = []
    for ev in rep["approved_today_events"]:
        eid = str(ev["event_id"])
        raw_ev = raw_event_by_id.get(eid)
        imp = str(raw_ev.get("impact_level") or "unknown") if raw_ev is not None else "medium"
        if imp not in ("high", "medium"):
            continue
        enriched_today.append((_IMPACT_ORDER.get(imp, 3), eid, {**dict(ev), "impact_level": imp}))
    enriched_today.sort(key=lambda x: (x[0], x[1]))
    rendered_today_events = [item[2] for item in enriched_today[:max_today]]

    b3_lines: list[str] = []
    if rendered_today_events:
        b3_lines.append("## 今日重要事件")
        for ev in rendered_today_events:
            aff_zh = "、".join(sec_name_map.get(sc, sc) for sc in ev.get("affected_sectors") or ()) or "全市场"
            b3_lines.append(f"- 【{ev['headline']}】关联板块：{aff_zh}｜影响判断：{ev['impact_summary']}")

    # --- Block 4: 板块数据 (Daily Top 5 gainers + Top 3 losers; full 31 sectors preserved in eval_payload) ---
    b4_lines: list[str] = ["## 板块数据"]
    s3_adj_by_code = {str(a["sector_code"]): a for a in rep["stage3_report"]["sector_adjudications"]}
    sec_rows_snap = {str(s["sector_code"]): s for s in (day_snap.get("sectors") or ())} if day_snap else {}
    total_sec_turn = sum(
        (_dec_opt(r.get("turnover_cny")) or Decimal("0")) for r in sec_rows_snap.values()
    )
    gainer_rows: list[tuple[Decimal, str, str]] = []
    loser_rows: list[tuple[Decimal, str, str]] = []
    for sec in tax.sectors:
        sc = sec.sector_code
        srow = sec_rows_snap.get(sc) or {}
        if not srow or srow.get("is_valid_for_coverage") is False:
            continue
        pct_d = _dec_opt(srow.get("pct_change"))
        if pct_d is None or pct_d == Decimal("0"):
            continue
        adj = s3_adj_by_code[sc]
        pct_str = _fmt_pct(pct_d, already_percent=True, signed=True)
        t_dec = _dec_opt(srow.get("turnover_cny"))
        share_str = (
            _fmt_pct(t_dec / total_sec_turn, signed=False)
            if (t_dec is not None and total_sec_turn > 0)
            else "暂无"
        )
        parts = [f"涨跌 {pct_str}", f"成交占比 {share_str}"]
        f15_c = v3_bundle.f15_valuation.get(sc)
        if f15_c is not None and f15_c.status == "ok":
            parts.append(
                f"市盈率分位{_fmt_pct(f15_c.details.get('pe_percentile'), signed=False)}"
                f"/市净率分位{_fmt_pct(f15_c.details.get('pb_percentile'), signed=False)}"
            )
        f22_c = v3_bundle.f22_constituent_dispersion.get(sc)
        if f22_c is not None and f22_c.status == "ok":
            parts.append(
                f"成分上涨比{_fmt_pct(f22_c.details.get('constituent_up_ratio'), signed=False)}"
                f"/离散度{_fmt_pct(f22_c.details.get('dispersion_p90_p10'), signed=False)}"
            )
        pv_state_key = str((adj.get("price_volume_dimension") or {}).get("f9_state") or "unknown")
        pv_zh = F9_STATE_LABELS_ZH.get(pv_state_key, "暂无可核验状态")
        parts.append(f"量价 {pv_zh}")
        f20_c = v3_bundle.f20_intraday_shadow.get(sc)
        if f20_c is not None and f20_c.status == "ok" and bool(f20_c.details.get("distribution_trap_warning")):
            parts.append("长上影预警")
        side_label = "领涨" if pct_d > Decimal("0") else "领跌"
        line = f"- {side_label}｜{sec.name_zh}：" + "｜".join(parts)
        if pct_d > Decimal("0"):
            gainer_rows.append((-pct_d, sc, line))
        else:
            loser_rows.append((pct_d, sc, line))
    gainer_rows.sort(key=lambda item: (item[0], item[1]))
    loser_rows.sort(key=lambda item: (item[0], item[1]))
    b4_selected = [item[2] for item in gainer_rows[:5]] + [item[2] for item in loser_rows[:3]]
    if b4_selected:
        b4_lines.extend(b4_selected)
    else:
        b4_lines.append("- 当日有效行业均为平盘或数据暂缺，暂无领涨或领跌明细。")

    # --- Block 5: Top 3 板块研判与分级建议 (+ controlled F24 Observe-Only watchlist slot) ---
    b5_lines: list[str] = ["## Top 3 板块研判与分级建议"]
    approved_cards = sorted(
        list(rep["approved_cards"]),
        key=lambda c: (int(c.get("top3_rank", 99)), str(c.get("sector_code", ""))),
    )
    if not approved_cards:
        mode_note = (
            "受外发或双审风控约束，本期降级为本地观察模式，全部行业维持【L3 观察】。"
            if rep["execution_mode"] == "local_observe_only"
            else "本期未出现满足量价与已确认事件双证同向条件的板块，全部行业维持【L3 观察】。"
        )
        b5_lines.append(f"- 【L3 观察】{mode_note}")
    else:
        for card in approved_cards:
            sc = str(card["sector_code"])
            lvl = str(card["final_level"])
            lvl_zh = LEVEL_LABELS_ZH.get(lvl, lvl)
            name_zh = str(card.get("name_zh") or sec_name_map.get(sc, sc))
            sell_note = (
                "（持仓可参考分批减持或控制风险，空仓严格回避不抄底）"
                if lvl in ("L4", "L5")
                else ""
            )
            b5_lines.append(
                f"- 【{lvl_zh}｜{name_zh}】{sell_note}核心依据：{card['thesis']}｜"
                f"触发条件：{card['trigger_condition']}｜失效与风险：{card['invalidation_condition']}；"
                f"反方审校：{card['counterargument']}；风控要点：{card['risk_reason']}"
            )
            wl_blk = wl_by_sector.get(sc)
            if wl_blk and wl_blk.get("items"):
                for item in wl_blk["items"]:
                    sname = str(item["stock_name"]).strip()
                    code6 = str(item["stock_code_6"]).strip()
                    obj_note = _sanitize_watchlist_note_for_brief(str(item.get("objective_note") or ""))
                    b5_lines.append(f"{V3_WATCHLIST_LINE_PREFIX}{sname}（{code6}）｜{obj_note}")

    # Combine caller forbidden tokens with stripped licenses early so Block 6 translation validation enforces them
    dyn_forbidden = list(dynamic_forbidden_tokens)
    ob_audit = rep.get("outbound_audit") or {}
    for lic in ob_audit.get("stripped_licenses") or ():
        if type(lic) is str and lic.strip():
            dyn_forbidden.append(lic.strip())

    # --- Block 6: 即将发生的重大事件 (rendered-only ACK list captured here; 3-layer full-Chinese title resolution) ---
    b6_lines: list[str] = ["## 即将发生的重大事件"]
    today_rendered_ids = {str(e["event_id"]) for e in rendered_today_events}
    # Replay-immutability: render_v3_brief reads ONLY frozen `review_report["upcoming_titles_zh"]` (never mutable disk cache),
    # so re-rendering or resuming PENDING_ACK on any old or new report always yields byte-identical hashes.
    _ = translation_cache_path
    rep_upcoming_zh = rep.get("upcoming_titles_zh") if isinstance(rep.get("upcoming_titles_zh"), Mapping) else {}
    cached_zh_map: Mapping[str, str] = {}
    rendered_upcoming_items: list[dict[str, Any]] = []
    rendered_upcoming_titles_zh: dict[str, str] = {}
    for up in rep["upcoming_events_passthrough"]:
        eid = str(up["event_id"])
        if eid in today_rendered_ids:
            continue
        if len(rendered_upcoming_items) >= 5:
            break
        rendered_upcoming_items.append(dict(up))
        ev_date = str(up.get("event_date") or "日期待确认")
        title_raw = strip_stock_codes_for_sector_aggregation(str(up.get("title") or "")).strip()
        ev_status = str(up.get("status") or (raw_event_by_id.get(eid) or {}).get("effective_status") or "upcoming")
        if needs_chinese_translation(title_raw):
            title_zh: str | None = translate_official_title_deterministic(title_raw, event_date=ev_date)
            if title_zh is None:
                cand_rep = rep_upcoming_zh.get(eid)
                if type(cand_rep) is str:
                    ok_rep, _ = validate_translated_upcoming_title(
                        title_raw,
                        cand_rep,
                        event_status=ev_status,
                        dynamic_forbidden_tokens=dyn_forbidden,
                    )
                    if ok_rep:
                        title_zh = cand_rep.strip()
            if title_zh is None:
                cand_cache = cached_zh_map.get(zh_translation_cache_key(title_raw))
                if type(cand_cache) is str:
                    ok_cache, _ = validate_translated_upcoming_title(
                        title_raw,
                        cand_cache,
                        event_status=ev_status,
                        dynamic_forbidden_tokens=dyn_forbidden,
                    )
                    if ok_cache:
                        title_zh = cand_cache.strip()
            if title_zh is None:
                title_zh = fallback_chinese_upcoming_title(up, sector_name_map=sec_name_map)
            title_clean = title_zh
            rendered_upcoming_titles_zh[eid] = title_clean
        else:
            title_clean = title_raw
        secs_zh = "、".join(sec_name_map.get(sc, sc) for sc in (up.get("impact_sectors") or ())) or "综合板块"
        days_rem = up.get("days_remaining")
        status_zh = "今日到期" if days_rem == 0 else (f"距发生还剩 {days_rem} 天" if type(days_rem) is int else "时间窗口临近")
        b6_lines.append(f"- {ev_date}｜{title_clean}（关联：{secs_zh}）｜{status_zh}｜关注正式落地后的实际数据兑现")
    if not rendered_upcoming_items:
        b6_lines.append("- 近期暂无已核验的即将发生重大事件。")

    # --- Block 7: 近期追踪与更正速览 ---
    b7_lines: list[str] = ["## 近期追踪与更正速览"]
    hr = rep["role2_hit_rates"]
    by_side = hr.get("by_side") or {}
    mature_strs: list[str] = []
    insufficient_strs: list[str] = []
    for h in (1, 3, 5):
        for side_en, side_zh in (("buy", "多头"), ("sell", "空头")):
            b_info = by_side.get(f"T+{h}:{side_en}")
            if not isinstance(b_info, Mapping):
                continue
            n = int(b_info.get("sample_count", 0))
            if b_info.get("status") == "sufficient" and b_info.get("hit_rate") is not None:
                mature_strs.append(f"T+{h}{side_zh}胜率 {_fmt_pct(b_info['hit_rate'], signed=False)}（样本 {n}）")
            else:
                insufficient_strs.append(f"T+{h}{side_zh}样本不足（{n}/15）")
    if mature_strs:
        b7_lines.append("- 近期已成熟方向追踪：" + "；".join(mature_strs))
    else:
        total_n = int(hr.get("total_dedup_samples", 0))
        b7_lines.append(f"- 近期方向追踪：当前已成熟去重样本 {total_n} 条，各分桶未满 15 条门槛，暂不展示小样本胜率百分比。")
    if eval_tracking_summary:
        fpr = eval_tracking_summary.get("false_positive_rate")
        fnr = eval_tracking_summary.get("false_negative_rate")
        mean_ex = eval_tracking_summary.get("mean_excess_return")
        if fpr is not None or fnr is not None or mean_ex is not None:
            parts: list[str] = []
            if fpr is not None or fnr is not None:
                parts.append(f"误报率 {_fmt_pct(fpr, signed=False)}｜漏报率 {_fmt_pct(fnr, signed=False)}")
            if mean_ex is not None:
                parts.append(f"平均超额收益 {_fmt_pct(mean_ex, signed=True)}")
            b7_lines.append("- 近期误报与漏报概览：" + "｜".join(parts))

    clean_corrs: list[dict[str, Any]] = []
    for c in recent_corrections:
        if not isinstance(c, Mapping):
            continue
        summary_s = str(c.get("public_summary_zh") or "").strip()
        if not summary_s:
            continue
        # Enforce strict non-empty record_kind & PIT issued_at_utc <= cutoff_utc on Block 7 correction summaries
        c_kind = c.get("record_kind")
        if not c_kind or str(c_kind) != rk:
            raise Invalid(f"block7_correction_record_kind_mismatch:{c_kind}!={rk}")
        c_issued = c.get("issued_at_utc")
        if not c_issued or normalize_utc_key(str(c_issued)) > cutoff_utc:
            raise Invalid("block7_correction_issued_after_brief_as_of_utc")
        clean_corrs.append(dict(c))
    if clean_corrs:
        for c in clean_corrs[:5]:
            orig_td = str(c.get("trade_date") or td)
            seq = int(c.get("chain_seq", 1))
            b7_lines.append(f"- 历史勘误（{orig_td} 第{seq}次更正）：{c['public_summary_zh']}")
    else:
        b7_lines.append("- 近期更正速览：暂无更正记录。")

    # Assemble full Markdown
    sections_list = [b1_lines, b2_lines]
    if b3_lines:
        sections_list.append(b3_lines)
    sections_list.extend([b4_lines, b5_lines, b6_lines, b7_lines])
    markdown_text = f"{V3_BRIEF_TITLE_PREFIX}{td}\n\n" + "\n\n".join("\n".join(sec) for sec in sections_list) + "\n"

    # Pre-scan dynamic fields + full Markdown validation (fail closed before any disk write or ACK!)
    field_diags = _scan_raw_dynamic_fields(
        approved_today_events=rendered_today_events,
        approved_cards=approved_cards,
        recent_corrections=clean_corrs,
        dynamic_forbidden_tokens=dyn_forbidden,
    )
    md_check = validate_v3_brief_markdown(
        markdown_text,
        expected_watchlist=watchlist,
        dynamic_forbidden_tokens=dyn_forbidden,
        v3_contract=v3_con,
    )
    all_diags = list(field_diags) + list(md_check["diagnostics"])
    if all_diags:
        raise V3BriefGuardFailed(all_diags)

    eval_payload = {
        "schema_version": V3_BRIEF_SCHEMA_VERSION,
        "run_id": str(rep["run_id"]),
        "trade_date": td,
        "as_of_utc": cutoff_utc,
        "record_kind": rk,
        "input_record_kind": in_rk,
        "replay_tag": str(rep.get("replay_tag") or "point_in_time"),
        "taxonomy_version": str(rep["taxonomy_version"]),
        "thresholds_sha256": current_thresholds_sha256(v2_con),
        "v3_contract_fingerprint": str(rep["v3_contract_fingerprint"]),
        "content_fingerprint": str(rep["content_fingerprint"]),
        "execution_mode": str(rep["execution_mode"]),
        "transport_mode": str(rep.get("transport_mode") or "unknown"),
        "ranking_version": str(rep.get("ranking_version") or FORMAL_TOP3_RANKING_VERSION),
        "llm_posts_used": int(rep.get("llm_posts_used", 0)),
        "full_three_role_eligible": bool(rep.get("full_three_role_eligible", False)),
        "block3_omitted": not bool(rendered_today_events),
        "rendered_today_event_ids": [str(e["event_id"]) for e in rendered_today_events],
        "rendered_upcoming_event_ids": [str(u["event_id"]) for u in rendered_upcoming_items],
        "rendered_upcoming_titles_zh": rendered_upcoming_titles_zh,
        "sector_rows_31": list(rep["sector_rows_31"]),
        "watchlist": watchlist,
        "brief_sha256": hashlib.sha256(markdown_text.encode("utf-8")).hexdigest(),
    }

    return {
        "schema_version": V3_BRIEF_SCHEMA_VERSION,
        "run_id": str(rep["run_id"]),
        "trade_date": td,
        "as_of_utc": cutoff_utc,
        "record_kind": rk,
        "markdown": markdown_text,
        "brief_sha256": eval_payload["brief_sha256"],
        "eval_payload": eval_payload,
        "block3_omitted": not bool(rendered_today_events),
        "rendered_today_events": rendered_today_events,
        "rendered_upcoming_items": rendered_upcoming_items,
        "guard_report": md_check,
    }


def _stage_immutable_bytes_or_verify_identical(dest_path: Path, payload: bytes, label: str) -> str:
    """Create immutable artifact with O_EXCL; if an interrupted prior attempt left identical bytes, verify & reuse."""
    checked = external_path(dest_path)
    checked.parent.mkdir(parents=True, exist_ok=True)
    expected_sha = hashlib.sha256(payload).hexdigest()
    if checked.exists():
        actual_sha = hashlib.sha256(checked.read_bytes()).hexdigest()
        if actual_sha != expected_sha:
            raise Invalid(f"immutable_{label}_already_exists_with_different_content")
        return actual_sha
    return _exclusive_write_immutable_bytes(checked, payload)


def _read_and_verify_existing_file(path: Path, expected_sha: str, label: str) -> None:
    if not path.is_file():
        raise Invalid(f"committed_{label}_missing:{path.name}")
    actual = hashlib.sha256(path.read_bytes()).hexdigest()
    if actual != expected_sha:
        raise Invalid(f"immutable_{label}_sha256_mismatch")


def publish_v3_brief(
    *,
    review_report: Mapping[str, Any],
    market_store: str | Path | V3MarketStore,
    event_store: str | Path | V3EventStore,
    output_dir: str | Path,
    recent_corrections: Sequence[Mapping[str, Any]] = (),
    eval_tracking_summary: Mapping[str, Any] | None = None,
    dynamic_forbidden_tokens: Sequence[str] = (),
    translation_cache_path: str | Path | None = None,
    acked_at_utc: str | None = None,
    calendar: TradingCalendar | None = None,
    v2_contract: V2Contract | None = None,
    v2_taxonomy: V2Taxonomy | None = None,
    v3_contract: V3ExtensionContract | None = None,
    fault_hook: Callable[[str], None] | None = None,
) -> dict[str, Any]:
    """Render, guard, exclusively publish immutable brief+.eval.json, write rendered-only ACK, and commit manifest."""
    tax = v2_taxonomy if v2_taxonomy is not None else load_v2_taxonomy()
    v2_con = v2_contract if v2_contract is not None else load_v2_contract()
    v3_con = v3_contract if v3_contract is not None else load_v3_extension_contract(
        v2_contract=v2_con,
        v2_taxonomy=tax,
    )
    out_root = _validate_external_dir(output_dir)

    rendered = render_v3_brief(
        review_report=review_report,
        market_store=market_store,
        event_store=event_store,
        recent_corrections=recent_corrections,
        eval_tracking_summary=eval_tracking_summary,
        dynamic_forbidden_tokens=dynamic_forbidden_tokens,
        translation_cache_path=translation_cache_path,
        calendar=calendar,
        v2_contract=v2_con,
        v2_taxonomy=tax,
        v3_contract=v3_con,
    )

    run_id = rendered["run_id"]
    td = rendered["trade_date"]
    cutoff_utc = rendered["as_of_utc"]
    rk = rendered["record_kind"]
    clean_ack_utc = normalize_utc_key(acked_at_utc) if acked_at_utc is not None else None
    if clean_ack_utc is not None and clean_ack_utc <= cutoff_utc:
        raise Invalid("ack_timestamp_must_be_strictly_after_frozen_as_of_utc")
    run_dir = _safe_run_dir(out_root, rk, run_id)
    brief_path = run_dir / "brief.md"
    eval_path = run_dir / "brief.eval.json"
    manifest_path = run_dir / "publish_manifest.json"
    lock_path = run_dir / ".publish.lock"

    brief_bytes = rendered["markdown"].encode("utf-8")
    eval_bytes = (json.dumps(rendered["eval_payload"], ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8")
    expected_brief_sha = hashlib.sha256(brief_bytes).hexdigest()
    expected_eval_sha = hashlib.sha256(eval_bytes).hexdigest()
    pub_input_fp = digest(
        canonical(
            {
                "run_id": run_id,
                "record_kind": rk,
                "trade_date": td,
                "as_of_utc": cutoff_utc,
                "brief_sha256": expected_brief_sha,
                "eval_sha256": expected_eval_sha,
            }
        )
    )

    # Prepare rendered-only ACK items (only formal runs write formal reminder ACKs)
    ack_items = (
        [
            {
                "event_id": str(it["event_id"]),
                "revision": int(it["revision"]),
                "trigger_reasons": list(it.get("trigger_reasons") or ("rendered",)),
            }
            for it in rendered["rendered_upcoming_items"]
        ]
        if rk == "formal"
        else []
    )

    with advisory_file_lock(lock_path):
        if manifest_path.is_file():
            existing = json.loads(manifest_path.read_text(encoding="utf-8"))
            if existing.get("publication_fingerprint") != pub_input_fp:
                raise Invalid("immutable_committed_brief_conflict")
            _read_and_verify_existing_file(brief_path, str(existing["brief_sha256"]), "brief")
            _read_and_verify_existing_file(eval_path, str(existing["eval_sha256"]), "eval")
            if existing.get("status") == "COMMITTED":
                return {
                    **existing,
                    "idempotent_replay": True,
                }
            if existing.get("status") in ("PENDING_ACK", "STAGED"):
                # Verify pending_ack_items matches regenerated rendered ack_items (prevent manifest tampering)
                pending_acks = list(existing.get("pending_ack_items") or ())
                if pending_acks != ack_items:
                    raise Invalid("pending_ack_items_mismatch_with_rendered_brief")
                acks_persisted = 0
                if pending_acks and rk == "formal":
                    if fault_hook is not None:
                        fault_hook("before_ack")
                    with _managed_event_store(event_store, taxonomy=tax, read_only=False) as e_rw:
                        eff_ack_utc = clean_ack_utc if clean_ack_utc is not None else normalize_utc_key(e_rw.clock())
                        if eff_ack_utc <= cutoff_utc:
                            raise Invalid("ack_timestamp_must_be_strictly_after_frozen_as_of_utc")
                        e_rw.record_reminder_acks(
                            items=pending_acks,
                            broadcast_date=td,
                            run_id=run_id,
                            acked_at_utc=eff_ack_utc,
                            record_kind="formal",
                        )
                        acks_persisted = int(
                            e_rw.db.execute(
                                "SELECT COUNT(*) FROM v3_event_reminder_acks WHERE run_id = ? AND record_kind = 'formal'",
                                (run_id,),
                            ).fetchone()[0]
                        )
                committed = {
                    **existing,
                    "status": "COMMITTED",
                    "pending_ack_items": [],
                    "reminder_acks_written": acks_persisted,
                    "committed_at_utc": stamp(utc_now()),
                }
                _atomic_write_manifest_json(manifest_path, committed)
                return {**committed, "resumed_from_pending_ack": True}
            raise Invalid(f"unexpected_manifest_status:{existing.get('status')}")

        # Fresh publication (or recovery after crash before manifest write): NEVER overwrite differing immutable files
        actual_brief_sha = _stage_immutable_bytes_or_verify_identical(brief_path, brief_bytes, "brief")
        actual_eval_sha = _stage_immutable_bytes_or_verify_identical(eval_path, eval_bytes, "eval")
        if fault_hook is not None:
            fault_hook("after_stage_files")

        staged_manifest = {
            "schema_version": V3_BRIEF_SCHEMA_VERSION,
            "status": "PENDING_ACK" if ack_items else "STAGED",
            "run_id": run_id,
            "record_kind": rk,
            "trade_date": td,
            "as_of_utc": cutoff_utc,
            "content_fingerprint": str(review_report["content_fingerprint"]),
            "publication_fingerprint": pub_input_fp,
            "run_dir": str(run_dir),
            "brief_path": str(brief_path),
            "brief_sha256": actual_brief_sha,
            "eval_path": str(eval_path),
            "eval_sha256": actual_eval_sha,
            "block3_omitted": rendered["block3_omitted"],
            "rendered_upcoming_event_ids": [str(u["event_id"]) for u in rendered["rendered_upcoming_items"]],
            "pending_ack_items": ack_items,
            "reminder_acks_written": 0,
            "staged_at_utc": stamp(utc_now()),
            "committed_at_utc": None,
        }
        _atomic_write_manifest_json(manifest_path, staged_manifest)

        if fault_hook is not None:
            fault_hook("before_ack")

        acks_persisted = 0
        if ack_items and rk == "formal":
            with _managed_event_store(event_store, taxonomy=tax, read_only=False) as e_rw:
                eff_ack_utc = clean_ack_utc if clean_ack_utc is not None else normalize_utc_key(e_rw.clock())
                if eff_ack_utc <= cutoff_utc:
                    raise Invalid("ack_timestamp_must_be_strictly_after_frozen_as_of_utc")
                e_rw.record_reminder_acks(
                    items=ack_items,
                    broadcast_date=td,
                    run_id=run_id,
                    acked_at_utc=eff_ack_utc,
                    record_kind="formal",
                )
                acks_persisted = int(
                    e_rw.db.execute(
                        "SELECT COUNT(*) FROM v3_event_reminder_acks WHERE run_id = ? AND record_kind = 'formal'",
                        (run_id,),
                    ).fetchone()[0]
                )

        if fault_hook is not None:
            fault_hook("after_ack_before_commit")

        committed_manifest = {
            **staged_manifest,
            "status": "COMMITTED",
            "pending_ack_items": [],
            "reminder_acks_written": acks_persisted,
            "committed_at_utc": stamp(utc_now()),
        }
        _atomic_write_manifest_json(manifest_path, committed_manifest)
        return committed_manifest


def _validate_existing_external_dir(path_arg: str | Path) -> Path:
    path = Path(path_arg)
    if not path.is_absolute():
        raise Invalid("absolute_external_output_dir_required")
    for part in (path, *path.parents):
        if part.is_symlink() or part.is_junction():
            raise Invalid("linked_output_dir_forbidden")
    resolved = path.resolve()
    if resolved == CHECKOUT or CHECKOUT in resolved.parents:
        raise Invalid("v3_brief_artifacts_must_be_outside_checkout")
    if any((parent / ".git").exists() for parent in resolved.parents):
        raise Invalid("v3_brief_artifacts_must_be_outside_git_checkout")
    if not path.is_dir():
        raise Invalid(f"external_dir_not_found:{path}")
    return resolved


def finalize_staged_v3_brief(
    run_dir: str | Path,
    *,
    event_store: str | Path | V3EventStore,
    acked_at_utc: str | None = None,
    v2_taxonomy: V2Taxonomy | None = None,
) -> dict[str, Any]:
    """Finalize a PENDING_ACK or STAGED brief directory to COMMITTED without re-running LLMs or mutating files."""
    rdir = _validate_existing_external_dir(run_dir)
    manifest_path = rdir / "publish_manifest.json"
    if not manifest_path.is_file():
        raise Invalid(f"v3_publish_manifest_not_found:{rdir}")
    lock_path = rdir / ".publish.lock"
    tax = v2_taxonomy if v2_taxonomy is not None else load_v2_taxonomy()
    clean_ack_utc = normalize_utc_key(acked_at_utc) if acked_at_utc is not None else None

    with advisory_file_lock(lock_path):
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        status = str(manifest.get("status") or "")
        if status == "COMMITTED":
            return verify_committed_v3_brief(rdir)
        if status not in ("PENDING_ACK", "STAGED"):
            raise Invalid(f"unexpected_manifest_status:{status}")

        brief_path = external_path(manifest["brief_path"])
        eval_path = external_path(manifest["eval_path"])
        _read_and_verify_existing_file(brief_path, str(manifest["brief_sha256"]), "brief")
        _read_and_verify_existing_file(eval_path, str(manifest["eval_sha256"]), "eval")
        eval_obj = json.loads(eval_path.read_text(encoding="utf-8"))

        for key in ("run_id", "record_kind", "trade_date", "as_of_utc", "brief_sha256"):
            if str(manifest.get(key)) != str(eval_obj.get(key)):
                raise Invalid(f"staged_manifest_eval_identity_mismatch:{key}")
        cutoff_utc = normalize_utc_key(str(eval_obj["as_of_utc"]))
        expected_pub_fp = digest(
            canonical(
                {
                    "run_id": str(eval_obj["run_id"]),
                    "record_kind": str(eval_obj["record_kind"]),
                    "trade_date": str(eval_obj["trade_date"]),
                    "as_of_utc": cutoff_utc,
                    "brief_sha256": str(manifest["brief_sha256"]),
                    "eval_sha256": str(manifest["eval_sha256"]),
                }
            )
        )
        if str(manifest.get("publication_fingerprint")) != expected_pub_fp:
            raise Invalid("staged_manifest_publication_fingerprint_mismatch")

        rk = str(eval_obj["record_kind"])
        td = str(eval_obj["trade_date"])
        run_id = str(eval_obj["run_id"])
        pending_acks = list(manifest.get("pending_ack_items") or ())
        expected_upcoming_ids = [str(x) for x in (eval_obj.get("rendered_upcoming_event_ids") or ())]
        if rk == "formal":
            if [str(it.get("event_id")) for it in pending_acks] != expected_upcoming_ids:
                raise Invalid("staged_pending_ack_items_mismatch_with_eval")
        elif pending_acks:
            raise Invalid("non_formal_staged_manifest_has_pending_acks")

        acks_persisted = 0
        if pending_acks and rk == "formal":
            with _managed_event_store(event_store, taxonomy=tax, read_only=False) as e_rw:
                # Verify every pending ACK revision matches the exact PIT revision at brief cutoff_utc
                pit_events = e_rw.load_events_as_of(as_of_utc=cutoff_utc, record_kind="formal")
                pit_rev_by_id = {str(ev["event_id"]): int(ev["revision"]) for ev in pit_events}
                for it in pending_acks:
                    eid = str(it.get("event_id") or "")
                    rev = it.get("revision")
                    if eid not in pit_rev_by_id or type(rev) is not int or rev != pit_rev_by_id[eid]:
                        raise Invalid(f"staged_pending_ack_revision_mismatch:{eid}:{rev!r}")

                already_acked = {
                    (str(r[0]), int(r[1]))
                    for r in e_rw.db.execute(
                        "SELECT event_id, revision FROM v3_event_reminder_acks WHERE run_id = ? AND record_kind = 'formal'",
                        (run_id,),
                    ).fetchall()
                }
                remaining_acks = [
                    it
                    for it in pending_acks
                    if (str(it["event_id"]), int(it["revision"])) not in already_acked
                ]
                if remaining_acks:
                    eff_ack_utc = clean_ack_utc if clean_ack_utc is not None else normalize_utc_key(e_rw.clock())
                    if eff_ack_utc <= cutoff_utc:
                        raise Invalid("ack_timestamp_must_be_strictly_after_frozen_as_of_utc")
                    e_rw.record_reminder_acks(
                        items=remaining_acks,
                        broadcast_date=td,
                        run_id=run_id,
                        acked_at_utc=eff_ack_utc,
                        record_kind="formal",
                    )
                acks_persisted = int(
                    e_rw.db.execute(
                        "SELECT COUNT(*) FROM v3_event_reminder_acks WHERE run_id = ? AND record_kind = 'formal'",
                        (run_id,),
                    ).fetchone()[0]
                )

        committed = {
            **manifest,
            "status": "COMMITTED",
            "pending_ack_items": [],
            "reminder_acks_written": acks_persisted,
            "committed_at_utc": stamp(utc_now()),
        }
        _atomic_write_manifest_json(manifest_path, committed)
    return verify_committed_v3_brief(rdir)


def verify_committed_v3_brief(run_dir: str | Path) -> dict[str, Any]:
    """Read-only integrity verification of a COMMITTED V3 brief run directory (cross-checking manifest vs eval)."""
    rdir = _validate_existing_external_dir(run_dir)
    manifest_path = rdir / "publish_manifest.json"
    if not manifest_path.is_file():
        raise Invalid(f"v3_publish_manifest_not_found:{rdir}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if manifest.get("status") != "COMMITTED":
        raise Invalid(f"v3_brief_not_committed:{manifest.get('status')}")
    brief_path = external_path(manifest["brief_path"])
    eval_path = external_path(manifest["eval_path"])
    _read_and_verify_existing_file(brief_path, str(manifest["brief_sha256"]), "brief")
    _read_and_verify_existing_file(eval_path, str(manifest["eval_sha256"]), "eval")

    # Cross-verify manifest identity fields against the signed brief.eval.json & recompute publication_fingerprint
    eval_obj = json.loads(eval_path.read_text(encoding="utf-8"))
    for key in ("run_id", "record_kind", "trade_date", "as_of_utc", "brief_sha256"):
        if str(manifest.get(key)) != str(eval_obj.get(key)):
            raise Invalid(f"manifest_eval_identity_mismatch:{key}")
    expected_pub_fp = digest(
        canonical(
            {
                "run_id": str(eval_obj["run_id"]),
                "record_kind": str(eval_obj["record_kind"]),
                "trade_date": str(eval_obj["trade_date"]),
                "as_of_utc": normalize_utc_key(str(eval_obj["as_of_utc"])),
                "brief_sha256": str(manifest["brief_sha256"]),
                "eval_sha256": str(manifest["eval_sha256"]),
            }
        )
    )
    if str(manifest.get("publication_fingerprint")) != expected_pub_fp:
        raise Invalid("manifest_publication_fingerprint_mismatch")
    return {
        "verified": True,
        "manifest": manifest,
        "brief_path": str(brief_path),
        "eval_path": str(eval_path),
    }


__all__ = [
    "UPCOMING_ZH_TRANSLATION_VERSION",
    "V3_BRIEF_SCHEMA_VERSION",
    "fallback_chinese_upcoming_title",
    "finalize_staged_v3_brief",
    "load_zh_translation_cache",
    "needs_chinese_translation",
    "publish_v3_brief",
    "render_v3_brief",
    "resolve_v3_brief_run_dir",
    "translate_official_title_deterministic",
    "update_zh_translation_cache",
    "validate_translated_upcoming_title",
    "verify_committed_v3_brief",
    "zh_translation_cache_key",
]
