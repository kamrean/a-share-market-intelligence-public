"""V3 Stage 4 F24 deterministic Observe-Only sector leader watchlist filter."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from pathlib import Path
import re
from typing import Any, Mapping, Sequence
import unicodedata

from .models import Invalid, text
from .v2_contracts import V2Taxonomy, load_v2_taxonomy
from .v2_market_ingest import decimal_to_str
from .v3_calendar import TradingCalendar, load_v3_calendar, prev_trading_day, trading_days_window_ending
from .v3_contracts import V3ExtensionContract, load_v3_extension_contract
from .v3_formulas import (
    _SnapshotWindowReader,
    _constituent_daily_return_ratio,
    _dedup_refs,
    _fmt_frac,
    _managed_market_ro,
    _opt_dec,
    _pos_dec,
    _sector_row_from_snap,
)
from .v3_market_store import ALLOWED_RECORD_KINDS, V3MarketStore
from .v3_transport import normalize_utc_key

_BENCHMARK_FULL_CODES = frozenset({"000001.SH", "399001.SZ", "399006.SZ"})
_BENCHMARK_ONLY_PREFIXES = frozenset({"399001", "399006"})
_ASHARE_STOCK_CODE_RE = re.compile(
    r"^((?:00[0123]\d{3}|30[012]\d{3}|60[0135]\d{3}|68[89]\d{3}|8[378]\d{4}|43\d{4}|920\d{3}))(?:\.(SH|SZ|BJ))?$",
    re.IGNORECASE,
)

_ALLOWED_ITEM_KEYS = frozenset(
    {
        "ts_code",
        "stock_code_6",
        "stock_name",
        "sector_code",
        "latest_close",
        "daily_pct_change",
        "stock_ret_5d",
        "stock_rs_5d",
        "avg_turnover_5d_cny",
        "float_mv_cny",
        "objective_note",
    }
)
_ALLOWED_BLOCK_KEYS = frozenset(
    {
        "block",
        "sector_code",
        "sector_name_zh",
        "top3_rank",
        "sector_level",
        "sector_side",
        "mode",
        "items",
    }
)

_FORBIDDEN_WATCHLIST_TEXT_RULES: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "individual_stock_rating_forbidden",
        re.compile(r"\bL[1-5]\b|评级|个股评级|强烈推荐|谨慎推荐|建议关注并买入", re.IGNORECASE),
    ),
    (
        "trade_instruction_or_target_forbidden",
        re.compile(
            r"(?:"
            r"买入|卖出|建议买|建议卖|逢低买|抄底|追高|减持|增持|建仓|清仓|满仓|半仓|重仓|仓位|"
            r"目标价|止损|止盈|买卖点|挂单|下单|委托|"
            r"\b(?:buy|sell|short|target_price|stop_loss|take_profit|allocation|position_size|order)\b|"
            r"\b(?:target\s+price|price\s+target|stop\s+loss|take\s+profit|position\s+size|entry\s+price|sell\s+target|(?:strong\s+)?(?:buy|sell)\s+(?:rating|signal|call|target))\b"
            r")",
            re.IGNORECASE,
        ),
    ),
    (
        "source_or_credential_leak",
        re.compile(
            r"https?://|file://|[a-z]:[\\/]|~/|"
            r"\b(?:TUSHARE_TOKEN|DEEPSEEK_API_KEY|DATA369_API_KEY|sk-[A-Za-z0-9]{10,})\b|"
            r"(?:^|[^A-Za-z0-9_.-])(?:[a-z0-9-]{2,}\.)+(?:com|cn|net|org|io|gov|edu|cc|co|hk|uk)(?:\.[a-z]{2,})?(?:/[^\s]*)?",
            re.IGNORECASE,
        ),
    ),
    (
        "embedded_stock_code_forbidden_in_text",
        re.compile(r"(?<![\d.])\d{6}(?!\d)"),
    ),
)


@dataclass(frozen=True)
class WatchlistCandidate:
    """Validated Observe-Only constituent leader entry preserving leading-zero 6-digit code."""

    ts_code: str
    stock_code_6: str
    stock_name: str
    sector_code: str
    latest_close: str
    daily_pct_change: str
    stock_ret_5d: str
    stock_rs_5d: str
    avg_turnover_5d_cny: str
    float_mv_cny: str
    objective_note: str

    def to_dict(self) -> dict[str, str]:
        return {
            "ts_code": self.ts_code,
            "stock_code_6": self.stock_code_6,
            "stock_name": self.stock_name,
            "sector_code": self.sector_code,
            "latest_close": self.latest_close,
            "daily_pct_change": self.daily_pct_change,
            "stock_ret_5d": self.stock_ret_5d,
            "stock_rs_5d": self.stock_rs_5d,
            "avg_turnover_5d_cny": self.avg_turnover_5d_cny,
            "float_mv_cny": self.float_mv_cny,
            "objective_note": self.objective_note,
        }


def _normalize_stock_code(raw_code: Any) -> tuple[str, str]:
    cleaned = text(raw_code, "ts_code", 24).strip().upper()
    if cleaned in _BENCHMARK_FULL_CODES:
        raise Invalid(f"benchmark_code_forbidden_in_watchlist:{cleaned}")
    m = _ASHARE_STOCK_CODE_RE.fullmatch(cleaned)
    if not m:
        raise Invalid(f"invalid_ashare_stock_code:{cleaned!r}")
    code6 = m.group(1)
    suffix = m.group(2)
    if suffix is None and code6 in _BENCHMARK_ONLY_PREFIXES:
        raise Invalid(f"benchmark_prefix_forbidden_in_watchlist:{cleaned}")
    canonical_ts = f"{code6}.{suffix}" if suffix else code6
    return canonical_ts, code6


def _validate_watchlist_contract(v3_con: V3ExtensionContract) -> tuple[int, int, str, str]:
    wl = v3_con.watchlist
    if (
        not v3_con.capabilities.get("constituent_watchlist_observe_only_allowed")
        or v3_con.capabilities.get("constituent_individual_signals_allowed")
        or str(wl.get("mode")) != "observe_only"
        or wl.get("allow_llm_stock_invention") is not False
        or wl.get("exclude_st_and_suspended") is not True
        or wl.get("exclude_low_liquidity") is not True
        or wl.get("forbid_stock_price_targets_and_sizing") is not True
    ):
        raise Invalid("watchlist_contract_violation")
    max_s = int(wl["max_stocks_per_sector"])
    min_s = int(wl["min_stocks_per_sector"])
    block_name = str(wl["allowed_stock_code_block"])
    spec24 = next((f for f in v3_con.formula_definitions if f.id == 24), None)
    if spec24 is None or max_s != 3 or min_s < 1 or block_name != "block_5_top3_signals_watchlist":
        raise Invalid("watchlist_formula_pin_mismatch")
    return min_s, max_s, block_name, spec24.missing_reason_code


def _sector_5d_return_ratio(
    *,
    sector_code: str,
    window_5: tuple[str, ...],
    prev_day_before_w5: str | None,
    reader: _SnapshotWindowReader,
) -> tuple[Fraction | None, list[dict[str, Any]]]:
    refs: list[dict[str, Any]] = []
    daily_factors: list[Fraction] = []
    d0_snap = reader.get(prev_day_before_w5) if prev_day_before_w5 else None
    d0_row = _sector_row_from_snap(d0_snap, sector_code)
    d0_close = _pos_dec(d0_row.get("close")) if (d0_row and d0_row.get("is_valid_for_coverage")) else None
    d0_refs = (
        reader.contributing_close_refs(prev_day_before_w5, sector_code=sector_code)
        if (prev_day_before_w5 and d0_close is not None)
        else []
    )

    closes_w5: list[Decimal] = []
    used_d0_ref = False
    for idx, d in enumerate(window_5):
        snap = reader.get(d)
        row = _sector_row_from_snap(snap, sector_code)
        if snap is None or row is None or not row.get("is_valid_for_coverage"):
            return None, refs
        refs.extend(reader.contributing_close_refs(d, sector_code=sector_code))
        c_val = _pos_dec(row.get("close"))
        if c_val is None:
            return None, refs
        closes_w5.append(c_val)
        prev_c = _pos_dec(row.get("prev_close"))
        if idx == 0 and prev_c is None and d0_close is not None:
            prev_c = d0_close
            used_d0_ref = True
        elif idx > 0 and prev_c is None:
            prev_c = closes_w5[idx - 1]
        if prev_c is not None:
            daily_factors.append(Fraction(c_val) / Fraction(prev_c))
        else:
            pct = _opt_dec(row.get("pct_change"))
            if pct is None:
                return None, refs
            daily_factors.append(Fraction(1) + Fraction(pct) / 100)

    if d0_close is not None:
        refs.extend(d0_refs)
        return Fraction(closes_w5[-1]) / Fraction(d0_close) - 1, refs
    if used_d0_ref:
        refs.extend(d0_refs)
    prod = Fraction(1)
    for f in daily_factors:
        prod *= f
    return prod - 1, refs


def _check_safe_text(val: Any, field: str) -> None:
    cleaned = text(val, field, 160)
    norm = unicodedata.normalize("NFKC", cleaned)
    for err_code, pat in _FORBIDDEN_WATCHLIST_TEXT_RULES:
        if pat.search(norm):
            raise Invalid(f"watchlist_observe_only_violation:{field}:{err_code}")


def _require_decimal_str(val: Any, field: str, *, positive: bool = False) -> Decimal:
    if type(val) is not str or not val or len(val) > 40 or not val.isascii() or val.strip() != val:
        raise Invalid(f"watchlist_invalid_decimal_field:{field}")
    try:
        dec = Decimal(val)
    except (InvalidOperation, ValueError) as exc:
        raise Invalid(f"watchlist_invalid_decimal_field:{field}") from exc
    if not dec.is_finite():
        raise Invalid(f"watchlist_nonfinite_decimal_field:{field}")
    if positive and dec <= 0:
        raise Invalid(f"watchlist_nonpositive_decimal_field:{field}")
    return dec


def validate_watchlist_observe_only(
    payload: Mapping[str, Any],
    *,
    v3_contract: V3ExtensionContract | None = None,
) -> None:
    """Strictly verify structured F24 watchlist output conforms to Observe-Only & Block 5 red lines."""
    v3_con = v3_contract if v3_contract is not None else load_v3_extension_contract()
    _, max_s, expected_block, _ = _validate_watchlist_contract(v3_con)

    rk_top = payload.get("record_kind")
    in_rk_top = payload.get("input_record_kind")
    rep_top = payload.get("replay_tag")
    if rk_top is not None and rk_top not in ALLOWED_RECORD_KINDS:
        raise Invalid(f"watchlist_invalid_record_kind:{rk_top!r}")
    if in_rk_top is not None and in_rk_top not in ALLOWED_RECORD_KINDS:
        raise Invalid(f"watchlist_invalid_input_record_kind:{in_rk_top!r}")
    if rep_top is not None and rep_top not in ("point_in_time", "backfill_assisted_replay"):
        raise Invalid(f"watchlist_invalid_replay_tag:{rep_top!r}")
    if rk_top == "formal" and (rep_top == "backfill_assisted_replay" or in_rk_top == "replay"):
        raise Invalid("watchlist_formal_payload_cannot_declare_replay")

    blocks = payload.get("rendered_blocks")
    if not isinstance(blocks, Sequence) or isinstance(blocks, (str, bytes)):
        raise Invalid("watchlist_rendered_blocks_must_be_list")
    if len(blocks) > 3:
        raise Invalid(f"watchlist_exceeds_top3_sectors:{len(blocks)}")

    seen_sectors: set[str] = set()
    seen_ranks: set[int] = set()
    for blk in blocks:
        if not isinstance(blk, Mapping):
            raise Invalid("watchlist_block_must_be_mapping")
        extra_b = set(blk.keys()) - _ALLOWED_BLOCK_KEYS
        if extra_b:
            raise Invalid(f"watchlist_unknown_block_keys:{sorted(extra_b)}")
        if str(blk.get("block")) != expected_block:
            raise Invalid(f"watchlist_invalid_target_block:{blk.get('block')!r}")
        if str(blk.get("mode")) != "observe_only":
            raise Invalid(f"watchlist_mode_not_observe_only:{blk.get('mode')!r}")
        lvl = str(blk.get("sector_level"))
        side = str(blk.get("sector_side"))
        rank = blk.get("top3_rank")
        expected_side = "buy" if lvl in ("L1", "L2") else ("sell" if lvl in ("L4", "L5") else "")
        if (
            lvl not in ("L1", "L2", "L4", "L5")
            or side != expected_side
            or type(rank) is not int
            or rank not in (1, 2, 3)
            or rank in seen_ranks
        ):
            raise Invalid(f"watchlist_non_directional_or_non_top3_sector:{lvl}:{side}:{rank}")
        seen_ranks.add(rank)
        sc = str(blk.get("sector_code") or "")
        if not sc or sc in seen_sectors:
            raise Invalid(f"watchlist_invalid_or_dup_sector:{sc}")
        seen_sectors.add(sc)
        _check_safe_text(blk.get("sector_name_zh"), "sector_name_zh")

        items = blk.get("items")
        if not isinstance(items, Sequence) or isinstance(items, (str, bytes)) or not (1 <= len(items) <= max_s):
            raise Invalid(f"watchlist_invalid_items_count:{sc}")
        seen_code6s: set[str] = set()
        for it in items:
            if not isinstance(it, Mapping):
                raise Invalid("watchlist_item_must_be_mapping")
            extra_i = set(it.keys()) - _ALLOWED_ITEM_KEYS
            missing_i = _ALLOWED_ITEM_KEYS - set(it.keys())
            if extra_i or missing_i:
                raise Invalid(f"watchlist_item_schema_violation:extra={sorted(extra_i)},missing={sorted(missing_i)}")
            if str(it["sector_code"]) != sc:
                raise Invalid(f"watchlist_item_sector_mismatch:{it['sector_code']}!={sc}")
            canon_ts, code6 = _normalize_stock_code(it["ts_code"])
            if str(it["stock_code_6"]) != code6 or code6 in seen_code6s:
                raise Invalid(f"watchlist_item_code_invalid_or_dup:{it['ts_code']}")
            seen_code6s.add(code6)
            _require_decimal_str(it["latest_close"], "latest_close", positive=True)
            _require_decimal_str(it["avg_turnover_5d_cny"], "avg_turnover_5d_cny", positive=True)
            _require_decimal_str(it["float_mv_cny"], "float_mv_cny", positive=True)
            _require_decimal_str(it["daily_pct_change"], "daily_pct_change", positive=False)
            _require_decimal_str(it["stock_ret_5d"], "stock_ret_5d", positive=False)
            _require_decimal_str(it["stock_rs_5d"], "stock_rs_5d", positive=False)
            _check_safe_text(it["stock_name"], "stock_name")
            _check_safe_text(it["objective_note"], "objective_note")


def select_observe_watchlist(
    *,
    sector_rows: Sequence[Mapping[str, Any]],
    trade_date: str,
    as_of_utc: str,
    market_store: str | Path | V3MarketStore,
    min_avg_daily_turnover_cny: Decimal | int | str | None = None,
    record_kind: str = "formal",
    input_record_kind: str = "formal",
    allow_backfill_replay: bool = False,
    calendar: TradingCalendar | None = None,
    v2_taxonomy: V2Taxonomy | None = None,
    v3_contract: V3ExtensionContract | None = None,
) -> dict[str, Any]:
    """Deterministically screen 1-3 Observe-Only constituent leaders for approved Top 3 sectors."""
    if type(allow_backfill_replay) is not bool:
        raise Invalid("allow_backfill_replay_must_be_bool")
    if record_kind not in ALLOWED_RECORD_KINDS or input_record_kind not in ALLOWED_RECORD_KINDS:
        raise Invalid(f"invalid_record_kind:{record_kind!r}:{input_record_kind!r}")
    if input_record_kind == "replay" and record_kind == "formal":
        raise Invalid("replay_input_cannot_enter_formal_watchlist")
    if allow_backfill_replay and record_kind != "replay":
        raise Invalid(f"backfill_replay_requires_replay_record_kind:{record_kind}")
    cutoff_utc = normalize_utc_key(as_of_utc)
    tax = v2_taxonomy if v2_taxonomy is not None else load_v2_taxonomy()
    v3_con = v3_contract if v3_contract is not None else load_v3_extension_contract(v2_taxonomy=tax)
    cal = calendar if calendar is not None else load_v3_calendar()
    min_s, max_s, block_name, missing_reason = _validate_watchlist_contract(v3_con)

    # Caller MUST provide explicit positive liquidity floor; if None, safely omit Block 5 watchlist
    min_turnover_dec: Decimal | None = None
    if min_avg_daily_turnover_cny is not None:
        if isinstance(min_avg_daily_turnover_cny, (bool, float)):
            raise Invalid(f"invalid_min_avg_daily_turnover_cny:{min_avg_daily_turnover_cny!r}")
        min_turnover_dec = _pos_dec(min_avg_daily_turnover_cny)
        if min_turnover_dec is None:
            raise Invalid(f"nonpositive_min_avg_daily_turnover_cny:{min_avg_daily_turnover_cny!r}")

    # Extract & strictly validate approved Top 3 directional sectors
    sector_names = {s.sector_code: s.name_zh for s in tax.sectors}
    top3_rows: list[dict[str, Any]] = []
    for row in sector_rows:
        raw_in_top3 = row.get("in_top3")
        if raw_in_top3 is not True:
            if raw_in_top3 is not None and type(raw_in_top3) is not bool:
                raise Invalid(f"watchlist_invalid_in_top3_type:{raw_in_top3!r}")
            continue
        sc = str(row.get("sector_code") or "")
        lvl = str(row.get("final_level") or "")
        side = str(row.get("directional_side") or "")
        rank = row.get("top3_rank")
        expected_side = "buy" if lvl in ("L1", "L2") else ("sell" if lvl in ("L4", "L5") else "")
        if (
            sc not in sector_names
            or lvl not in ("L1", "L2", "L4", "L5")
            or side != expected_side
            or type(rank) is not int
            or rank not in (1, 2, 3)
        ):
            raise Invalid(f"watchlist_forbidden_non_directional_top3:{sc}:{lvl}:{side}:{rank}")
        top3_rows.append(
            {
                "sector_code": sc,
                "sector_name_zh": str(row.get("name_zh") or sector_names[sc]),
                "final_level": lvl,
                "directional_side": side,
                "top3_rank": rank,
            }
        )
    top3_rows.sort(key=lambda r: r["top3_rank"])
    if (
        len(top3_rows) > 3
        or len({r["sector_code"] for r in top3_rows}) != len(top3_rows)
        or len({r["top3_rank"] for r in top3_rows}) != len(top3_rows)
    ):
        raise Invalid("watchlist_invalid_top3_selection")

    if not top3_rows:
        out_empty = {
            "schema_version": 1,
            "formula_id": 24,
            "record_kind": record_kind,
            "input_record_kind": input_record_kind,
            "replay_tag": "backfill_assisted_replay" if allow_backfill_replay else "point_in_time",
            "mode": "observe_only",
            "target_block": block_name,
            "status": "not_applicable",
            "reason_code": "no_directional_top3",
            "min_avg_daily_turnover_cny": decimal_to_str(min_turnover_dec) if min_turnover_dec is not None else None,
            "rendered_blocks": [],
            "sector_results": {},
        }
        validate_watchlist_observe_only(out_empty, v3_contract=v3_con)
        return out_empty

    if min_turnover_dec is None:
        sec_diag = {
            r["sector_code"]: {
                "status": "missing",
                "reason_code": missing_reason,
                "detail_reason": "missing_liquidity_threshold",
                "items": [],
            }
            for r in top3_rows
        }
        out_no_thr = {
            "schema_version": 1,
            "formula_id": 24,
            "record_kind": record_kind,
            "input_record_kind": input_record_kind,
            "replay_tag": "backfill_assisted_replay" if allow_backfill_replay else "point_in_time",
            "mode": "observe_only",
            "target_block": block_name,
            "status": "missing",
            "reason_code": missing_reason,
            "min_avg_daily_turnover_cny": None,
            "rendered_blocks": [],
            "sector_results": sec_diag,
        }
        validate_watchlist_observe_only(out_no_thr, v3_contract=v3_con)
        return out_no_thr

    try:
        window_5 = trading_days_window_ending(cal, trade_date, 5)
    except Invalid:
        sec_diag = {
            r["sector_code"]: {
                "status": "missing",
                "reason_code": missing_reason,
                "detail_reason": "calendar_below_5_trading_days",
                "items": [],
            }
            for r in top3_rows
        }
        out_cal = {
            "schema_version": 1,
            "formula_id": 24,
            "record_kind": record_kind,
            "input_record_kind": input_record_kind,
            "replay_tag": "backfill_assisted_replay" if allow_backfill_replay else "point_in_time",
            "mode": "observe_only",
            "target_block": block_name,
            "status": "missing",
            "reason_code": missing_reason,
            "min_avg_daily_turnover_cny": decimal_to_str(min_turnover_dec),
            "rendered_blocks": [],
            "sector_results": sec_diag,
        }
        validate_watchlist_observe_only(out_cal, v3_contract=v3_con)
        return out_cal

    try:
        prev_d0: str | None = prev_trading_day(cal, window_5[0])
    except Invalid:
        prev_d0 = None

    min_turnover_frac = Fraction(min_turnover_dec)
    rendered_blocks: list[dict[str, Any]] = []
    sector_results: dict[str, dict[str, Any]] = {}

    with _managed_market_ro(market_store, taxonomy=tax, contract=v3_con) as (m_store, _):
        reader = _SnapshotWindowReader(
            m_store=m_store,
            cutoff_utc=cutoff_utc,
            record_kind=input_record_kind,
            allow_backfill_replay=allow_backfill_replay,
        )

        # Index constituent rows per (trade_date, sector_code, code6) across 5 window days to catch aliases
        const_by_day_sec: dict[tuple[str, str], dict[str, list[tuple[str, Mapping[str, Any]]]]] = {}
        const_refs_by_sec: dict[str, list[dict[str, Any]]] = {r["sector_code"]: [] for r in top3_rows}
        d0_const_by_sec: dict[str, dict[str, Decimal]] = {r["sector_code"]: {} for r in top3_rows}
        d0_const_aliases: dict[str, set[str]] = {r["sector_code"]: set() for r in top3_rows}
        d0_const_conflicted: dict[str, set[str]] = {r["sector_code"]: set() for r in top3_rows}
        d0_const_ref: dict[str, Any] | None = None

        if prev_d0 is not None:
            s0 = reader.get(prev_d0)
            if s0 is not None:
                if "constituents" in (s0.get("domains") or {}):
                    d0_const_ref = {
                        "trade_date": prev_d0,
                        "domain": "constituents",
                        "batch_id": s0["domains"]["constituents"].get("batch_id"),
                        "origin_kind": s0["domains"]["constituents"].get("origin_kind"),
                        "source_id": s0["domains"]["constituents"].get("source_id"),
                        "received_at_utc": s0["domains"]["constituents"].get("received_at_utc"),
                    }
                for row in s0.get("constituents", ()):
                    sc = str(row.get("sector_code"))
                    if sc not in d0_const_by_sec:
                        continue
                    c_close = _pos_dec(row.get("close"))
                    if c_close is not None:
                        try:
                            _, code6 = _normalize_stock_code(row.get("ts_code"))
                        except Invalid:
                            continue
                        if code6 in d0_const_aliases[sc] and d0_const_by_sec[sc].get(code6) != c_close:
                            d0_const_conflicted[sc].add(code6)
                        d0_const_aliases[sc].add(code6)
                        d0_const_by_sec[sc][code6] = c_close

        for d in window_5:
            snap = reader.get(d)
            if snap is None:
                continue
            has_const = "constituents" in (snap.get("domains") or {})
            ref_d = (
                {
                    "trade_date": d,
                    "domain": "constituents",
                    "batch_id": snap["domains"]["constituents"].get("batch_id"),
                    "origin_kind": snap["domains"]["constituents"].get("origin_kind"),
                    "source_id": snap["domains"]["constituents"].get("source_id"),
                    "received_at_utc": snap["domains"]["constituents"].get("received_at_utc"),
                }
                if has_const
                else None
            )
            for r_top in top3_rows:
                sc_t = r_top["sector_code"]
                const_by_day_sec[(d, sc_t)] = {}
                if ref_d is not None:
                    const_refs_by_sec[sc_t].append(ref_d)
            for c in snap.get("constituents", ()):
                sc = str(c.get("sector_code"))
                bucket = const_by_day_sec.get((d, sc))
                if bucket is None:
                    continue
                eff_from = str(c.get("effective_from") or "")
                eff_to = c.get("effective_to")
                if not (eff_from <= d and (eff_to is None or str(eff_to) >= d)):
                    continue
                try:
                    cts, code6 = _normalize_stock_code(c.get("ts_code"))
                except Invalid:
                    continue
                bucket.setdefault(code6, []).append((cts, c))

        for r_top in top3_rows:
            sc = r_top["sector_code"]
            sec_ret_5d, sec_refs = _sector_5d_return_ratio(
                sector_code=sc,
                window_5=window_5,
                prev_day_before_w5=prev_d0,
                reader=reader,
            )
            if sec_ret_5d is None or any((d, sc) not in const_by_day_sec or not const_by_day_sec[(d, sc)] for d in window_5):
                sector_results[sc] = {
                    "status": "missing",
                    "reason_code": missing_reason,
                    "detail_reason": "incomplete_5d_sector_or_constituents",
                    "items": [],
                    "input_refs": list(_dedup_refs(sec_refs + const_refs_by_sec[sc])),
                }
                continue

            common_code6s = sorted(set.intersection(*(set(const_by_day_sec[(d, sc)].keys()) for d in window_5)))
            ranked_candidates: list[tuple[tuple[Fraction, Fraction, Fraction, str, str], WatchlistCandidate]] = []
            used_d0_const = False

            for code6 in common_code6s:
                if code6 in d0_const_conflicted[sc]:
                    continue
                day_pairs = [const_by_day_sec[(d, sc)][code6] for d in window_5]
                # Exclude any code6 with duplicate aliases or inconsistent ticker forms within or across days
                if any(len(pairs) != 1 for pairs in day_pairs):
                    continue
                if len({pairs[0][0] for pairs in day_pairs}) != 1:
                    continue
                canon_ts = day_pairs[0][0][0]
                day_rows = [pairs[0][1] for pairs in day_pairs]

                # Require strict non-ST (int 0 only, reject -1 & 1 & None) and non-suspended all 5 days
                if any(
                    type(dr.get("is_st")) is not int
                    or dr.get("is_st") != 0
                    or type(dr.get("is_suspended")) is not int
                    or dr.get("is_suspended") != 0
                    for dr in day_rows
                ):
                    continue

                closes: list[Decimal] = []
                turnovers: list[Decimal] = []
                float_mvs: list[Decimal] = []
                ok_fields = True
                for dr in day_rows:
                    c_d = _pos_dec(dr.get("close"))
                    t_d = _pos_dec(dr.get("turnover_cny"))
                    mv_d = _pos_dec(dr.get("float_mv_cny"))
                    if c_d is None or t_d is None or mv_d is None:
                        ok_fields = False
                        break
                    closes.append(c_d)
                    turnovers.append(t_d)
                    float_mvs.append(mv_d)
                if not ok_fields:
                    continue

                avg_turnover = sum((Fraction(x) for x in turnovers), Fraction(0)) / 5
                if avg_turnover < min_turnover_frac:
                    continue

                # 5-day cumulative constituent return
                prev_close_d0 = _pos_dec(day_rows[0].get("prev_close"))
                if prev_close_d0 is not None:
                    stock_ret_5d = Fraction(closes[-1]) / Fraction(prev_close_d0) - 1
                else:
                    d0_c_close = d0_const_by_sec[sc].get(code6)
                    if d0_c_close is not None:
                        used_d0_const = True
                        stock_ret_5d = Fraction(closes[-1]) / Fraction(d0_c_close) - 1
                    else:
                        prod = Fraction(1)
                        ok_ret = True
                        for idx, dr in enumerate(day_rows):
                            prev_row = day_rows[idx - 1] if idx > 0 else None
                            dr_ret = _constituent_daily_return_ratio(dr, prev_row=prev_row)
                            if dr_ret is None:
                                ok_ret = False
                                break
                            prod *= Fraction(1) + dr_ret
                        if not ok_ret:
                            continue
                        stock_ret_5d = prod - 1

                last_daily_ret = _constituent_daily_return_ratio(
                    day_rows[-1],
                    prev_row=day_rows[-2],
                )
                if last_daily_ret is None:
                    continue

                rs_5d = stock_ret_5d - sec_ret_5d
                latest_mv_frac = Fraction(float_mvs[-1])
                sname = text(day_rows[-1].get("stock_name") or canon_ts, "stock_name", 64).strip()
                _check_safe_text(sname, "stock_name")
                avg_to_str = _fmt_frac(avg_turnover)
                rs_str = _fmt_frac(rs_5d)
                ret5_str = _fmt_frac(stock_ret_5d)
                pct1_str = _fmt_frac(last_daily_ret * 100)
                mv_str = decimal_to_str(float_mvs[-1]) or "0"
                close_str = decimal_to_str(closes[-1]) or "0"
                obj_note = f"5日超额{rs_str}；5日均额{avg_to_str}元；流通市值{mv_str}元（仅观察）"

                cand = WatchlistCandidate(
                    ts_code=canon_ts,
                    stock_code_6=code6,
                    stock_name=sname,
                    sector_code=sc,
                    latest_close=close_str,
                    daily_pct_change=pct1_str,
                    stock_ret_5d=ret5_str,
                    stock_rs_5d=rs_str,
                    avg_turnover_5d_cny=avg_to_str,
                    float_mv_cny=mv_str,
                    objective_note=obj_note,
                )
                sort_key = (-rs_5d, -avg_turnover, -latest_mv_frac, code6, canon_ts)
                ranked_candidates.append((sort_key, cand))

            if used_d0_const and d0_const_ref is not None:
                const_refs_by_sec[sc].append(d0_const_ref)

            ranked_candidates.sort(key=lambda item: item[0])
            chosen = [c.to_dict() for _, c in ranked_candidates[:max_s]]

            if len(chosen) < min_s:
                sector_results[sc] = {
                    "status": "missing",
                    "reason_code": missing_reason,
                    "detail_reason": "no_eligible_constituents",
                    "items": [],
                    "input_refs": list(_dedup_refs(sec_refs + const_refs_by_sec[sc])),
                }
                continue

            block_entry = {
                "block": block_name,
                "sector_code": sc,
                "sector_name_zh": r_top["sector_name_zh"],
                "top3_rank": r_top["top3_rank"],
                "sector_level": r_top["final_level"],
                "sector_side": r_top["directional_side"],
                "mode": "observe_only",
                "items": chosen,
            }
            rendered_blocks.append(block_entry)
            sector_results[sc] = {
                "status": "ok",
                "reason_code": None,
                "window_start": window_5[0],
                "window_end": window_5[-1],
                "items": chosen,
                "input_refs": list(_dedup_refs(sec_refs + const_refs_by_sec[sc])),
            }

        if reader.any_backfill_replay and record_kind == "formal":
            raise Invalid("backfill_replay_cannot_enter_formal_watchlist")
        effective_replay = allow_backfill_replay or reader.any_backfill_replay

    overall_status = "ok" if len(rendered_blocks) == len(top3_rows) else ("partial" if rendered_blocks else "missing")
    result = {
        "schema_version": 1,
        "formula_id": 24,
        "record_kind": record_kind,
        "input_record_kind": input_record_kind,
        "replay_tag": "backfill_assisted_replay" if effective_replay else "point_in_time",
        "mode": "observe_only",
        "target_block": block_name,
        "status": overall_status,
        "reason_code": None if overall_status == "ok" else missing_reason,
        "min_avg_daily_turnover_cny": decimal_to_str(min_turnover_dec),
        "rendered_blocks": rendered_blocks,
        "sector_results": sector_results,
    }
    validate_watchlist_observe_only(result, v3_contract=v3_con)
    return result
