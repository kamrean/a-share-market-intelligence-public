"""Stage 5 unified same-batch projection, Role 3 minimal 5-block renderer, .eval skeleton, and CLI."""

from __future__ import annotations

import argparse
from decimal import Decimal, ROUND_HALF_UP
import hashlib
import json
from pathlib import Path
import sys
from typing import Any, Mapping, Sequence

from .models import Invalid, digest, instant, stamp, text
from .v2_adjudicator import adjudicate_stage3
from .v2_contracts import V2Contract, V2Taxonomy, load_v2_contract, load_v2_taxonomy
from .v2_event_store import TradingCalendar
from .v2_formulas import Stage3FormulaBundle, evaluate_all_formulas
from .v2_stage3_snapshot import (
    DEFAULT_LOOKBACK_DAYS,
    MacroSeriesInput,
    Stage3InputSnapshot,
    load_stage3_snapshot,
)

MAX_STAGE4_BYTES = 8 * 1024 * 1024
MAX_JSON_DEPTH = 32

ALLOWED_EXECUTION_MODES = frozenset(
    {
        "dual_llm_adjudicated",
        "local_observe_only",
        "budget_blocked_observe_only",
        "risk_absent_observe_only",
        "blocked_missing_key",
    }
)

LEVEL_LABELS_ZH: Mapping[str, str] = {
    "L1": "L1 强买入倾向",
    "L2": "L2 买入倾向",
    "L3": "L3 观察",
    "L4": "L4 卖出/回避倾向",
    "L5": "L5 强卖出/严格回避倾向",
}

F9_STATE_LABELS_ZH: Mapping[str, str] = {
    "volume_surge_rise": "放量上涨",
    "volume_shrink_rise": "缩量上涨",
    "volume_surge_stagnation": "放量滞涨",
    "volume_surge_drop": "放量下跌",
    "volume_shrink_pullback": "缩量回调",
    "normal_volume_rise": "平量上涨",
    "normal_volume_drop": "平量下跌",
    "volume_surge_flat": "放量平盘",
    "volume_shrink_flat": "缩量平盘",
    "normal_volume_flat": "平量窄幅",
    "unknown": "暂无可核验状态",
}

_LEVEL_SIDE_STRENGTH: Mapping[str, tuple[str, int]] = {
    "L1": ("buy", 2),
    "L2": ("buy", 1),
    "L3": ("observe", 0),
    "L4": ("sell", 1),
    "L5": ("sell", 2),
}

_IMPACT_RANK: Mapping[str, int] = {"high": 0, "medium": 1, "low": 2, "unknown": 3}

_ONE_YI = Decimal("100000000")
_HUNDRED = Decimal("100")


def _unique_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in pairs:
        if k in out:
            raise Invalid(f"duplicate_json_key:{k}")
        out[k] = v
    return out


def _reject_nonfinite(token: str) -> Any:
    raise Invalid(f"nonfinite_json_constant:{token}")


def _check_json_depth(raw: str) -> None:
    depth = 0
    quoted = False
    escaped = False
    for ch in raw:
        if quoted:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                quoted = False
        elif ch == '"':
            quoted = True
        elif ch in "[{":
            depth += 1
            if depth > MAX_JSON_DEPTH:
                raise Invalid("excessive_json_depth")
        elif ch in "]}":
            depth -= 1
            if depth < 0:
                raise Invalid("malformed_json_brackets")


def load_stage4_report(report_or_path: dict[str, Any] | str | Path) -> dict[str, Any]:
    """Load and validate bounded Stage 4 report JSON without modifying Stage 4 outputs."""
    if isinstance(report_or_path, dict):
        data = report_or_path
    else:
        target = Path(report_or_path)
        if not target.is_file():
            raise Invalid(f"stage4_report_not_found:{target}")
        if target.stat().st_size > MAX_STAGE4_BYTES:
            raise Invalid("stage4_report_too_large")
        try:
            raw = target.read_bytes().decode("utf-8")
        except (UnicodeDecodeError, OSError) as exc:
            raise Invalid(f"unreadable_stage4_report:{target}") from exc
        if raw.startswith("\ufeff"):
            raw = raw[1:]
        if not raw.strip():
            raise Invalid("empty_stage4_report")
        _check_json_depth(raw)
        try:
            data = json.loads(raw, object_pairs_hook=_unique_pairs, parse_constant=_reject_nonfinite)
        except Invalid:
            raise
        except ValueError as exc:
            raise Invalid("malformed_stage4_json") from exc

    if not isinstance(data, dict):
        raise Invalid("stage4_report_must_be_object")
    required = {
        "schema_version",
        "run_id",
        "trade_date",
        "as_of_utc",
        "taxonomy_version",
        "contract_version",
        "execution_mode",
        "transport_mode",
        "input_digest",
        "outbound_policy_digest",
        "frozen_projection_digest",
        "approved_cards",
        "approved_today_events",
        "upcoming_reminders_passthrough",
        "private_audit",
    }
    missing = sorted(required - set(data.keys()))
    if missing:
        raise Invalid(f"stage4_report_missing_keys:{','.join(missing)}")
    if data.get("schema_version") != 1:
        raise Invalid("unsupported_stage4_schema_version")
    mode = data.get("execution_mode")
    if mode not in ALLOWED_EXECUTION_MODES:
        raise Invalid(f"invalid_stage4_execution_mode:{mode}")
    audit = data.get("private_audit")
    if not isinstance(audit, dict) or not isinstance(audit.get("s3_sector_adjudications"), list):
        raise Invalid("stage4_private_audit_missing_s3_adjudications")
    if not isinstance(data.get("approved_cards"), list) or not isinstance(data.get("approved_today_events"), list):
        raise Invalid("stage4_report_lists_invalid")
    for ev in data["approved_today_events"]:
        if not isinstance(ev, dict) or not all(
            isinstance(ev.get(k), str) and ev.get(k).strip()
            for k in ("event_id", "headline", "impact_summary")
        ):
            raise Invalid("stage4_approved_today_event_malformed")
    for card in data["approved_cards"]:
        if not isinstance(card, dict) or not isinstance(card.get("sector_code"), str):
            raise Invalid("stage4_approved_card_malformed")
    return data


def _to_plain_json(val: Any) -> Any:
    if isinstance(val, Mapping):
        return {str(k): _to_plain_json(v) for k, v in val.items()}
    if isinstance(val, (list, tuple)):
        return [_to_plain_json(x) for x in val]
    if isinstance(val, Decimal):
        return str(val)
    return val


def _structural_sector_adjudications(adjs: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Strip mutable reminder-ACK state from sector_adjudications for batch equality checks."""
    cleaned: list[dict[str, Any]] = []
    for row in adjs:
        item = dict(row)
        ev_dim = dict(item.get("event_dimension") or {})
        ev_dim.pop("future_due_reminder_ids", None)
        item["event_dimension"] = ev_dim
        cleaned.append(item)
    return cleaned


def _compute_s5_input_fingerprint(
    snapshot: Stage3InputSnapshot,
    bundle: Stage3FormulaBundle,
    stage3_report: dict[str, Any],
) -> str:
    mkt_row = snapshot.market_by_date.get(snapshot.trade_date)
    bench_today = {}
    for sym, bars in sorted(snapshot.benchmarks_by_symbol.items()):
        bar = bars.get(snapshot.trade_date)
        if bar is not None:
            bench_today[sym] = {
                "close": str(bar.close),
                "pct_change": str(bar.pct_change),
                "batch_id": bar.batch_id,
                "source_id": bar.source_id,
            }
    panel_today = snapshot.sector_panels_by_date.get(snapshot.trade_date)
    panel_fp = None
    if panel_today is not None:
        panel_fp = {
            "batch_id": panel_today.batch_id,
            "coverage_ratio": str(panel_today.coverage_ratio),
            "sectors": {
                sc: {
                    "close": str(sr.close) if sr.close is not None else None,
                    "pct_change": str(sr.pct_change) if sr.pct_change is not None else None,
                    "turnover_cny": str(sr.turnover_cny) if sr.turnover_cny is not None else None,
                    "valid": sr.is_valid_for_coverage,
                }
                for sc, sr in sorted(panel_today.sectors.items())
            },
        }
    return digest(
        _to_plain_json(
            {
                "trade_date": snapshot.trade_date,
                "as_of_utc": snapshot.as_of_utc,
                "taxonomy_version": snapshot.taxonomy_version,
                "contract_version": snapshot.contract_version,
                "input_digest": stage3_report["input_digest"],
                "market_today": (
                    {
                        "total_turnover_cny": str(mkt_row.total_turnover_cny)
                        if mkt_row.total_turnover_cny is not None
                        else None,
                        "turnover_status": mkt_row.turnover_status,
                        "batch_id": mkt_row.batch_id,
                    }
                    if mkt_row is not None
                    else None
                ),
                "benchmarks_today": bench_today,
                "sector_panel_today": panel_fp,
                "market_formulas": stage3_report["market_formulas"],
                "benchmark_summaries": stage3_report["benchmark_summaries"],
                "structural_sector_adjudications": _structural_sector_adjudications(
                    stage3_report["sector_adjudications"]
                ),
                "event_ids_as_of": [e.event_id for e in snapshot.events_as_of],
            }
        )
    )


def _validate_cards_against_stage3(
    stage4_report: dict[str, Any],
    stage3_report: dict[str, Any],
    taxonomy: V2Taxonomy,
) -> None:
    mode = stage4_report["execution_mode"]
    cards = stage4_report["approved_cards"]
    if mode != "dual_llm_adjudicated" and cards:
        raise Invalid(f"stage5_invalid_cards_in_mode:{mode}")
    if len(cards) > 3:
        raise Invalid("stage5_too_many_approved_cards")

    s3_by_sector = {row["sector_code"]: row for row in stage3_report["sector_adjudications"]}
    seen_sectors: set[str] = set()
    for card in cards:
        sc = card.get("sector_code")
        if type(sc) is not str or sc not in s3_by_sector or sc in seen_sectors:
            raise Invalid(f"stage5_invalid_or_duplicate_card_sector:{sc}")
        seen_sectors.add(sc)
        final_level = card.get("final_level")
        if final_level not in _LEVEL_SIDE_STRENGTH:
            raise Invalid(f"stage5_invalid_card_level:{final_level}")
        s3_cap = s3_by_sector[sc]["max_allowed_level"]
        s3_side, s3_strength = _LEVEL_SIDE_STRENGTH[s3_cap]
        card_side, card_strength = _LEVEL_SIDE_STRENGTH[final_level]
        if s3_cap == "L3" and final_level != "L3":
            raise Invalid(f"stage5_card_escalated_past_l3_lock:{sc}:{final_level}")
        if s3_cap != "L3" and final_level != "L3":
            if card_side != s3_side or card_strength > s3_strength:
                raise Invalid(f"stage5_card_exceeds_s3_cap:{sc}:{final_level}>{s3_cap}")


def build_stage5_projection(
    *,
    stage4_report: dict[str, Any] | str | Path,
    market_db_path: str | Path,
    event_db_path: str | Path,
    calendar: TradingCalendar | str | Path,
    lookback_days: int = DEFAULT_LOOKBACK_DAYS,
    macro_json_path: str | Path | None = None,
    macro_series: tuple[MacroSeriesInput, ...] = (),
    event_annotations_path: str | Path | None = None,
    event_annotations: list[dict[str, str]] | None = None,
    contract: V2Contract | None = None,
    taxonomy: V2Taxonomy | None = None,
) -> dict[str, Any]:
    """Build Stage 5 unified same-batch projection directly from frozen S1-S4 inputs."""
    con = contract if contract is not None else load_v2_contract()
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    s4 = load_stage4_report(stage4_report)

    s4_run_id = text(s4["run_id"], "run_id", 120)
    s4_trade_date = text(s4["trade_date"], "trade_date", 10)
    s4_as_of_utc = stamp(instant(s4["as_of_utc"]))
    s4_tax_ver = text(s4["taxonomy_version"], "taxonomy_version", 80)
    s4_con_ver = text(s4["contract_version"], "contract_version", 40)

    if s4_tax_ver != tax.taxonomy_version:
        raise Invalid(f"stage5_batch_mismatch:taxonomy_version:{s4_tax_ver}!={tax.taxonomy_version}")
    if s4_con_ver != con.contract_version:
        raise Invalid(f"stage5_batch_mismatch:contract_version:{s4_con_ver}!={con.contract_version}")

    snapshot = load_stage3_snapshot(
        market_db_path=market_db_path,
        event_db_path=event_db_path,
        calendar=calendar,
        trade_date=s4_trade_date,
        as_of_utc=s4_as_of_utc,
        run_id=s4_run_id,
        taxonomy_version=s4_tax_ver,
        lookback_days=lookback_days,
        macro_json_path=macro_json_path,
        macro_series=macro_series,
        event_annotations_path=event_annotations_path,
        event_annotations=event_annotations,
        contract=con,
        taxonomy=tax,
    )
    bundle = evaluate_all_formulas(snapshot, contract=con, taxonomy=tax)
    s3_report = adjudicate_stage3(snapshot, bundle, contract=con, taxonomy=tax)

    if s3_report["input_digest"] != s4["input_digest"]:
        raise Invalid("stage5_batch_mismatch:input_digest")
    if digest(_structural_sector_adjudications(s3_report["sector_adjudications"])) != digest(
        _structural_sector_adjudications(s4["private_audit"]["s3_sector_adjudications"])
    ):
        raise Invalid("stage5_batch_mismatch:sector_adjudications_changed")
    _validate_cards_against_stage3(s4, s3_report, tax)

    s5_input_fp = _compute_s5_input_fingerprint(snapshot, bundle, s3_report)
    s4_fp = digest(s4)

    return {
        "run_id": s4_run_id,
        "trade_date": s4_trade_date,
        "as_of_utc": s4_as_of_utc,
        "taxonomy_version": s4_tax_ver,
        "contract_version": s4_con_ver,
        "execution_mode": s4["execution_mode"],
        "transport_mode": s4["transport_mode"],
        "input_digest": s3_report["input_digest"],
        "s5_input_fingerprint": s5_input_fp,
        "stage4_fingerprint": s4_fp,
        "stage4_report": s4,
        "snapshot": snapshot,
        "bundle": bundle,
        "stage3_report": s3_report,
    }


def _fmt_pct_ratio(ratio_str: str | None) -> str:
    if ratio_str is None:
        return "暂无可核验数据"
    pct = (Decimal(str(ratio_str)) * _HUNDRED).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    sign = "+" if pct > 0 else ""
    return f"{sign}{pct}%"


def _fmt_pct_points(pct_str: str | None) -> str:
    if pct_str is None:
        return "暂无可核验数据"
    pct = Decimal(str(pct_str)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    sign = "+" if pct > 0 else ""
    return f"{sign}{pct}%"


def _fmt_share_pct(ratio_str: str | None) -> str:
    if ratio_str is None:
        return "暂无可核验数据"
    pct = (Decimal(str(ratio_str)) * _HUNDRED).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    return f"{pct}%"


def _fmt_signed_pct_pts(pts_str: str | None) -> str:
    if pts_str is None:
        return "暂无可核验数据"
    val = Decimal(str(pts_str)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    sign = "+" if val > 0 else ""
    return f"{sign}{val} 个百分点"


def _fmt_decimal(val_str: str | Decimal | None, places: str = "0.01", suffix: str = "") -> str:
    if val_str is None:
        return "暂无可核验数据"
    dec = val_str if isinstance(val_str, Decimal) else Decimal(str(val_str))
    q = dec.quantize(Decimal(places), rounding=ROUND_HALF_UP)
    return f"{q}{suffix}"


def _fmt_turnover_yi(cny_val: Decimal | None) -> str:
    if cny_val is None:
        return "暂无可核验数据"
    yi = (cny_val / _ONE_YI).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    return f"{yi} 亿元"


def _sector_names_zh(codes: Sequence[str], sec_name_map: Mapping[str, str]) -> str:
    names = [sec_name_map.get(sc, sc) for sc in codes if sc]
    return "、".join(names) if names else "暂无可核验板块"


def _collect_forbidden_tokens(projection: Mapping[str, Any]) -> tuple[str, ...]:
    snapshot: Stage3InputSnapshot = projection["snapshot"]
    s4: dict[str, Any] = projection["stage4_report"]
    s3_report: dict[str, Any] = projection["stage3_report"]
    tokens: set[str] = {str(projection["run_id"])}

    mkt = snapshot.market_by_date.get(snapshot.trade_date)
    if mkt is not None:
        tokens.update({mkt.batch_id, mkt.source_id, mkt.source_license})
    for bars in snapshot.benchmarks_by_symbol.values():
        bar = bars.get(snapshot.trade_date)
        if bar is not None:
            tokens.update({bar.batch_id, bar.source_id, bar.source_license})
    panel = snapshot.sector_panels_by_date.get(snapshot.trade_date)
    if panel is not None:
        tokens.update({panel.batch_id, panel.source_id, panel.source_license})
    for ev in snapshot.events_as_of:
        tokens.add(ev.event_id)
        for er in ev.evidence_refs:
            for k in ("evidence_id", "source_id", "source_license", "locator", "run_id"):
                val = er.get(k)
                if type(val) is str and val.strip():
                    tokens.add(val.strip())
    for rem in snapshot.due_reminders_as_of.get("due_reminders", ()):
        if type(rem.get("event_id")) is str:
            tokens.add(rem["event_id"])
    for rem in snapshot.due_reminders_as_of.get("due_today_verification", ()):
        if type(rem.get("event_id")) is str:
            tokens.add(rem["event_id"])
    for adj in s3_report["sector_adjudications"]:
        for bucket in adj["evidence_refs"].values():
            for ref in bucket:
                for k in ("batch_id", "source_id", "source_license", "event_id", "evidence_id", "locator"):
                    val = ref.get(k)
                    if type(val) is str and val.strip():
                        tokens.add(val.strip())
    ev_map = s4.get("private_audit", {}).get("event_id_map", {})
    if isinstance(ev_map, dict):
        for eid, meta in ev_map.items():
            tokens.add(str(eid))
            if isinstance(meta, dict):
                for sid in meta.get("source_ids", ()):
                    tokens.add(str(sid))
    return tuple(sorted(t for t in tokens if len(t.strip()) >= 4))


def _render_block1_market(
    snapshot: Stage3InputSnapshot,
    bundle: Stage3FormulaBundle,
    taxonomy: V2Taxonomy,
) -> tuple[str, dict[str, Any]]:
    lines = ["## 大盘数据"]
    td = snapshot.trade_date
    bench_name_map = {
        "000001.SH": "上证指数",
        "399001.SZ": "深证成指",
        "399006.SZ": "创业板指",
    }
    bench_trace: dict[str, Any] = {}
    for sym in taxonomy.required_benchmarks:
        b_name = bench_name_map.get(sym, sym)
        bar = snapshot.benchmarks_by_symbol.get(sym, {}).get(td)
        comps = bundle.benchmark_summaries.get(sym, {})
        ret1 = comps.get("ret_1d")
        ret5 = comps.get("ret_5d")
        if bar is None:
            lines.append(f"- {b_name}（{sym}）：暂无可核验数据")
            bench_trace[sym] = {"status": "missing"}
        else:
            r1_txt = (
                _fmt_pct_ratio(ret1.value)
                if ret1 and ret1.status == "ok"
                else _fmt_pct_points(str(bar.pct_change))
            )
            r5_txt = _fmt_pct_ratio(ret5.value) if ret5 and ret5.status == "ok" else "暂无可核验数据"
            lines.append(
                f"- {b_name}（{sym}）：收盘 {_fmt_decimal(bar.close)}，日涨跌 {r1_txt}，近5日 {r5_txt}"
            )
            bench_trace[sym] = {
                "close": str(bar.close),
                "pct_change": str(bar.pct_change),
                "ret_1d": ret1.value if ret1 else None,
                "ret_5d": ret5.value if ret5 else None,
                "batch_id": bar.batch_id,
                "source_id": bar.source_id,
                "source_license": bar.source_license,
            }

    f3 = bundle.market_components.get("f3_style_spread_1d_pct")
    if f3 and f3.status == "ok":
        lines.append(f"- 宽基风格分化（创业板指减上证）：{_fmt_signed_pct_pts(f3.value)}")
    else:
        lines.append("- 宽基风格分化：暂无可核验数据")

    mkt = snapshot.market_by_date.get(td)
    f2_5 = bundle.market_components.get("f2_ratio_5d")
    f2_20 = bundle.market_components.get("f2_ratio_20d")
    if mkt is None or mkt.turnover_status != "OK" or mkt.total_turnover_cny is None:
        lines.append("- 全市场总成交额：暂无可核验数据")
        mkt_trace: dict[str, Any] = {"status": "missing_or_unavailable"}
    else:
        r5_txt = _fmt_decimal(f2_5.value, suffix="x") if f2_5 and f2_5.status == "ok" else "暂无可核验数据"
        r20_txt = _fmt_decimal(f2_20.value, suffix="x") if f2_20 and f2_20.status == "ok" else "暂无可核验数据"
        lines.append(
            f"- 全市场总成交额：{_fmt_turnover_yi(mkt.total_turnover_cny)}，5日均额比 {r5_txt}，20日均额比 {r20_txt}"
        )
        mkt_trace = {
            "total_turnover_cny": str(mkt.total_turnover_cny),
            "f2_ratio_5d": f2_5.value if f2_5 else None,
            "f2_ratio_20d": f2_20.value if f2_20 else None,
            "batch_id": mkt.batch_id,
            "source_id": mkt.source_id,
            "source_license": mkt.source_license,
        }

    return "\n".join(lines), {"benchmarks": bench_trace, "market_turnover": mkt_trace}


def _render_block2_today_events(
    stage4_report: dict[str, Any],
    snapshot: Stage3InputSnapshot,
    sec_name_map: Mapping[str, str],
    max_today_events: int,
) -> tuple[str | None, set[str], set[str], list[dict[str, Any]]]:
    pit_by_id = {ev.event_id: ev for ev in snapshot.events_as_of}
    ev_id_map = stage4_report.get("private_audit", {}).get("event_id_map", {})

    items = list(stage4_report["approved_today_events"])[:max_today_events]
    if not items:
        return None, set(), set(), []

    lines = ["## 今日重要事件"]
    landed_ids: set[str] = set()
    landed_keys: set[str] = set()
    trace: list[dict[str, Any]] = []

    for item in items:
        eid = str(item["event_id"])
        landed_ids.add(eid)
        pit = pit_by_id.get(eid)
        if pit is not None:
            landed_keys.add(pit.canonical_key)
        meta = ev_id_map.get(eid, {}) if isinstance(ev_id_map, dict) else {}
        if isinstance(meta, dict) and type(meta.get("canonical_key")) is str and meta["canonical_key"]:
            landed_keys.add(meta["canonical_key"])

        sectors_zh = _sector_names_zh(item.get("affected_sectors", []), sec_name_map)
        headline = str(item["headline"]).strip()
        summary = str(item["impact_summary"]).strip()
        lines.append(f"- {headline}（关联板块：{sectors_zh}）：{summary}")
        trace.append(
            {
                "event_id": eid,
                "canonical_key": pit.canonical_key if pit is not None else meta.get("canonical_key"),
                "headline": headline,
                "impact_summary": summary,
                "evidence_refs": list(pit.evidence_refs) if pit is not None else [],
            }
        )

    return "\n".join(lines), landed_ids, landed_keys, trace


def _render_block3_sectors(
    snapshot: Stage3InputSnapshot,
    stage3_report: dict[str, Any],
    sec_name_map: Mapping[str, str],
    contract: V2Contract,
) -> tuple[str, dict[str, Any]]:
    lines = ["## 板块数据"]
    td = snapshot.trade_date
    panel = snapshot.sector_panels_by_date.get(td)
    min_cov = Decimal(str(contract.formulas_meta["min_cross_section_coverage"]))

    if panel is None or panel.valid_sector_count == 0:
        lines.append("- 今日板块行情：暂无可核验数据")
        return "\n".join(lines), {"coverage_status": "missing", "sectors": []}

    adj_by_sec = {row["sector_code"]: row for row in stage3_report["sector_adjudications"]}
    full_cov = panel.coverage_ratio >= min_cov
    if full_cov:
        lines.append(
            f"- 口径说明：全市场申万一级行业涨幅榜与成交概览（有效覆盖 {panel.valid_sector_count}/{panel.expected_sector_count} 个行业）。"
        )
    else:
        lines.append(
            f"- 口径说明：局部观察范围（有效覆盖 {panel.valid_sector_count}/{panel.expected_sector_count} 个行业，不代表全市场涨幅榜）。"
        )

    rows_data: list[dict[str, Any]] = []
    for sc, sec_row in panel.sectors.items():
        if not sec_row.is_valid_for_coverage or sec_row.pct_change is None:
            continue
        adj = adj_by_sec.get(sc, {})
        pv = adj.get("price_volume_dimension", {})
        f9_raw = str(pv.get("f9_state") or "unknown")
        rows_data.append(
            {
                "sector_code": sc,
                "name_zh": sec_name_map.get(sc, sc),
                "pct_change": sec_row.pct_change,
                "turnover_cny": sec_row.turnover_cny,
                "f7_share": pv.get("f7_turnover_share"),
                "f9_state": f9_raw,
                "f9_zh": F9_STATE_LABELS_ZH.get(f9_raw, "暂无可核验状态"),
            }
        )

    rows_by_ret = sorted(rows_data, key=lambda r: (-r["pct_change"], r["sector_code"]))[:5]
    for item in rows_by_ret:
        pct_txt = _fmt_pct_points(str(item["pct_change"]))
        t_txt = _fmt_turnover_yi(item["turnover_cny"])
        share_txt = _fmt_share_pct(item["f7_share"]) if item["f7_share"] is not None else "暂无可核验数据"
        lines.append(
            f"- {item['name_zh']}：涨跌幅 {pct_txt}｜成交额 {t_txt}｜全市场成交占比 {share_txt}｜量价状态：{item['f9_zh']}"
        )

    if not rows_by_ret:
        lines.append("- 今日板块涨幅与成交明细：暂无可核验数据")

    return "\n".join(lines), {
        "coverage_status": "full_cross_section" if full_cov else "partial_observation",
        "batch_id": panel.batch_id,
        "source_id": panel.source_id,
        "source_license": panel.source_license,
        "valid_sector_count": panel.valid_sector_count,
        "expected_sector_count": panel.expected_sector_count,
        "coverage_ratio": str(panel.coverage_ratio),
        "displayed_sectors": [
            {
                "sector_code": r["sector_code"],
                "pct_change": str(r["pct_change"]),
                "turnover_cny": str(r["turnover_cny"]) if r["turnover_cny"] is not None else None,
                "f7_share": r["f7_share"],
                "f9_state": r["f9_state"],
            }
            for r in rows_by_ret
        ],
    }


def _render_block4_top3(
    stage4_report: dict[str, Any],
    stage3_report: dict[str, Any],
    contract: V2Contract,
) -> tuple[str, list[str], list[dict[str, Any]]]:
    lines = ["## Top 3 板块研判与分级建议"]
    mode = stage4_report["execution_mode"]
    cards = list(stage4_report["approved_cards"])[: int(contract.signals["max_sector_cards"])]

    if mode != "dual_llm_adjudicated" or not cards:
        lines.append("- 今日仅作 L3 观察，无获批方向信号（不构成买卖倾向）。")
        return "\n".join(lines), [], []

    adj_by_sec = {row["sector_code"]: row for row in stage3_report["sector_adjudications"]}
    r1_block = stage4_report.get("private_audit", {}).get("role1_result")
    r1_data = r1_block.get("data") if isinstance(r1_block, dict) and isinstance(r1_block.get("data"), dict) else {}
    role1_cands = {
        c["sector_code"]: c
        for c in (r1_data.get("sector_candidates") or [])
        if isinstance(c, dict) and "sector_code" in c
    }

    referenced_eids: list[str] = []
    trace_cards: list[dict[str, Any]] = []
    sell_sem_contract = str(contract.signals["sell_semantics_non_holder"])

    for card in cards:
        sc = card["sector_code"]
        lvl = card["final_level"]
        lvl_zh = LEVEL_LABELS_ZH[lvl]
        adj = adj_by_sec.get(sc, {})
        pv = adj.get("price_volume_dimension", {})
        f9_zh = F9_STATE_LABELS_ZH.get(str(pv.get("f9_state") or "unknown"), "暂无可核验状态")
        rs5_txt = _fmt_pct_ratio(pv.get("f6_rs_5d")) if pv.get("f6_rs_5d") is not None else "暂无可核验数据"
        vr_txt = _fmt_decimal(pv.get("f8_turnover_ratio_5d"), suffix="x") if pv.get("f8_turnover_ratio_5d") is not None else "暂无可核验数据"

        extra_sell = f"；交易约束：{card.get('sell_semantics') or sell_sem_contract}" if lvl in ("L4", "L5") else ""
        lines.append(
            f"- 【{lvl_zh}｜{card['name_zh']}】核心依据：{card['thesis']}（5日超额 {rs5_txt}，5日额比 {vr_txt}，量价状态：{f9_zh}）｜"
            f"触发与关注条件：{card['trigger_condition']}｜失效与风控条件：{card['invalidation_condition']}（{card['risk_note']}；"
            f"风控反方：{card['counterargument']}；审校结论：{card['risk_reason']}{extra_sell}）"
        )

        supp_eids = list((role1_cands.get(sc) or {}).get("supporting_event_ids", []))
        for eid in supp_eids:
            if eid not in referenced_eids:
                referenced_eids.append(eid)

        trace_cards.append(
            {
                "sector_code": sc,
                "name_zh": card["name_zh"],
                "final_level": lvl,
                "directional_side": card["directional_side"],
                "s3_max_allowed_level": adj.get("max_allowed_level"),
                "supporting_event_ids": supp_eids,
                "evidence_refs": adj.get("evidence_refs", {}),
                "price_volume_dimension": pv,
            }
        )

    return "\n".join(lines), referenced_eids, trace_cards


def _render_block5_upcoming(
    snapshot: Stage3InputSnapshot,
    landed_event_ids: set[str],
    landed_canonical_keys: set[str],
    excluded_reminder_ids: set[str],
    sec_name_map: Mapping[str, str],
    max_upcoming_events: int,
) -> tuple[str, list[dict[str, Any]], list[str], list[dict[str, Any]]]:
    lines = ["## 即将发生的重大事件"]
    pit_by_id = {ev.event_id: ev for ev in snapshot.events_as_of}
    candidates: list[dict[str, Any]] = []

    for rem in snapshot.due_reminders_as_of.get("due_reminders", ()):
        eid = str(rem["event_id"])
        pit = pit_by_id.get(eid)
        ckey = pit.canonical_key if pit is not None else ""
        if eid in landed_event_ids or (ckey and ckey in landed_canonical_keys) or eid in excluded_reminder_ids:
            continue
        candidates.append({**dict(rem), "_kind": "future_reminder", "_canonical_key": ckey})

    for due_td in snapshot.due_reminders_as_of.get("due_today_verification", ()):
        eid = str(due_td["event_id"])
        pit = pit_by_id.get(eid)
        ckey = pit.canonical_key if pit is not None else ""
        if eid in landed_event_ids or (ckey and ckey in landed_canonical_keys) or eid in excluded_reminder_ids:
            continue
        candidates.append({**dict(due_td), "days_remaining": 0, "_kind": "due_today_verification", "_canonical_key": ckey})

    candidates.sort(
        key=lambda item: (
            str(item.get("event_date") or "9999-99-99"),
            int(item.get("days_remaining", 0)),
            _IMPACT_RANK.get(str(item.get("impact_level", "unknown")), 3),
            str(item["event_id"]),
        )
    )
    selected = candidates[:max_upcoming_events]

    if not selected:
        lines.append("- 近期暂无命中提醒节拍或当日待核实的重大事件。")
        return "\n".join(lines), [], [], []

    reminders_to_ack: list[dict[str, Any]] = []
    referenced_eids: list[str] = []
    trace_items: list[dict[str, Any]] = []

    for item in selected:
        eid = str(item["event_id"])
        referenced_eids.append(eid)
        sec_zh = _sector_names_zh(item.get("impact_sectors", []), sec_name_map)
        ev_date = str(item.get("event_date") or "待核实日期")
        title = str(item["title"]).strip()
        summary = str(item["summary"]).strip()
        if item["_kind"] == "future_reminder":
            days_left = int(item["days_remaining"])
            status_zh = f"距发生还剩 {days_left} 天"
            reminders_to_ack.append(
                {
                    "event_id": eid,
                    "revision": int(item["revision"]),
                    "broadcast_date": snapshot.trade_date,
                    "reminder_key": f"{snapshot.trade_date}:{snapshot.run_id}",
                    "trigger_reasons": list(item.get("trigger_reasons", ())),
                }
            )
        else:
            status_zh = "今日到期，待核实兑现结果"

        lines.append(f"- 预计日期 {ev_date}｜{title}（关联板块：{sec_zh}）｜当前状态：{status_zh}｜下一步核实要点：{summary}")
        pit = pit_by_id.get(eid)
        trace_items.append(
            {
                "event_id": eid,
                "canonical_key": item["_canonical_key"],
                "kind": item["_kind"],
                "event_date": ev_date,
                "revision": int(item["revision"]),
                "evidence_refs": list(pit.evidence_refs) if pit is not None else [],
            }
        )

    return "\n".join(lines), reminders_to_ack, referenced_eids, trace_items


def _build_eval_skeleton(
    projection: Mapping[str, Any],
    *,
    contract: V2Contract,
    sec_name_map: Mapping[str, str],
    markdown_sha256: str,
) -> dict[str, Any]:
    snapshot: Stage3InputSnapshot = projection["snapshot"]
    s4: dict[str, Any] = projection["stage4_report"]
    s3_report: dict[str, Any] = projection["stage3_report"]
    td = snapshot.trade_date
    panel = snapshot.sector_panels_by_date.get(td)
    bench_bar = snapshot.benchmarks_by_symbol.get("000001.SH", {}).get(td)
    adj_by_sec = {row["sector_code"]: row for row in s3_report["sector_adjudications"]}

    sorted_future_days = sorted(d for d in snapshot.calendar.trading_days if d > td)
    mode = projection["execution_mode"]
    cards_out: list[dict[str, Any]] = []
    if mode == "dual_llm_adjudicated":
        for card in list(s4["approved_cards"])[: int(contract.signals["max_sector_cards"])]:
            sc = card["sector_code"]
            sec_row = panel.sectors.get(sc) if panel is not None else None
            horizons = []
            for h in (1, 3, 5):
                target_day = sorted_future_days[h - 1] if len(sorted_future_days) >= h else None
                horizons.append(
                    {
                        "horizon": h,
                        "target_trade_date": target_day,
                        "status": "pending",
                        "sector_return": None,
                        "benchmark_return": None,
                        "excess_return": None,
                        "outcome_note": None,
                    }
                )
            cards_out.append(
                {
                    "card_key": f"{projection['run_id']}:{sc}",
                    "sector_code": sc,
                    "name_zh": sec_name_map.get(sc, card.get("name_zh", sc)),
                    "final_level": card["final_level"],
                    "directional_side": card["directional_side"],
                    "s3_max_allowed_level": (adj_by_sec.get(sc) or {}).get("max_allowed_level"),
                    "anchor_trade_date": td,
                    "anchor_sector_close": str(sec_row.close) if (sec_row and sec_row.close is not None) else None,
                    "anchor_benchmark_close": str(bench_bar.close) if bench_bar is not None else None,
                    "horizons": horizons,
                }
            )

    return {
        "schema_version": 1,
        "evaluation_target": "v2_stage6_forward_eval",
        "run_id": projection["run_id"],
        "trade_date": td,
        "as_of_utc": projection["as_of_utc"],
        "taxonomy_version": projection["taxonomy_version"],
        "contract_version": projection["contract_version"],
        "execution_mode": mode,
        "transport_mode": projection["transport_mode"],
        "thresholds_sha256": digest(dict(contract.thresholds)),
        "artifacts": {
            "markdown_sha256": markdown_sha256,
            "private_json_sha256": None,
        },
        "digests": {
            "input_digest": projection["input_digest"],
            "s5_input_fingerprint": projection["s5_input_fingerprint"],
            "stage4_fingerprint": projection["stage4_fingerprint"],
        },
        "human_signoff": {
            "status": "pending",
            "reviewer": None,
            "signed_at": None,
            "notes": None,
        },
        "cards": cards_out,
        "outcomes_appended_at": None,
    }


def render_stage5_brief(
    projection: Mapping[str, Any],
    *,
    excluded_reminder_ids: set[str] | frozenset[str] = frozenset(),
    contract: V2Contract | None = None,
    taxonomy: V2Taxonomy | None = None,
) -> dict[str, Any]:
    """Deterministically render unnumbered 5-block Markdown, 100% provenance JSON, and .eval skeleton."""
    con = contract if contract is not None else load_v2_contract()
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    sec_name_map = {s.sector_code: s.name_zh for s in tax.sectors}

    snapshot: Stage3InputSnapshot = projection["snapshot"]
    bundle: Stage3FormulaBundle = projection["bundle"]
    s3_report: dict[str, Any] = projection["stage3_report"]
    s4: dict[str, Any] = projection["stage4_report"]

    max_today = int(con.brief_layout["max_today_events"])
    max_upcoming = int(con.brief_layout["max_upcoming_events"])

    title_line = f"# 盘后实盘研究简报 · {snapshot.trade_date}"
    b1_text, b1_trace = _render_block1_market(snapshot, bundle, tax)
    b2_text, landed_ids, landed_keys, b2_trace = _render_block2_today_events(
        s4, snapshot, sec_name_map, max_today
    )
    b3_text, b3_trace = _render_block3_sectors(snapshot, s3_report, sec_name_map, con)
    b4_text, b4_ref_ids, b4_trace = _render_block4_top3(s4, s3_report, con)
    b5_text, reminders_to_ack, b5_ref_ids, b5_trace = _render_block5_upcoming(
        snapshot, landed_ids, landed_keys, set(excluded_reminder_ids), sec_name_map, max_upcoming
    )

    sections: dict[str, str] = {
        "title": title_line,
        "block_1_market": b1_text,
    }
    block_order = [title_line, b1_text]
    if b2_text is not None:
        sections["block_2_today_events"] = b2_text
        block_order.append(b2_text)
    sections["block_3_sectors"] = b3_text
    sections["block_4_top3_signals"] = b4_text
    sections["block_5_upcoming_events"] = b5_text
    block_order.extend([b3_text, b4_text, b5_text])

    markdown_text = "\n\n".join(block_order) + "\n"
    md_sha256 = hashlib.sha256(markdown_text.encode("utf-8")).hexdigest()

    all_ref_ids = sorted(set(landed_ids) | set(b4_ref_ids) | set(b5_ref_ids))
    forbidden_tokens = _collect_forbidden_tokens(projection)

    private_ledger = {
        "schema_version": 1,
        "run_id": projection["run_id"],
        "trade_date": snapshot.trade_date,
        "as_of_utc": projection["as_of_utc"],
        "taxonomy_version": projection["taxonomy_version"],
        "contract_version": projection["contract_version"],
        "execution_mode": projection["execution_mode"],
        "transport_mode": projection["transport_mode"],
        "digests": {
            "input_digest": projection["input_digest"],
            "s5_input_fingerprint": projection["s5_input_fingerprint"],
            "stage4_fingerprint": projection["stage4_fingerprint"],
        },
        "artifacts": {
            "markdown_sha256": md_sha256,
        },
        "block_provenance": {
            "block_1_market": b1_trace,
            "block_2_today_events": b2_trace,
            "block_3_sectors": b3_trace,
            "block_4_top3_signals": b4_trace,
            "block_5_upcoming_events": b5_trace,
        },
        "stage3_summary": {
            "market_formulas": s3_report["market_formulas"],
            "benchmark_summaries": s3_report["benchmark_summaries"],
            "summary_counts": s3_report["summary_counts"],
        },
        "stage4_audit": s4["private_audit"],
        "approved_cards": s4["approved_cards"],
        "approved_today_events": s4["approved_today_events"],
        "reminders_to_ack": reminders_to_ack,
        "referenced_event_ids": all_ref_ids,
    }

    eval_skeleton = _build_eval_skeleton(
        projection,
        contract=con,
        sec_name_map=sec_name_map,
        markdown_sha256=md_sha256,
    )

    return {
        "markdown_text": markdown_text,
        "markdown_sha256": md_sha256,
        "sections": sections,
        "private_ledger": _to_plain_json(private_ledger),
        "eval_skeleton": _to_plain_json(eval_skeleton),
        "reminders_to_ack": _to_plain_json(reminders_to_ack),
        "referenced_event_ids": all_ref_ids,
        "forbidden_tokens": forbidden_tokens,
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="v2_brief",
        description="V2 Stage 5 minimal 5-block brief renderer, atomic dual-write publisher, and lookup CLI.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    pub = sub.add_parser("publish", help="Render, zero-source guard, and atomically publish a Stage 5 brief.")
    pub.add_argument("--stage4-json", required=True)
    pub.add_argument("--market-db", required=True)
    pub.add_argument("--event-db", required=True)
    pub.add_argument("--calendar", required=True)
    pub.add_argument("--output-dir", required=True)
    pub.add_argument("--macro-json", default=None)
    pub.add_argument("--event-annotations", default=None)
    pub.add_argument("--json", action="store_true", dest="as_json")

    lkp = sub.add_parser("lookup-run", help="Look up committed private provenance by run_id.")
    lkp.add_argument("--event-db", required=True)
    lkp.add_argument("--run-id", required=True)
    lkp.add_argument("--sector", default=None)
    lkp.add_argument("--event-id", default=None)
    lkp.add_argument("--json", action="store_true", dest="as_json")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    from .v2_brief_store import BriefGuardFailed, lookup_published_run, publish_stage5_brief

    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "publish":
            res = publish_stage5_brief(
                stage4_report=args.stage4_json,
                market_db_path=args.market_db,
                event_db_path=args.event_db,
                calendar=args.calendar,
                output_dir=args.output_dir,
                macro_json_path=args.macro_json,
                event_annotations_path=args.event_annotations,
            )
            if args.as_json:
                print(json.dumps(res, ensure_ascii=False, sort_keys=True))
            else:
                print(
                    f"Stage 5 发布成功｜状态：{res['status']}｜run_id：{res['run_id']}｜"
                    f"正文：{res['markdown_path']}｜台账：{res['private_json_path']}｜"
                    f"已确认提醒：{len(res['acked_reminders'])} 条"
                )
            return 0
        if args.command == "lookup-run":
            res = lookup_published_run(
                event_db_path=args.event_db,
                run_id=args.run_id,
                sector_code=args.sector,
                event_id=args.event_id,
            )
            if res is None:
                raise Invalid(f"unknown_published_run_id:{args.run_id}")
            if args.as_json:
                print(json.dumps(res, ensure_ascii=False, sort_keys=True))
            else:
                print(
                    f"Stage 5 私有反查｜run_id：{res['run_id']}｜交易日：{res['trade_date']}｜"
                    f"正文 SHA-256：{res['markdown_sha256']}"
                )
            return 0
    except BriefGuardFailed as exc:
        print(
            json.dumps(
                {"status": "ERROR", "error": "brief_zero_source_guard_failed", "diagnostics": exc.diagnostics},
                ensure_ascii=False,
                sort_keys=True,
            )
        )
        return 1
    except Invalid as exc:
        print(json.dumps({"status": "ERROR", "error": str(exc)}, ensure_ascii=False, sort_keys=True))
        return 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
