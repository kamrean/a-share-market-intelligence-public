"""Offline read-only CLI for V2 Stage 3 14-formula computation and pre-LLM adjudication."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
import tempfile
from typing import Sequence

from .models import Invalid
from .store import external_path
from .v2_adjudicator import run_stage3_pipeline


def render_stage3_summary(report: dict) -> str:
    """Render a concise Chinese operator diagnostic summary matching report JSON exactly."""
    cal = report["calendar_status"]
    cov = report["coverage_summary"]
    mf = report["market_formulas"]
    lvl_counts = report["summary_counts"]["levels"]

    lines = [
        f"Stage 3 公式复算与前置上限裁定｜交易日：{report['trade_date']}｜截点：{report['as_of_utc']}",
        f"run_id：{report['run_id']}｜分类：{report['taxonomy_version']}｜契约：{report['contract_version']}",
        f"行情覆盖：市场日线 {cov['market_days_loaded']} 日｜板块截面 {cov['sector_panel_days_loaded']} 日｜"
        f"当日有效板块 {cov['valid_return_count']}/{cov['expected_sector_count']}（覆盖率 {cov['coverage_ratio']}）｜"
        f"可见事件 {cov['visible_events_count']} 条｜到期提醒 {cov['due_reminders_count']} 条",
        f"日历校验：覆盖={cal['calendar_covers_trade_date']}｜交易日={cal['trade_date_is_trading_day']}｜"
        f"回看口径={report['market_history_note']}",
    ]

    f1_1 = mf["f1_ret_1d"]
    f1_5 = mf["f1_ret_5d"]
    f2_5 = mf["f2_ratio_5d"]
    f3 = mf["f3_style_spread_1d_pct"]
    f4_20 = mf["f4_bias_20d"]
    lines.append(
        "大盘核心公式："
        f"F1(1d={f1_1['value'] or f1_1['reason_code']}, 5d={f1_5['value'] or f1_5['reason_code']})｜"
        f"F2(5d额比={f2_5['value'] or f2_5['reason_code']})｜"
        f"F3(风格差={f3['value'] or f3['reason_code']})｜"
        f"F4(20d偏离={f4_20['value'] or f4_20['reason_code']})"
    )

    macro_parts = [f"{k}={v['value'] or v['reason_code']}" for k, v in sorted(report["macro_formula"].items())]
    lines.append("公式14宏观锚点：" + ("，".join(macro_parts) if macro_parts else "not_applicable"))

    lines.append(
        "各档上限分布："
        + " / ".join(f"{lvl}={lvl_counts[lvl]}" for lvl in ("L1", "L2", "L3", "L4", "L5"))
    )

    directional = report["summary_counts"]["directional_sectors"]
    if directional:
        lines.append(f"允许进入方向倾向的板块（{len(directional)} 个，供 S4 进一步核验）：")
        for item in directional:
            adj = next(a for a in report["sector_adjudications"] if a["sector_code"] == item["sector_code"])
            pv = adj["price_volume_dimension"]
            extra = f"｜{adj['sell_semantics']}" if adj["sell_semantics"] else ""
            lines.append(
                f"  - [{item['max_allowed_level']}] {item['name_zh']}({item['sector_code']})："
                f"RS5={pv['f6_rs_5d']}，额比={pv['f8_turnover_ratio_5d']}，状态={pv['f9_state']}{extra}"
            )
    else:
        lines.append("允许进入方向倾向的板块：无（全市场 31 板块均锁为 L3 观察）")

    lines.append("L3 观察阻塞样本（最多展示前 5 个）：")
    l3_items = [a for a in report["sector_adjudications"] if a["max_allowed_level"] == "L3"][:5]
    for a in l3_items:
        pv = a["price_volume_dimension"]
        reasons = ",".join(a["lock_reasons"][:3]) or "observed"
        lines.append(
            f"  - [L3] {a['name_zh']}({a['sector_code']})：状态={pv['f9_state']}｜阻塞={reasons}"
        )
    return "\n".join(lines)


def _atomic_write_json(path_arg: str, payload: dict) -> Path:
    dest = external_path(path_arg)
    dest.parent.mkdir(parents=True, exist_ok=True)
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    fd, tmp_name = tempfile.mkstemp(prefix=".stage3_", suffix=".tmp", dir=str(dest.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(raw)
        os.replace(tmp_name, dest)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
    return dest


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="v2_formulas_cli",
        description="V2 Stage 3 offline read-only formula & max_allowed_level adjudicator CLI.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    st3 = sub.add_parser("stage3", help="Compute all 14 formulas and pre-LLM sector level caps read-only.")
    st3.add_argument("--market-db", required=True, help="External S1 V2MarketStore SQLite path.")
    st3.add_argument("--event-db", required=True, help="External S2 V2EventStore SQLite path.")
    st3.add_argument("--calendar", required=True, help="TradingCalendar JSON path.")
    st3.add_argument("--trade-date", required=True, help="Target A-share trade date (YYYY-MM-DD).")
    st3.add_argument("--as-of-utc", required=True, help="Point-in-time cutoff ISO timestamp (aware).")
    st3.add_argument("--taxonomy-version", default=None)
    st3.add_argument("--run-id", default=None)
    st3.add_argument("--macro-json", default=None, help="Optional compliant macro observations JSON.")
    st3.add_argument("--event-annotations", default=None, help="Optional point-in-time direction annotations JSON.")
    st3.add_argument("--output-json", default=None, help="Optional external output path for full Stage 3 JSON.")
    st3.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON to stdout.")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "stage3":
            report = run_stage3_pipeline(
                market_db_path=args.market_db,
                event_db_path=args.event_db,
                calendar=args.calendar,
                trade_date=args.trade_date,
                as_of_utc=args.as_of_utc,
                run_id=args.run_id,
                taxonomy_version=args.taxonomy_version,
                macro_json_path=args.macro_json,
                event_annotations_path=args.event_annotations,
            )
            if args.output_json is not None:
                _atomic_write_json(args.output_json, report)
            if args.as_json:
                print(json.dumps(report, ensure_ascii=False, sort_keys=True))
            else:
                print(render_stage3_summary(report))
            return 0
    except Invalid as exc:
        print(json.dumps({"status": "ERROR", "error": str(exc)}, ensure_ascii=False, sort_keys=True))
        return 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
