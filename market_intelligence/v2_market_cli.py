"""Offline CLI for V2 Stage 1 daily market ingestion, validation, and inspection."""

from __future__ import annotations

import argparse
from decimal import Decimal
import json
import sys
from typing import Sequence

from .models import Invalid
from .v2_contracts import load_v2_taxonomy
from .v2_market_ingest import load_market_file
from .v2_market_store import V2MarketStore


def _format_yi_cny(raw_cny: str | None) -> str:
    if raw_cny is None:
        return "缺失"
    val = Decimal(raw_cny) / Decimal("100000000")
    return f"{val:.2f} 亿元 ({raw_cny} 元)"


def _format_yi_shares(raw_shares: str | None) -> str:
    if raw_shares is None:
        return "缺失"
    val = Decimal(raw_shares) / Decimal("100000000")
    return f"{val:.2f} 亿股 ({raw_shares} 股)"


def render_snapshot_summary(snapshot: dict) -> str:
    """Render a concise Chinese text summary for one daily market snapshot."""
    batch = snapshot["batch"]
    lines = [
        f"交易日：{batch['trade_date']}｜分类版本：{batch['taxonomy_version']}｜数据源：{batch['source_id']}",
    ]
    ms = snapshot["market_summary"]
    if ms is None:
        lines.append("全市场量能：未提供全市场汇总（不可用宽基或部分板块求和替代）")
    else:
        lines.append(
            f"全市场量能（{ms['market_scope']}）："
            f"成交额={_format_yi_cny(ms['total_turnover_cny'])}｜"
            f"成交量={_format_yi_shares(ms['total_volume_shares'])}"
        )

    lines.append("核心宽基：")
    if not snapshot["benchmarks"]:
        lines.append("  （无宽基数据）")
    else:
        for b in snapshot["benchmarks"]:
            turn_note = _format_yi_cny(b["turnover_cny"]) if b["turnover_cny"] is not None else "成交额缺失"
            lines.append(
                f"  - {b['symbol']}：收盘 {b['close']}，涨跌幅 {b['pct_change']}%，{turn_note}"
            )

    lines.append(
        f"板块截面（有效 {batch['valid_sector_count']}/{batch['expected_sector_count']}，"
        f"覆盖率 {batch['coverage_ratio']}）："
    )
    valid_secs = [s for s in snapshot["sectors"] if s["is_valid_for_coverage"]]
    top_n = valid_secs[:10]
    for s in top_n:
        lines.append(
            f"  - {s['name_zh']}（{s['sector_code']}）：{s['pct_change']}%｜成交额 {_format_yi_cny(s['turnover_cny'])}"
        )
    if snapshot["missing_sectors"]:
        pairs = [
            f"{name}({code})"
            for code, name in zip(snapshot["missing_sectors"], snapshot["missing_sector_names"])
        ]
        lines.append("缺失或无效板块：" + "、".join(pairs))
    else:
        lines.append("缺失或无效板块：无（31/31 全覆盖）")
    return "\n".join(lines)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="v2_market_cli",
        description="V2 Stage 1 offline daily market ingestion & query CLI.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    imp = sub.add_parser("import", help="Validate and import a CSV/JSON daily market table.")
    imp.add_argument("--db", required=True, help="External SQLite path outside the Git checkout.")
    imp.add_argument("--input", required=True, help="Input CSV or JSON daily market file.")
    imp.add_argument("--format", default="auto", choices=("auto", "json", "csv"))
    imp.add_argument("--run-id", default=None)
    imp.add_argument("--source-id", default=None)
    imp.add_argument("--source-license", default=None)
    imp.add_argument("--requested-date", default=None)
    imp.add_argument("--received-at", default=None)
    imp.add_argument("--taxonomy-version", default=None)
    imp.add_argument("--promote-active", action="store_true")

    show = sub.add_parser("show", help="Show an active daily market snapshot.")
    show.add_argument("--db", required=True, help="External SQLite path outside the Git checkout.")
    show.add_argument("--date", required=True, help="Trading date (YYYY-MM-DD).")
    show.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON output.")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    try:
        taxonomy = load_v2_taxonomy()
        if args.command == "import":
            batch = load_market_file(
                args.input,
                input_format=args.format,
                run_id=args.run_id,
                source_id=args.source_id,
                source_license=args.source_license,
                requested_date=args.requested_date,
                received_at=args.received_at,
                taxonomy_version=args.taxonomy_version,
                taxonomy=taxonomy,
            )
            with V2MarketStore(args.db, taxonomy=taxonomy) as store_db:
                result = store_db.ingest_batch(batch, promote_active=args.promote_active)
            print(json.dumps(result, ensure_ascii=False, sort_keys=True))
            if result["status"] == "REJECTED_LOW_COVERAGE":
                return 2
            return 0

        if args.command == "show":
            with V2MarketStore(args.db, taxonomy=taxonomy) as store_db:
                snap = store_db.get_daily_snapshot(args.date)
            if snap is None:
                print(
                    json.dumps(
                        {"status": "NOT_FOUND", "trade_date": args.date},
                        ensure_ascii=False,
                        sort_keys=True,
                    )
                )
                return 1
            if args.as_json:
                print(json.dumps(snap, ensure_ascii=False, sort_keys=True))
            else:
                print(render_snapshot_summary(snap))
            return 0
    except Invalid as exc:
        print(json.dumps({"status": "ERROR", "error": str(exc)}, ensure_ascii=False, sort_keys=True))
        return 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
