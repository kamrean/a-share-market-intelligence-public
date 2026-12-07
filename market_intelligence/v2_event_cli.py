"""Offline CLI for V2 Stage 2 dual-timeline event ingestion, reminders, lifecycle, and archive lookup."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Sequence

from .models import Invalid
from .v2_event_ingest import load_events_json_file, load_from_v1_news_store
from .v2_event_store import TradingCalendar, V2EventStore


def _render_due_summary(due_res: dict) -> str:
    lines = [
        f"基准日期：{due_res['as_of_date']}｜是否交易日：{due_res['is_trading_day']}｜日历覆盖：{due_res['calendar_covered']}"
    ]
    lines.append(f"即将发生重大事件提醒（{len(due_res['due_reminders'])} 条）：")
    for item in due_res["due_reminders"]:
        lines.append(
            f"  - [{item['event_id']} r{item['revision']}] {item['event_date']}（剩 {item['days_remaining']} 天）"
            f"｜{item['title']}｜触发：{','.join(item['trigger_reasons'])}"
        )
    lines.append(f"本日到期待核实（{len(due_res['due_today_verification'])} 条）")
    lines.append(f"模糊/冲突/缺口待核实（{len(due_res['needs_verification'])} 条）")
    lines.append(f"过期待生命周期推进（{len(due_res['overdue_pending_lifecycle'])} 条）")
    return "\n".join(lines)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="v2_event_cli",
        description="V2 Stage 2 offline dual-timeline event engine CLI.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    ing = sub.add_parser("ingest", help="Ingest normalized JSON events or V1 MultiSourceNewsStore DB.")
    ing.add_argument("--db", required=True)
    src_group = ing.add_mutually_exclusive_group(required=True)
    src_group.add_argument("--json-input", default=None)
    src_group.add_argument("--v1-news-db", default=None)
    ing.add_argument("--run-id", default="v2-event-ingest")
    ing.add_argument("--run-mode", default="live_observation")
    ing.add_argument("--as-of", default=None)

    due = sub.add_parser("due", help="Query due reminders read-only without consuming cooldown.")
    due.add_argument("--db", required=True)
    due.add_argument("--as-of", required=True)
    due.add_argument("--calendar", required=True)
    due.add_argument("--as-of-utc", default=None)
    due.add_argument("--json", action="store_true", dest="as_json")

    ack = sub.add_parser("ack", help="Idempotently record reminder broadcast acknowledgement.")
    ack.add_argument("--db", required=True)
    ack.add_argument("--event-id", required=True)
    ack.add_argument("--revision", required=True, type=int)
    ack.add_argument("--broadcast-date", required=True)
    ack.add_argument("--run-id", required=True)

    life = sub.add_parser("lifecycle", help="Advance due/overdue lifecycle and expire zombies after 5 trading days.")
    life.add_argument("--db", required=True)
    life.add_argument("--as-of", required=True)
    life.add_argument("--calendar", required=True)

    arch = sub.add_parser("archive-lookup", help="Inspect cold-archived historical evidence records.")
    arch.add_argument("--db", required=True)
    arch.add_argument("--event-id", default=None)
    arch.add_argument("--run-id", default=None)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "ingest":
            if args.json_input is not None:
                candidates = load_events_json_file(args.json_input, run_id=args.run_id)
            else:
                candidates = load_from_v1_news_store(
                    args.v1_news_db,
                    run_mode=args.run_mode,
                    as_of=args.as_of,
                    run_id=args.run_id,
                )
            with V2EventStore(args.db) as event_db:
                res = event_db.ingest_candidates(candidates)
            print(json.dumps(res, ensure_ascii=False, sort_keys=True))
            return 0

        if args.command == "due":
            calendar = TradingCalendar.from_json(args.calendar)
            with V2EventStore(args.db) as event_db:
                res = event_db.query_due_reminders(args.as_of, calendar, as_of_utc=args.as_of_utc)
            if args.as_json:
                print(json.dumps(res, ensure_ascii=False, sort_keys=True))
            else:
                print(_render_due_summary(res))
            return 0

        if args.command == "ack":
            with V2EventStore(args.db) as event_db:
                res = event_db.ack_reminder(
                    args.event_id,
                    args.revision,
                    args.broadcast_date,
                    args.run_id,
                )
            print(json.dumps(res, ensure_ascii=False, sort_keys=True))
            return 0

        if args.command == "lifecycle":
            calendar = TradingCalendar.from_json(args.calendar)
            with V2EventStore(args.db) as event_db:
                res = event_db.advance_lifecycle(args.as_of, calendar)
            print(json.dumps(res, ensure_ascii=False, sort_keys=True))
            return 0

        if args.command == "archive-lookup":
            with V2EventStore(args.db) as event_db:
                rows = event_db.lookup_archive(event_id=args.event_id, run_id=args.run_id)
            print(json.dumps({"archived_events": rows}, ensure_ascii=False, sort_keys=True))
            return 0
    except Invalid as exc:
        print(json.dumps({"status": "ERROR", "error": str(exc)}, ensure_ascii=False, sort_keys=True))
        return 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
