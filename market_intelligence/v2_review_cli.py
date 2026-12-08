"""Offline/local CLI for V2 Stage 4 4D outbound intersection, dual-LLM review, and 5-step adjudication."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
import tempfile
from typing import Any, Sequence

from .gemini_brief import DEFAULT_MAX_CALLS_PER_DAY
from .models import Invalid
from .store import external_path
from .v2_review import run_stage4_pipeline


def render_stage4_summary(report: dict[str, Any]) -> str:
    """Render a concise Chinese Stage 4 operator diagnostic summary matching report JSON."""
    bud = report["private_audit"]["budget_summary"]
    gate = report["private_audit"]["outbound_gate"]
    cards = report["approved_cards"]
    withdrawn = report["private_audit"].get("withdrawn_cards", [])

    lines = [
        f"Stage 4 审核编排与后置裁决｜交易日：{report['trade_date']}｜截点：{report['as_of_utc']}",
        f"run_id：{report['run_id']}｜执行模式：{report['execution_mode']}｜传输：{report['transport_mode']}",
        f"四维外发门禁：{gate['outbound_status']}｜允许模型调用={gate['allow_llm']}｜"
        f"预算状态={bud['status']}｜已用POST={bud['posts_claimed']}",
        f"今日事件通过：{len(report['approved_today_events'])} 条｜待提醒透传：{len(report['upcoming_reminders_passthrough'])} 条",
    ]
    if cards:
        lines.append(f"最终核准板块卡（{len(cards)} 席，最多 3 席）：")
        for c in cards:
            extra = f"｜{c['sell_semantics']}" if c["sell_semantics"] else ""
            lines.append(
                f"  - [{c['final_level']}] {c['name_zh']}({c['sector_code']})｜{c['thesis']}{extra}"
            )
    else:
        lines.append("最终核准板块卡：0 席（观察/撤席/阻塞，绝不凑数）")
    if withdrawn:
        lines.append(f"后置撤席或降级拦截（{len(withdrawn)} 条）：")
        for w in withdrawn[:5]:
            lines.append(f"  - {w['sector_code']}：{w['reason']}")
    return "\n".join(lines)


def _atomic_write_json(path_arg: str, payload: dict[str, Any]) -> Path:
    dest = external_path(path_arg)
    dest.parent.mkdir(parents=True, exist_ok=True)
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    fd, tmp_name = tempfile.mkstemp(prefix=".stage4_", suffix=".tmp", dir=str(dest.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(raw)
        os.replace(tmp_name, dest)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
    return dest


def _load_fixture_transport(path_str: str):
    target = Path(path_str)
    if not target.is_file():
        raise Invalid(f"offline_fixture_not_found:{target}")
    data = json.loads(target.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or not isinstance(data.get("responses"), list):
        raise Invalid("invalid_offline_fixture")
    queue = list(data["responses"])
    idx = 0

    def _transport(_request: dict[str, Any]) -> tuple[int, dict[str, str], bytes]:
        nonlocal idx
        if idx >= len(queue):
            raise Invalid("offline_fixture_exhausted")
        item = queue[idx]
        idx += 1
        status = int(item.get("status", 200))
        body = json.dumps(item["body"], ensure_ascii=False).encode("utf-8")
        return status, {}, body

    return _transport


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="v2_review_cli",
        description="V2 Stage 4 4D outbound intersection, dual-LLM review, and 5-step adjudication CLI.",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    st4 = sub.add_parser("stage4", help="Execute Stage 4 orchestration offline (or live with --allow-network).")
    st4.add_argument("--market-db", required=True)
    st4.add_argument("--event-db", required=True)
    st4.add_argument("--calendar", required=True)
    st4.add_argument("--policy-json", required=True)
    st4.add_argument("--budget-db", required=True)
    st4.add_argument("--trade-date", required=True)
    st4.add_argument("--as-of-utc", required=True)
    st4.add_argument("--run-id", default=None)
    st4.add_argument("--taxonomy-version", default=None)
    st4.add_argument("--macro-json", default=None)
    st4.add_argument("--event-annotations", default=None)
    st4.add_argument("--offline-fixture", default=None)
    st4.add_argument("--allow-network", action="store_true")
    st4.add_argument("--model", default=None)
    st4.add_argument("--max-calls-per-day", type=int, default=DEFAULT_MAX_CALLS_PER_DAY)
    st4.add_argument("--output-json", default=None)
    st4.add_argument("--json", action="store_true", dest="as_json")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "stage4":
            if args.allow_network and args.offline_fixture is not None:
                raise Invalid("cannot_combine_allow_network_and_offline_fixture")
            transport = None
            if not args.allow_network:
                if args.offline_fixture is None:
                    raise Invalid("offline_fixture_or_allow_network_required")
                transport = _load_fixture_transport(args.offline_fixture)

            report = run_stage4_pipeline(
                market_db_path=args.market_db,
                event_db_path=args.event_db,
                calendar=args.calendar,
                policy=args.policy_json,
                budget_db_path=args.budget_db,
                trade_date=args.trade_date,
                as_of_utc=args.as_of_utc,
                run_id=args.run_id,
                taxonomy_version=args.taxonomy_version,
                macro_json_path=args.macro_json,
                event_annotations_path=args.event_annotations,
                transport=transport,
                allow_network=args.allow_network,
                model=args.model,
                max_calls_per_day=args.max_calls_per_day,
            )
            if args.output_json is not None:
                _atomic_write_json(args.output_json, report)
            if args.as_json:
                print(json.dumps(report, ensure_ascii=False, sort_keys=True))
            else:
                print(render_stage4_summary(report))
            return 0
    except Invalid as exc:
        print(json.dumps({"status": "ERROR", "error": str(exc)}, ensure_ascii=False, sort_keys=True))
        return 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
