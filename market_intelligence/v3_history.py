"""Segmented historical backfill, V2->V3 read-only import, and gap diagnostics for V3 Stage 1."""

from __future__ import annotations

import argparse
import csv
from datetime import date
from decimal import Decimal
import json
from pathlib import Path
from typing import Any, Sequence

from .models import Invalid, stamp, text, utc_now
from .v2_contracts import load_v2_taxonomy
from .v2_event_store import TradingCalendar
from .v2_market_ingest import decimal_to_str
from .v3_calendar import load_v3_calendar
from .v3_contracts import load_v3_extension_contract
from .v3_market_collect import collect_market_day
from .v3_market_store import ALLOWED_RECORD_KINDS, V3MarketStore
from .v3_transport import default_v3_data_dir, external_v3_dir, normalize_utc_key, parse_json_bytes_strict

DEFAULT_CAPACITY_HEADROOM_RATIO = 0.85


def _parse_iso_date(val: Any, label: str = "date") -> str:
    if type(val) is not str or len(val) != 10:
        raise Invalid(f"invalid_{label}")
    try:
        parsed = date.fromisoformat(val)
    except ValueError as exc:
        raise Invalid(f"invalid_{label}") from exc
    if parsed.isoformat() != val:
        raise Invalid(f"invalid_{label}")
    return val


def backfill_market_history(
    *,
    store: V3MarketStore,
    trade_dates: Sequence[str],
    record_kind: str = "formal",
    received_at_utc: str | None = None,
    allow_network: bool = False,
    transport=None,
    akshare_python: str | Path | None = None,
    akshare_runner=None,
    local_table_by_date: dict[str, str | Path] | None = None,
    calendar: TradingCalendar | None = None,
    max_utilization_ratio: float = DEFAULT_CAPACITY_HEADROOM_RATIO,
) -> dict[str, Any]:
    """Run bounded segmented backfill marked origin_kind='historical_backfill' with capacity guard."""
    if type(allow_network) is not bool:
        raise Invalid("allow_network_must_be_bool")
    if record_kind not in ALLOWED_RECORD_KINDS:
        raise Invalid(f"invalid_record_kind:{record_kind}")
    if not 0.1 <= float(max_utilization_ratio) <= 0.98:
        raise Invalid("invalid_capacity_headroom_ratio")
    cal = calendar if calendar is not None else load_v3_calendar()
    cutoff_utc = normalize_utc_key(received_at_utc) if received_at_utc is not None else None
    run_stamp = (cutoff_utc or stamp(store.clock()))[:10]

    results: list[dict[str, Any]] = []
    stopped_reason: str | None = None
    for raw_td in trade_dates:
        td = _parse_iso_date(raw_td, "trade_date")
        stats = store.storage_stats()
        if stats["utilization_ratio"] >= float(max_utilization_ratio):
            stopped_reason = f"capacity_headroom_reached:{stats['utilization_ratio']}"
            break
        if not cal.is_trading_day(td):
            results.append({"trade_date": td, "status": "skipped_non_trading_day"})
            continue
        local_path = (local_table_by_date or {}).get(td)
        res = collect_market_day(
            trade_date=td,
            store=store,
            as_of_utc=cutoff_utc,
            run_id=f"v3-backfill-{td}-{record_kind}-{run_stamp}",
            record_kind=record_kind,
            origin_kind="historical_backfill",
            allow_network=allow_network,
            transport=transport,
            akshare_python=akshare_python,
            akshare_runner=akshare_runner,
            local_table_path=local_path,
        )
        results.append({"trade_date": td, "status": res["status"], "batches": len(res["batches"])})

    return {
        "status": "OK" if stopped_reason is None else "PARTIAL_CAPACITY_STOP",
        "origin_kind": "historical_backfill",
        "record_kind": record_kind,
        "stopped_reason": stopped_reason,
        "results": results,
        "storage": store.storage_stats(),
    }


def import_local_history_json(
    *,
    store: V3MarketStore,
    json_path: str | Path,
    record_kind: str = "formal",
    received_at_utc: str | None = None,
) -> dict[str, Any]:
    """Import multi-domain historical records (OHLC/PE·PB/dated constituents/flow/macro) from JSON."""
    if record_kind not in ALLOWED_RECORD_KINDS:
        raise Invalid(f"invalid_record_kind:{record_kind}")
    p = Path(json_path)
    if not p.is_file():
        raise Invalid(f"history_json_not_found:{p}")
    doc = parse_json_bytes_strict(p.read_bytes(), parse_decimal=False)
    if not isinstance(doc, dict):
        raise Invalid("history_json_must_be_object")
    if doc.get("record_kind") is not None and (
        type(doc["record_kind"]) is not str or doc["record_kind"] != record_kind
    ):
        raise Invalid(f"history_json_record_kind_mismatch:{doc['record_kind']}:{record_kind}")
    if doc.get("origin_kind") is not None and (
        type(doc["origin_kind"]) is not str or doc["origin_kind"] != "historical_backfill"
    ):
        raise Invalid(f"history_json_forbids_origin_kind:{doc['origin_kind']}")
    if doc.get("backfill_with_current_constituents", False) is not False:
        raise Invalid("forbid_current_constituent_backfill")

    ext = load_v3_extension_contract()
    floor = str(ext.data_sources["taxonomy_history_effective_from"])
    doc_rec_utc = normalize_utc_key(doc["received_at"]) if doc.get("received_at") is not None else None
    param_rec_utc = normalize_utc_key(received_at_utc) if received_at_utc is not None else None
    if param_rec_utc is not None and doc_rec_utc is not None and param_rec_utc < doc_rec_utc:
        raise Invalid("history_json_received_at_backdate_forbidden")
    rec_iso = param_rec_utc or doc_rec_utc or normalize_utc_key(stamp(store.clock()))
    pending_payloads: list[dict[str, Any]] = []

    for row in doc.get("daily_batches", ()):
        if not isinstance(row, dict):
            raise Invalid("invalid_history_daily_batch")
        if row.get("record_kind") is not None and (
            type(row["record_kind"]) is not str or row["record_kind"] != record_kind
        ):
            raise Invalid(f"history_json_record_kind_mismatch:{row['record_kind']}:{record_kind}")
        if row.get("backfill_with_current_constituents", False) is not False:
            raise Invalid("forbid_current_constituent_backfill")
        if row.get("supersedes_batch_id") is not None:
            raise Invalid("history_json_forbids_supersedes_batch_id")
        td = _parse_iso_date(row.get("trade_date"), "trade_date")
        raw_origin = row.get("origin_kind")
        if raw_origin is not None and (type(raw_origin) is not str or raw_origin != "historical_backfill"):
            raise Invalid(f"history_json_forbids_origin_kind:{raw_origin}")
        ms_obj = row.get("market_summary")
        if isinstance(ms_obj, dict):
            if ms_obj.get("trade_date") is not None and _parse_iso_date(ms_obj.get("trade_date"), "market_summary_trade_date") != td:
                raise Invalid("history_json_row_trade_date_mismatch")
            if ms_obj.get("record_kind") is not None and (
                type(ms_obj["record_kind"]) is not str or ms_obj["record_kind"] != record_kind
            ):
                raise Invalid("history_json_row_record_kind_mismatch")
            if ms_obj.get("origin_kind") is not None and (
                type(ms_obj["origin_kind"]) is not str or ms_obj["origin_kind"] != "historical_backfill"
            ):
                raise Invalid("history_json_forbids_origin_kind")
        row_rec_iso = rec_iso
        if row.get("received_at") is not None:
            r_rec = normalize_utc_key(row["received_at"])
            if param_rec_utc is not None and param_rec_utc < r_rec:
                raise Invalid("history_json_received_at_backdate_forbidden")
            if doc_rec_utc is not None and doc_rec_utc < r_rec:
                raise Invalid("history_json_received_at_backdate_forbidden")
            row_rec_iso = max(rec_iso, r_rec) if param_rec_utc is not None else r_rec
        if isinstance(ms_obj, dict) and ms_obj.get("received_at") is not None:
            if row_rec_iso < normalize_utc_key(ms_obj["received_at"]):
                raise Invalid("history_json_row_received_at_backdate_forbidden")
        for section in ("benchmarks", "sectors", "constituents", "flows"):
            for item in row.get(section) or ():
                if not isinstance(item, dict):
                    raise Invalid(f"invalid_history_{section}_row")
                if item.get("trade_date") is not None:
                    if _parse_iso_date(item.get("trade_date"), f"{section}_trade_date") != td:
                        raise Invalid("history_json_row_trade_date_mismatch")
                if item.get("record_kind") is not None and (
                    type(item["record_kind"]) is not str or item["record_kind"] != record_kind
                ):
                    raise Invalid("history_json_row_record_kind_mismatch")
                if item.get("origin_kind") is not None and (
                    type(item["origin_kind"]) is not str or item["origin_kind"] != "historical_backfill"
                ):
                    raise Invalid("history_json_forbids_origin_kind")
                if item.get("received_at") is not None and row_rec_iso < normalize_utc_key(item["received_at"]):
                    raise Invalid("history_json_row_received_at_backdate_forbidden")
        for m_row in row.get("macro_observations") or ():
            if not isinstance(m_row, dict):
                raise Invalid("invalid_history_macro_observation")
            _ = normalize_utc_key(text(m_row.get("released_at"), "released_at", 64).strip())
            if m_row.get("record_kind") is not None and (
                type(m_row["record_kind"]) is not str or m_row["record_kind"] != record_kind
            ):
                raise Invalid("history_json_row_record_kind_mismatch")
            if m_row.get("origin_kind") is not None and (
                type(m_row["origin_kind"]) is not str or m_row["origin_kind"] != "historical_backfill"
            ):
                raise Invalid("history_json_forbids_origin_kind")
            if m_row.get("received_at") is not None:
                m_rec_utc = normalize_utc_key(m_row["received_at"])
                if row_rec_iso < m_rec_utc:
                    raise Invalid("history_json_macro_received_at_backdate_forbidden")
        for c in row.get("constituents", ()):
            eff_from = _parse_iso_date(c.get("effective_from"), "effective_from")
            if eff_from < floor:
                raise Invalid(f"constituent_before_taxonomy_history_floor:{eff_from}")
        dom = str(row.get("domain", "core_daily"))
        run_id = str(row.get("run_id") or f"v3-hist-json:{record_kind}:{dom}:{td}")
        pending_payloads.append(
            {
                **row,
                "run_id": run_id,
                "record_kind": record_kind,
                "origin_kind": "historical_backfill",
                "domain": dom,
                "provider_id": str(row.get("provider_id", "local_daily_table")),
                "source_id": str(row.get("source_id", "local_history_json")),
                "source_license": str(row.get("source_license", "personal_local_table")),
                "received_at": row_rec_iso,
            }
        )

    macro_rows = list(doc.get("macro_observations") or ())
    if macro_rows:
        macro_batch_rec = rec_iso
        for m_row in macro_rows:
            if not isinstance(m_row, dict):
                raise Invalid("invalid_history_macro_observation")
            _ = normalize_utc_key(text(m_row.get("released_at"), "released_at", 64).strip())
            if m_row.get("record_kind") is not None and (
                type(m_row["record_kind"]) is not str or m_row["record_kind"] != record_kind
            ):
                raise Invalid("history_json_row_record_kind_mismatch")
            if m_row.get("origin_kind") is not None and (
                type(m_row["origin_kind"]) is not str or m_row["origin_kind"] != "historical_backfill"
            ):
                raise Invalid("history_json_forbids_origin_kind")
            if m_row.get("received_at") is not None:
                m_rec_utc = normalize_utc_key(m_row["received_at"])
                if macro_batch_rec < m_rec_utc:
                    raise Invalid("history_json_macro_received_at_backdate_forbidden")
        td_macro = _parse_iso_date(
            doc.get("trade_date") or macro_rows[-1].get("observation_date"),
            "trade_date",
        )
        pending_payloads.append(
            {
                "run_id": f"v3-hist-macro:{record_kind}:{p.name}",
                "record_kind": record_kind,
                "origin_kind": "historical_backfill",
                "domain": "macro",
                "provider_id": "local_daily_table",
                "source_id": "local_macro_json",
                "source_license": "personal_local_table",
                "trade_date": td_macro,
                "received_at": macro_batch_rec,
                "macro_observations": macro_rows,
            }
        )

    results = store.ingest_domain_batches_atomic(pending_payloads)
    batches_written = sum(1 for res in results if res.get("written"))

    return {
        "status": "OK",
        "batches_written": batches_written,
        "storage": store.storage_stats(),
    }


def import_local_macro_csv(
    *,
    store: V3MarketStore,
    csv_path: str | Path,
    record_kind: str = "formal",
    received_at_utc: str | None = None,
) -> dict[str, Any]:
    """Import macro CSV rows requiring explicit released_at timestamps to prevent future leakage."""
    if record_kind not in ALLOWED_RECORD_KINDS:
        raise Invalid(f"invalid_record_kind:{record_kind}")
    p = Path(csv_path)
    if not p.is_file():
        raise Invalid(f"macro_csv_not_found:{p}")
    rec_iso = normalize_utc_key(received_at_utc or stamp(store.clock()))
    required_cols = {"series_id", "region", "period_key", "observation_date", "value", "unit", "released_at"}
    rows: list[dict[str, Any]] = []
    with p.open("r", encoding="utf-8-sig", newline="") as fh:
        raw_reader = csv.reader(fh)
        header_row = next(raw_reader, None)
        if header_row is None:
            return {"status": "EMPTY", "written": False, "count": 0}
        headers = [h.strip() for h in header_row]
        if len(headers) != len(set(headers)):
            raise Invalid("macro_csv_duplicate_header_columns")
        if not required_cols.issubset(set(headers)):
            raise Invalid("macro_csv_missing_required_columns")
        for raw_vals in raw_reader:
            if not raw_vals:
                continue
            if len(raw_vals) != len(headers):
                raise Invalid("macro_csv_row_column_count_mismatch")
            r = dict(zip(headers, raw_vals))
            if r.get("record_kind") and r["record_kind"].strip() != record_kind:
                raise Invalid("macro_csv_record_kind_mismatch")
            if r.get("origin_kind") and r["origin_kind"].strip() != "historical_backfill":
                raise Invalid("macro_csv_origin_kind_mismatch")
            val_dec = Decimal(str(r["value"]).strip())
            if not val_dec.is_finite():
                raise Invalid("nonfinite_macro_value")
            rel_raw = text(r["released_at"], "released_at", 64).strip()
            _ = normalize_utc_key(rel_raw)
            if r.get("received_at"):
                row_rec = normalize_utc_key(text(r["received_at"], "received_at", 64).strip())
                if rec_iso < row_rec:
                    raise Invalid("macro_csv_received_at_backdate_forbidden")
            rows.append(
                {
                    "series_id": text(r["series_id"], "series_id", 64).strip(),
                    "region": text(r["region"], "region", 16).strip(),
                    "period_key": text(r["period_key"], "period_key", 32).strip(),
                    "observation_date": _parse_iso_date(r["observation_date"].strip(), "observation_date"),
                    "value": decimal_to_str(val_dec),
                    "unit": text(r["unit"], "unit", 32).strip(),
                    "released_at": rel_raw,
                    "source_id": (r.get("source_id") or "local_macro_csv").strip(),
                    "source_license": (r.get("source_license") or "personal_local_table").strip(),
                }
            )
    if not rows:
        return {"status": "EMPTY", "written": False, "count": 0}
    res = store.ingest_domain_batch(
        {
            "run_id": f"v3-macro-csv:{record_kind}:{p.name}",
            "record_kind": record_kind,
            "origin_kind": "historical_backfill",
            "domain": "macro",
            "provider_id": "local_daily_table",
            "source_id": "local_macro_csv",
            "source_license": "personal_local_table",
            "trade_date": rows[-1]["observation_date"],
            "received_at": rec_iso,
            "macro_observations": rows,
        }
    )
    return {"status": res["status"], "written": res["written"], "count": len(rows)}


def history_gap_report(
    store: V3MarketStore,
    calendar: TradingCalendar,
    start_date: str,
    end_date: str,
    *,
    record_kind: str = "formal",
    as_of_utc: str | None = None,
) -> dict[str, Any]:
    """Compute missing trading days and multi-dimensional coverage metrics from effective active snapshots."""
    sd = _parse_iso_date(start_date, "start_date")
    ed = _parse_iso_date(end_date, "end_date")
    if sd > ed:
        raise Invalid("gap_report_start_after_end")
    if not calendar.covers_range(sd, ed):
        raise Invalid("calendar_gap_in_requested_range")
    cutoff = normalize_utc_key(as_of_utc) if as_of_utc is not None else "9999-12-30T23:59:59.999999Z"

    expected_days = sorted(d for d in calendar.trading_days if sd <= d <= ed)
    missing_core_days: list[str] = []
    core_present = 0
    val_present = 0
    ohlc_present = 0
    const_present = 0
    flow_present = 0

    for d in expected_days:
        snap = store.load_market_snapshot_as_of(
            d,
            cutoff,
            record_kind=record_kind,
            allow_backfill_replay=(as_of_utc is None),
        )
        if snap is None:
            missing_core_days.append(d)
            continue
        if "core_daily" in snap["domains"]:
            core_present += 1
        else:
            missing_core_days.append(d)
        if any(s["valuation_status"] == "obtained" for s in snap["sectors"]):
            val_present += 1
        if any(s["ohlc_status"] == "obtained" for s in snap["sectors"]) or any(
            b["ohlc_status"] == "obtained" for b in snap["benchmarks"]
        ):
            ohlc_present += 1
        if snap["constituents"]:
            const_present += 1
        if any(f["status"] == "obtained" for f in snap["flows"]):
            flow_present += 1

    return {
        "record_kind": record_kind,
        "start_date": sd,
        "end_date": ed,
        "as_of_utc": cutoff,
        "expected_trading_days": len(expected_days),
        "core_present_days": core_present,
        "missing_core_days": missing_core_days,
        "valuation_present_days": val_present,
        "ohlc_extended_present_days": ohlc_present,
        "constituents_present_days": const_present,
        "flow_present_days": flow_present,
        "storage": store.storage_stats(),
    }


def _cli(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="V3 Stage 1 history & migration utilities")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_v2 = sub.add_parser("import-v2", help="Read-only one-way import from V2 market SQLite")
    p_v2.add_argument("--v2-db", required=True)
    p_v2.add_argument("--data-dir", default=str(default_v3_data_dir()))
    p_v2.add_argument("--record-kind", default="formal", choices=sorted(ALLOWED_RECORD_KINDS))
    p_v2.add_argument("--received-at", default=None)

    p_gap = sub.add_parser("gap-report", help="Generate trading-day coverage gap report")
    p_gap.add_argument("--start-date", required=True)
    p_gap.add_argument("--end-date", required=True)
    p_gap.add_argument("--data-dir", default=str(default_v3_data_dir()))
    p_gap.add_argument("--record-kind", default="formal", choices=sorted(ALLOWED_RECORD_KINDS))

    args = parser.parse_args(argv)
    root = external_v3_dir(args.data_dir)
    with V3MarketStore(root / "v3_market.sqlite3") as mstore:
        if args.cmd == "import-v2":
            out = mstore.import_from_v2_market_db(
                args.v2_db,
                record_kind=args.record_kind,
                received_at_override=args.received_at,
            )
        elif args.cmd == "gap-report":
            cal = load_v3_calendar()
            out = history_gap_report(
                mstore,
                cal,
                args.start_date,
                args.end_date,
                record_kind=args.record_kind,
            )
        else:
            return 1
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    return _cli(argv)


if __name__ == "__main__":
    raise SystemExit(main())
