"""Bounded non-CI source probe ledger, pinned HTTPS fetcher, and sanitized receipt CLI."""

from __future__ import annotations

import argparse
from contextlib import closing
from datetime import timedelta, timezone
import http.client
import json
import os
from pathlib import Path
import re
import socket
import sqlite3
import sys
import threading
import time
import uuid
from typing import Any, Callable, Sequence

from . import daily_live
from .models import Invalid, stamp, text, utc_now
from .multi_source_fetch import _PinnedHTTPS, _read_bounded_response, _remaining, _resolve_public
from .store import STORE_LIMIT, external_path
from .v2_contracts import load_v2_contract, load_v2_taxonomy
from .v2_event_store import V2EventStore
from .v2_market_store import V2MarketStore
from .v2_source_adapters import (
    ALLOWED_V2_HOSTS,
    ENDPOINT_DEFINITIONS,
    MARKET_CANDIDATE_SOURCES,
    NEW_NEWS_SOURCES,
    MarketSourceParseResult,
    NewsSourceParseResult,
    build_endpoint_request,
    parse_eastmoney_fast_news,
    parse_eastmoney_market_board,
    parse_sina_7x24_finance,
    parse_swsresearch_sw_l1,
    parse_wallstreetcn_lives,
)

OPERATION_ID = "v2-pr3-source-probe-v1"
APPLICATION_ID = 0x56325033  # "V2P3"
SCHEMA_VERSION = 1
MAX_TOTAL_REQUESTS = 10
PER_ENDPOINT_MAX_ATTEMPTS = 2
TIMEOUT_SECONDS = 15

_LIVE_DISPATCH_TOKEN = object()
_CI_ENV_VARS = (
    "CI",
    "GITHUB_ACTIONS",
    "GITLAB_CI",
    "BUILDKITE",
    "JENKINS_URL",
    "TF_BUILD",
)
_SHANGHAI_OFFSET = timezone(timedelta(hours=8))

SCHEMA = f"""
CREATE TABLE v2_probe_attempts (
    attempt_id TEXT PRIMARY KEY,
    operation_id TEXT NOT NULL,
    source_id TEXT NOT NULL,
    endpoint_id TEXT NOT NULL,
    attempt_num INTEGER NOT NULL,
    reserved_at TEXT NOT NULL,
    http_status INTEGER,
    outcome TEXT NOT NULL,
    failure_reason TEXT,
    finished_at TEXT
);
CREATE INDEX idx_v2_probe_ep ON v2_probe_attempts(endpoint_id, attempt_num);

PRAGMA user_version={SCHEMA_VERSION};
PRAGMA application_id={APPLICATION_ID};
"""


def _check_probe_environment() -> None:
    daily_live._check_live_environment()
    for var in _CI_ENV_VARS:
        if os.environ.get(var, "").strip():
            raise Invalid("network_dispatch_forbidden_in_ci")


def _schema_signature(conn: sqlite3.Connection) -> list[tuple[Any, ...]]:
    return conn.execute(
        "SELECT type,name,tbl_name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name"
    ).fetchall()


def _verify_existing_journal(path: Path) -> bool:
    if not path.exists() or path.stat().st_size == 0:
        return False
    sidecars = [Path(str(path) + suffix) for suffix in ("-journal", "-wal", "-shm")]
    if sum(p.stat().st_size for p in (path, *sidecars) if p.exists()) > STORE_LIMIT:
        raise Invalid("store size limit")
    try:
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as existing:
            if (
                existing.execute("PRAGMA user_version").fetchone()[0] != SCHEMA_VERSION
                or existing.execute("PRAGMA application_id").fetchone()[0] != APPLICATION_ID
            ):
                raise Invalid("unrelated or unsupported existing v2 probe journal")
            with closing(sqlite3.connect(":memory:")) as ref:
                ref.executescript(SCHEMA)
                if _schema_signature(existing) != _schema_signature(ref):
                    raise Invalid("existing v2 probe journal schema mismatch")
            if existing.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                raise Invalid("existing v2 probe journal integrity failure")
    except sqlite3.Error as exc:
        raise Invalid("existing v2 probe journal cannot be safely opened") from exc
    return True


class V2ProbeJournal:
    """Durable external SQLite journal capping global and per-endpoint HTTP attempts."""

    def __init__(self, path: str | Path):
        self.path = external_path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        exists = _verify_existing_journal(self.path)
        self.db = sqlite3.connect(self.path, timeout=5, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("PRAGMA journal_mode=WAL")
        if not exists:
            self.db.executescript(SCHEMA)

    def close(self) -> None:
        self.db.close()

    def __enter__(self) -> V2ProbeJournal:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def total_attempts(self) -> int:
        return int(self.db.execute("SELECT COUNT(*) FROM v2_probe_attempts").fetchone()[0])

    def endpoint_attempts(self, endpoint_id: str) -> int:
        return int(
            self.db.execute(
                "SELECT COUNT(*) FROM v2_probe_attempts WHERE endpoint_id = ?",
                (endpoint_id,),
            ).fetchone()[0]
        )

    def reserve_attempt(
        self,
        *,
        operation_id: str,
        source_id: str,
        endpoint_id: str,
        attempt_num: int,
    ) -> str:
        attempt_id = str(uuid.uuid4())
        now_iso = stamp(utc_now())
        self.db.execute("BEGIN IMMEDIATE")
        try:
            total = self.total_attempts()
            if total >= MAX_TOTAL_REQUESTS:
                raise Invalid("probe_global_budget_exceeded")
            ep_count = self.endpoint_attempts(endpoint_id)
            if ep_count >= PER_ENDPOINT_MAX_ATTEMPTS:
                raise Invalid(f"probe_endpoint_budget_exceeded:{endpoint_id}")
            self.db.execute(
                """
                INSERT INTO v2_probe_attempts (
                    attempt_id, operation_id, source_id, endpoint_id, attempt_num,
                    reserved_at, http_status, outcome, failure_reason, finished_at
                ) VALUES (?, ?, ?, ?, ?, ?, NULL, 'RESERVED', NULL, NULL)
                """,
                (attempt_id, operation_id, source_id, endpoint_id, attempt_num, now_iso),
            )
            self.db.execute("COMMIT")
            return attempt_id
        except Exception:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    def settle_attempt(
        self,
        attempt_id: str,
        *,
        http_status: int | None,
        outcome: str,
        failure_reason: str | None = None,
    ) -> None:
        now_iso = stamp(utc_now())
        self.db.execute("BEGIN IMMEDIATE")
        try:
            self.db.execute(
                """
                UPDATE v2_probe_attempts
                SET http_status = ?, outcome = ?, failure_reason = ?, finished_at = ?
                WHERE attempt_id = ?
                """,
                (http_status, outcome, failure_reason, now_iso, attempt_id),
            )
            self.db.execute("COMMIT")
        except Exception:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    def list_attempts(self) -> list[dict[str, Any]]:
        rows = self.db.execute(
            "SELECT * FROM v2_probe_attempts ORDER BY reserved_at ASC, attempt_id ASC"
        ).fetchall()
        return [
            {
                "endpoint_id": r["endpoint_id"],
                "source_id": r["source_id"],
                "attempt_num": int(r["attempt_num"]),
                "http_status": r["http_status"],
                "outcome": r["outcome"],
                "failure_reason": r["failure_reason"],
            }
            for r in rows
        ]


def _pinned_https_transport(
    request: dict[str, Any],
    *,
    _token: object = None,
) -> tuple[int, dict[str, str], bytes]:
    if _token is not _LIVE_DISPATCH_TOKEN:
        raise Invalid("direct_live_transport_forbidden")
    _check_probe_environment()
    host = request.get("host")
    if (
        host not in ALLOWED_V2_HOSTS
        or request.get("port") != 443
        or request.get("redirect") is not False
        or request.get("method") != "GET"
    ):
        raise Invalid("invalid_probe_request")

    deadline = time.monotonic() + TIMEOUT_SECONDS
    address = _resolve_public(host, deadline)[0]
    connection = _PinnedHTTPS(host, address, deadline)
    connection.debuglevel = 0
    timer = None
    try:
        connection.connect()
        tls_socket = connection.sock

        def stop_io() -> None:
            try:
                tls_socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

        timer = threading.Timer(_remaining(deadline), stop_io)
        timer.daemon = True
        timer.start()
        connection.request("GET", request["path"], body=None, headers=request["headers"])
        response = connection.getresponse()
        headers = {k: v for k, v in response.getheaders()}
        body = _read_bounded_response(response, deadline)
        return response.status, headers, body
    finally:
        if timer is not None:
            timer.cancel()
        connection.close()


def _extract_http_body(response: tuple[int, dict[str, str], bytes]) -> tuple[int, bytes]:
    if type(response) is not tuple or len(response) != 3:
        raise Invalid("invalid_http_response")
    status, headers, body = response
    if (
        type(status) is not int
        or not 100 <= status <= 599
        or type(headers) is not dict
        or not all(type(k) is str and type(v) is str for k, v in headers.items())
    ):
        raise Invalid("invalid_http_response")
    if 300 <= status < 400:
        raise Invalid(f"http_redirect_{status}")
    if status != 200:
        raise Invalid(f"http_status_{status}")
    encs = [v.strip().lower() for k, v in headers.items() if k.lower() == "content-encoding"]
    if len(encs) > 1:
        raise Invalid("invalid_http_response")
    decoded = daily_live._decode_body(body, encs[0] if encs else "identity")
    return status, decoded


def _fetch_endpoint_with_retry(
    journal: V2ProbeJournal,
    endpoint_id: str,
    *,
    allow_network: bool,
    transport: Callable[..., tuple[int, dict[str, str], bytes]] | None,
) -> tuple[bytes | None, int | None, str | None]:
    if not allow_network:
        raise Invalid("network_dispatch_forbidden")
    _check_probe_environment()

    source_id = ENDPOINT_DEFINITIONS[endpoint_id]["source_id"]
    last_status: int | None = None
    last_error: str | None = None

    for attempt_num in range(1, PER_ENDPOINT_MAX_ATTEMPTS + 1):
        if journal.total_attempts() >= MAX_TOTAL_REQUESTS:
            last_error = last_error or "probe_global_budget_exceeded"
            break
        req = build_endpoint_request(endpoint_id, attempt_num)
        if req["host"] not in ALLOWED_V2_HOSTS or req["port"] != 443 or req["redirect"] is not False:
            raise Invalid("invalid_probe_request")

        attempt_id = journal.reserve_attempt(
            operation_id=OPERATION_ID,
            source_id=source_id,
            endpoint_id=endpoint_id,
            attempt_num=attempt_num,
        )
        try:
            if transport is None:
                raw_resp = _pinned_https_transport(req, _token=_LIVE_DISPATCH_TOKEN)
            else:
                raw_resp = transport(req)
            status, decoded = _extract_http_body(raw_resp)
            journal.settle_attempt(attempt_id, http_status=status, outcome="HTTP_200")
            return decoded, status, None
        except Exception as exc:
            err_code = str(exc)[:120] or exc.__class__.__name__
            m = re.search(r"http_(?:status|redirect)_(\d{3})", err_code)
            last_status = int(m.group(1)) if m else None
            last_error = err_code
            journal.settle_attempt(
                attempt_id,
                http_status=last_status,
                outcome="FAILED",
                failure_reason=err_code,
            )
    return None, last_status, last_error


def assert_receipt_sanitized(receipt: dict[str, Any]) -> None:
    """Enforce zero raw URLs, local checkout paths, titles, or secrets in public receipt JSON."""
    serialized = json.dumps(receipt, ensure_ascii=False, sort_keys=True)
    forbidden_patterns = (
        re.compile(r"https?://", re.IGNORECASE),
        re.compile(r"C:\\\\?Users|/home/|/Users/", re.IGNORECASE),
        re.compile(r"sk-[A-Za-z0-9]{16,}"),
    )
    for pat in forbidden_patterns:
        if pat.search(serialized):
            raise Invalid(f"unsanitized_receipt_pattern:{pat.pattern}")


def _summarize_market_result(
    res: MarketSourceParseResult | None,
    *,
    http_status: int | None,
    transport_error: str | None,
) -> dict[str, Any]:
    if res is None:
        return {
            "status": "TRANSPORT_FAILED",
            "qualified_for_v2": False,
            "http_status": http_status,
            "failure_code": transport_error or "transport_failed",
            "trade_date": None,
            "has_benchmark_closes": False,
            "benchmark_count": 0,
            "has_full_market_turnover": False,
            "total_raw_sectors": 0,
            "mapped_unique_sw_sectors": 0,
            "unmapped_sectors_count": 0,
            "duplicate_sw_collisions": 0,
            "has_sector_turnover": False,
            "has_explicit_unit": False,
        }
    return {
        "status": res.status,
        "qualified_for_v2": res.qualified_for_v2,
        "http_status": http_status,
        "failure_code": res.failure_code,
        "trade_date": res.trade_date,
        "has_benchmark_closes": res.has_benchmark_closes,
        "benchmark_count": res.benchmark_count,
        "has_full_market_turnover": res.has_full_market_turnover,
        "total_raw_sectors": res.total_raw_sectors,
        "mapped_unique_sw_sectors": res.mapped_unique_sw_sectors,
        "unmapped_sectors_count": res.unmapped_sectors_count,
        "duplicate_sw_collisions": res.duplicate_sw_collisions,
        "has_sector_turnover": res.has_sector_turnover,
        "has_explicit_unit": res.has_explicit_unit,
    }


def _summarize_news_result(
    res: NewsSourceParseResult | None,
    *,
    http_status: int | None,
    transport_error: str | None,
) -> dict[str, Any]:
    if res is None:
        return {
            "status": "TRANSPORT_FAILED",
            "http_status": http_status,
            "failure_code": transport_error or "transport_failed",
            "raw_item_count": 0,
            "accepted_count": 0,
            "rejected_count": 0,
            "timing_precision_counts": {"exact_day": 0, "date_range": 0, "deadline": 0, "unresolved": 0},
        }
    return {
        "status": res.status,
        "http_status": http_status,
        "failure_code": res.failure_code,
        "raw_item_count": res.raw_item_count,
        "accepted_count": res.accepted_count,
        "rejected_count": res.rejected_count,
        "timing_precision_counts": dict(res.timing_precision_counts),
    }


def run_source_probe(
    *,
    journal_path: str | Path,
    allow_network: bool = False,
    requested_date: str | None = None,
    market_db_path: str | Path | None = None,
    event_db_path: str | Path | None = None,
    transport: Callable[..., tuple[int, dict[str, str], bytes]] | None = None,
    operation_id: str = OPERATION_ID,
) -> dict[str, Any]:
    """Execute bounded <=10-request candidate source probe and return sanitized public receipt."""
    if not allow_network:
        raise Invalid("network_dispatch_forbidden")
    _check_probe_environment()

    contract = load_v2_contract()
    taxonomy = load_v2_taxonomy()
    if len(MARKET_CANDIDATE_SOURCES) > int(contract.stop_loss["max_candidate_market_sources"]):
        raise Invalid("market_candidate_count_exceeds_stop_loss")
    if len(NEW_NEWS_SOURCES) > int(contract.stop_loss["max_new_news_sources"]):
        raise Invalid("new_news_source_count_exceeds_stop_loss")

    req_date = requested_date or utc_now().astimezone(_SHANGHAI_OFFSET).date().isoformat()
    run_id = f"{operation_id}-{req_date}"

    market_summaries: dict[str, dict[str, Any]] = {}
    qualified_batches = []
    news_summaries: dict[str, dict[str, Any]] = {}
    collected_candidates = []

    with V2ProbeJournal(journal_path) as journal:
        # 1. Market Candidate 1: SWS Research L1
        sws_body, sws_status, sws_err = _fetch_endpoint_with_retry(
            journal, "swsresearch_sw_l1", allow_network=True, transport=transport
        )
        sws_res: MarketSourceParseResult | None = None
        if sws_body is not None:
            rec_iso = stamp(utc_now())
            try:
                sws_res = parse_swsresearch_sw_l1(
                    sws_body,
                    received_at=rec_iso,
                    requested_date=req_date,
                    run_id=f"{run_id}-sws",
                    taxonomy=taxonomy,
                    contract=contract,
                )
                if sws_res.batch is not None:
                    qualified_batches.append(sws_res.batch)
            except Invalid as exc:
                sws_err = str(exc)
        market_summaries["swsresearch_sw_l1"] = _summarize_market_result(
            sws_res, http_status=sws_status, transport_error=sws_err
        )

        # 2. Market Candidate 2: Eastmoney Benchmark + Board Pair
        em_bench_body, em_b_status, em_b_err = _fetch_endpoint_with_retry(
            journal, "eastmoney_benchmarks", allow_network=True, transport=transport
        )
        em_board_body, em_d_status, em_d_err = _fetch_endpoint_with_retry(
            journal, "eastmoney_boards", allow_network=True, transport=transport
        )
        em_res: MarketSourceParseResult | None = None
        if em_bench_body is not None and em_board_body is not None:
            try:
                em_res = parse_eastmoney_market_board(
                    em_bench_body, em_board_body, taxonomy=taxonomy
                )
            except Invalid as exc:
                em_d_err = str(exc)
        market_summaries["eastmoney_market_board"] = _summarize_market_result(
            em_res,
            http_status=em_d_status or em_b_status,
            transport_error=em_d_err or em_b_err,
        )

        # 3-5. Three Chinese high-timeliness news sources
        news_parsers = (
            ("sina_7x24_finance", parse_sina_7x24_finance),
            ("eastmoney_fast_news", parse_eastmoney_fast_news),
            ("wallstreetcn_lives", parse_wallstreetcn_lives),
        )
        for sid, parser_fn in news_parsers:
            body, n_status, n_err = _fetch_endpoint_with_retry(
                journal, sid, allow_network=True, transport=transport
            )
            n_res: NewsSourceParseResult | None = None
            if body is not None:
                rec_iso = stamp(utc_now())
                try:
                    n_res = parser_fn(body, received_at=rec_iso, run_id=f"{run_id}-{sid}", taxonomy=taxonomy)
                    if n_res.candidates:
                        collected_candidates.extend(n_res.candidates)
                except Invalid as exc:
                    n_err = str(exc)
            news_summaries[sid] = _summarize_news_result(
                n_res, http_status=n_status, transport_error=n_err
            )

        attempts = journal.list_attempts()
        total_requests = len(attempts)

    if qualified_batches and market_db_path is not None:
        with V2MarketStore(market_db_path, taxonomy=taxonomy) as m_store:
            for batch in qualified_batches:
                m_store.ingest_batch(batch)

    event_ingest_stats = None
    if collected_candidates and event_db_path is not None:
        with V2EventStore(event_db_path, contract=contract) as e_store:
            res = e_store.ingest_candidates(collected_candidates)
            event_ingest_stats = {
                "created_events": res["created_events"],
                "merged_evidence": res["merged_evidence"],
            }

    market_online_qualified = any(m["qualified_for_v2"] for m in market_summaries.values())
    market_stop_loss = not market_online_qualified
    verified_news = [sid for sid, ns in news_summaries.items() if ns["accepted_count"] > 0]

    receipt = {
        "schema_version": 1,
        "operation_id": operation_id,
        "requested_date": req_date,
        "observed_at_utc": stamp(utc_now()),
        "transport_mode": "pinned_https" if transport is None else "injected_test_transport",
        "max_total_requests": MAX_TOTAL_REQUESTS,
        "total_requests_used": total_requests,
        "stop_loss_evaluation": {
            "market_online_qualified": market_online_qualified,
            "market_stop_loss_triggered": market_stop_loss,
            "market_fallback_route": "local_daily_table_import" if market_stop_loss else None,
            "stop_loss_reason": (
                "neither_candidate_delivered_qualified_sw_l1_turnover_and_date"
                if market_stop_loss
                else None
            ),
        },
        "market_candidates": market_summaries,
        "new_news_sources": news_summaries,
        "verified_new_news_sources": verified_news,
        "verified_new_news_count": len(verified_news),
        "event_ingest_summary": event_ingest_stats,
        "zero_raw_payloads_in_receipt": True,
        "zero_secrets_in_receipt": True,
        "llm_calls_executed": 0,
    }
    assert_receipt_sanitized(receipt)
    return receipt


def plan_probe() -> dict[str, Any]:
    """Return zero-request offline probe plan specification."""
    return {
        "operation_id": OPERATION_ID,
        "max_total_requests": MAX_TOTAL_REQUESTS,
        "per_endpoint_max_attempts": PER_ENDPOINT_MAX_ATTEMPTS,
        "market_candidates": list(MARKET_CANDIDATE_SOURCES),
        "new_news_sources": list(NEW_NEWS_SOURCES),
        "endpoints": sorted(ENDPOINT_DEFINITIONS.keys()),
        "requests_executed": 0,
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="v2_source_probe",
        description="V2 PR 3 bounded source probe CLI.",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("plan", help="Print offline probe plan without network calls.")

    pr = sub.add_parser("probe", help="Run bounded <=10-request non-CI probe.")
    pr.add_argument("--journal", required=True, help="External SQLite journal path outside checkout.")
    pr.add_argument("--receipt-out", default=None, help="Optional sanitized JSON receipt path.")
    pr.add_argument("--market-db", default=None)
    pr.add_argument("--event-db", default=None)
    pr.add_argument("--requested-date", default=None)
    pr.add_argument("--allow-network", action="store_true")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "plan":
            print(json.dumps(plan_probe(), ensure_ascii=False, indent=2, sort_keys=True))
            return 0
        if args.command == "probe":
            receipt = run_source_probe(
                journal_path=args.journal,
                allow_network=args.allow_network,
                requested_date=args.requested_date,
                market_db_path=args.market_db,
                event_db_path=args.event_db,
            )
            rendered = json.dumps(receipt, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
            if args.receipt_out:
                out_path = Path(args.receipt_out)
                out_path.parent.mkdir(parents=True, exist_ok=True)
                out_path.write_text(rendered, encoding="utf-8", newline="\n")
            print(rendered, end="")
            return 0
    except Invalid as exc:
        print(json.dumps({"status": "ERROR", "error": str(exc)}, ensure_ascii=False, sort_keys=True))
        return 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
