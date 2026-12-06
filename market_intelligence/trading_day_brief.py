"""Bounded trading-day capture and private, evidence-linked A-share brief."""

import argparse
from contextlib import closing
from decimal import Decimal, InvalidOperation
from functools import partial
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import sqlite3
import sys
import threading
import time
from urllib.parse import urlsplit

from . import daily_live as daily, data369_daily as archive, gemini_brief as gemini
from . import index_brief_369 as market, multi_source_fetch as fetch, multi_source_news as news
from . import research, sources, store
from .daily_live import _check_live_environment, _data_dir, _guard_key, _private_write, _require
from .gate import Calendar, Session
from .models import Invalid, MARKETS, digest, instant, stamp, utc_now
from .multi_source_fetch import _PinnedHTTPS, _read_bounded_response, _remaining, _resolve_public


MAX_TOTAL_REQUESTS = 7
ALLOWED_HOSTS = frozenset({"api.369.top", "www.cninfo.com.cn", "www.federalreserve.gov",
                           "www.hkex.com.hk", "nvidianews.nvidia.com"})
_NEWS = ("cninfo_disclosure", "fed_press", "hkex_news", "nvidia_ir")
_TARGETS = tuple(f"index:{s}" for s in market.REQUIRED_SYMBOLS) + tuple(f"core_news:{s}" for s in _NEWS)
_LIVE_TOKEN = object()
_PROVIDER_UNIT = "provider_raw_amount_unverified_unit"


def operation_id(latest_session):
    day = archive._date(latest_session)
    if day.weekday() >= 5:
        raise Invalid("non_trading_session")
    return f"daily-brief-{latest_session}-v1"


def _sessions(sessions):
    if not isinstance(sessions, (tuple, list)) or len(sessions) != 2:
        raise Invalid("invalid_window")
    sessions = tuple(sessions)
    for day in sessions:
        operation_id(day)
    return sessions


def _request(target, sessions, as_of, include_turnover):
    group, source = target.split(":")
    if group == "index":
        url = urlsplit(archive.request_url(source, sessions, as_of, include_turnover=include_turnover))
        request = dict(method="GET", host=url.hostname, path=f"{url.path}?{url.query}", body=None,
                       symbol=source, headers={"Accept": "application/json", "Accept-Encoding": "gzip"})
    else:
        request = fetch._request_for(source, 1, instant(as_of))
    return dict(request, target=target, source_id=source, port=443, redirect=False)


def plan_trading_day(sessions, *, as_of=None, include_turnover: bool = False) -> dict:
    """Describe a caller-supplied exchange window without consulting any external state."""
    sessions = _sessions(sessions)
    cutoff = sessions[-1] + "T16:00:00+08:00" if as_of is None else as_of
    requests = [_request(t, sessions, cutoff, include_turnover) for t in _TARGETS]
    return dict(operation_id=operation_id(sessions[-1]), sessions=list(sessions),
                as_of=stamp(instant(cutoff)), include_turnover=include_turnover,
                max_total_requests=MAX_TOTAL_REQUESTS, total_requests_used=0,
                targets=[{k: r[k] for k in ("target", "host", "method")} for r in requests])


def _https_transport(request, *, _token=None):
    """Send one reserved request. The validated public IP is also used for the TLS connection."""
    _require(_token is _LIVE_TOKEN, "direct_live_transport_forbidden")
    _check_live_environment()
    host = request["host"]
    _require(host in ALLOWED_HOSTS and request["port"] == 443 and request["redirect"] is False
             and (host == "api.369.top") == request["target"].startswith("index:"),
             "invalid_request_target")
    _require(host == "api.369.top" or "x-api-key" not in {k.lower() for k in request["headers"]},
             "invalid_request_target")
    deadline = time.monotonic() + daily.TIMEOUT_SECONDS
    address = _resolve_public(host, deadline)[0]
    connection = _PinnedHTTPS(host, address, deadline)
    connection.debuglevel = 0
    timer = None
    try:
        connection.connect()
        tls_socket = connection.sock

        def stop_io():
            try:
                tls_socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

        timer = threading.Timer(_remaining(deadline), stop_io)
        timer.daemon = True
        timer.start()
        connection.request(request["method"], request["path"], body=request["body"], headers=request["headers"])
        with connection.getresponse() as response:
            # Keep every wire value for reflection checks and reject ambiguous content encodings.
            headers = {name.lower(): ", ".join(response.headers.get_all(name)) for name in response.headers}
            body = _read_bounded_response(response, deadline) if response.status == 200 else b""
            _remaining(deadline)
            return response.status, headers, body
    finally:
        if timer is not None:
            timer.cancel()
        connection.close()


def _paths(directory, latest, mode, bls_source_db):
    root = Path(directory).absolute()
    op = operation_id(latest)
    candidates = dict(journal=root / (op + ".journal.json"), lock=root / (op + ".journal.json.lock"),
                      indices=root / f"daily_{latest}_indices.sqlite3", news=root / f"daily_{latest}_news.sqlite3")
    for name, ext in (("markdown", ".md"), ("json", ".json"), ("receipt", ".receipt.json")):
        candidates[name] = root / "daily_briefs" / (op + ext)
    # Check original components before resolving Windows short names or probing existing stores.
    paths = {name: store.external_path(path) for name, path in candidates.items()}
    root = paths["journal"].parent
    _require(".." not in Path(directory).parts and not any(
        p.lower().startswith(("p4firstdata", "p4livenews")) for p in root.parts), "protected_path")
    _require(not root.exists() or root.is_dir(), "invalid_data_dir")
    if mode == "offline_test":
        _require(not root.is_relative_to(_data_dir()), "offline_data_in_live_directory")
    source = store.external_path(root / "p4firstdata_news.sqlite3" if bls_source_db is None else bls_source_db)
    _require(source not in paths.values() and not any(source == Path(str(path) + suffix)
             for path in paths.values() for suffix in ("-journal", "-wal", "-shm")), "protected_path")
    _require(not source.name.lower().startswith(("p4firstdata", "p4livenews")) or
             source.name.lower() == "p4firstdata_news.sqlite3", "protected_path")
    return paths, source


def _allowed_result(target, status):
    # The historical parser vocabulary is shared; NVIDIA now has a daily core-news slot.
    legacy = "final_retry:nvidia_ir" if target == "core_news:nvidia_ir" else target
    return (status in ("captured", "capture_after_as_of") or
            (target.startswith("index:") and status == "invalid_turnover") or daily._allowed_failure(legacy, status))


def _read_journal(path, lock, binding):
    marker = lock.read(MAX_TOTAL_REQUESTS + 1)
    _require(marker == b"1" * len(marker) and len(marker) <= MAX_TOTAL_REQUESTS, "invalid_attempt_journal")
    if not path.exists():
        _require(not marker, "missing_attempt_journal")
        return {}
    try:
        with path.open("rb") as stream:
            data = stream.read(16_385)
        _require(len(data) <= 16_384, "invalid_attempt_journal")
        document = json.loads(data, object_pairs_hook=fetch._unique_fields)
        records = document.pop("records")
        _require(document == binding and type(records) is dict, "journal_binding_mismatch")
        # A crash after replacing the journal but before fsyncing the lock may leave it one ahead.
        _require(list(records) == list(_TARGETS[:len(records)])
                 and len(marker) <= len(records) <= len(marker) + 1, "invalid_attempt_journal")
        for target, record in records.items():
            _require(type(record) is dict and record.keys() == {"status", "recorded_at"}
                     and _allowed_result(target, record["status"])
                     and stamp(instant(record["recorded_at"])) == record["recorded_at"], "invalid_attempt_journal")
    except (KeyError, AttributeError, TypeError, ValueError, RecursionError):
        raise Invalid("invalid_attempt_journal") from None
    _mark_reserved(lock, len(records))
    return records


def _mark_reserved(lock, count):
    position = lock.seek(0, os.SEEK_END)
    if position < count:
        lock.write(b"1" * (count - position))
        lock.flush()
        os.fsync(lock.fileno())


def _save_journal(path, binding, records, key):
    document = {**binding, "records": records}
    _guard_key(document, key)
    _private_write(path, json.dumps(document, allow_nan=False).encode())


def _check_store_mode(db, mode):
    try:
        marker = db.execute("SELECT mode FROM daily_store_mode WHERE id=1").fetchone()
    except sqlite3.Error:
        marker = None
    _require(marker == (mode,), "store_transport_mode_mismatch")


def _open_dated_store(path, mode):
    if not path.exists():
        path.touch(mode=0o600, exist_ok=True)
    with closing(sqlite3.connect(store.external_path(path))) as db, db:
        if not db.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone():
            db.execute("CREATE TABLE daily_store_mode (id INTEGER PRIMARY KEY CHECK(id=1), mode TEXT NOT NULL)")
            db.execute("INSERT INTO daily_store_mode VALUES (1,?)", (mode,))
        _check_store_mode(db, mode)


def _amount_text(amount):
    if not amount:
        return "0"
    # Bound exponent expansion and preserve significant digits without Decimal context rounding.
    digits = amount.as_tuple().digits
    trailing = len(digits) - len("".join(map(str, digits)).rstrip("0"))
    if amount.adjusted() >= 32 or amount.as_tuple().exponent + trailing < -18:
        raise Invalid("invalid_turnover")
    return format(amount, "f").rstrip("0").rstrip(".") if amount.as_tuple().exponent < 0 else format(amount, "f")


def _official_record(record, latest):
    if record is None:
        return None
    try:
        fields = {"session", "market_scope", "value", "unit", "evidence_id", "source_label"}
        _require(type(record) is dict and record.keys() == fields and record["session"] == latest)
        for name in ("market_scope", "source_label", "unit"):
            value = research.safe_text(record[name], name, 120)
            _require(value == value.strip() and re.fullmatch(r"[\w ().,:·%（）%，、：–-]+", value))
        _require(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", record["evidence_id"]))
        token = record["value"]
        _require(type(token) is str and len(token) <= 96 and
                 re.fullmatch(r"[+]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?", token))
        number = Decimal(token)
        _require(number.is_finite() and number > 0)
        value = token if re.fullmatch(r"[0-9]{1,32}(?:\.[0-9]{1,18})?", token) else _amount_text(number)
        return dict(record, value=value)
    except (ValueError, TypeError, InvalidOperation):
        raise Invalid("invalid_official_turnover") from None


def _capture_index(db, symbol, body, sessions, captured, include_turnover, key):
    if include_turnover:
        diag, closes, amounts = archive.parse_archive_window_with_turnover(body, symbol, sessions, captured)
    else:
        diag, closes = archive.parse_archive_window(body, symbol, sessions, captured)
        amounts = {}
    if diag.status != "complete_window":
        return diag.status
    payload_hash = digest(body)
    bars = [market.IndexDailyBar(symbol, archive.SYMBOLS[symbol], MARKETS[symbol][0], day, closes[day],
                                 captured, captured, "live_observation", payload_hash) for day in sessions]
    turnover = {day: _amount_text(v) if v is not None else None for day, v in amounts.items()}
    _guard_key([vars(bar) for bar in bars], key)
    _guard_key(turnover, key)
    db.put_bars(bars)
    daily._save_private(db.db, symbol, turnover)
    return "captured"


def _capture_news(db, source, body, captured, key):
    if source == "nvidia_ir":
        rows, _scope, failure = daily._nvidia_items(body, captured)
        if failure:
            return failure
        _guard_key(rows, key)
        daily._save_private(db.db, source, rows)
    else:
        options = dict(retrieved_at=captured, run_mode="live_observation")
        if source == "cninfo_disclosure":
            diag, items = news.parse_cninfo_announcements(body, **options)
        else:
            diag, items = news.parse_source_rss(source, body, **options)
        if diag.status != "parsed":
            return diag.status
        _guard_key(vars(diag), key)
        _guard_key([vars(item) for item in items], key)
        db.put_items(items, diagnostic=diag)
        daily._save_private(db.db, source, vars(diag))
    return "captured"


def _dispatch(request, send, key):
    try:
        response = send(request)
        body = daily._response_body(response)
        _guard_key(response[1], key)
        _guard_key(body, key)
        if body is not response[2]:
            _guard_key(response[2], key)
        if key and b"\\" in body and body.lstrip().startswith((b"{", b"[")):
            # An escaped credential may be in a provider envelope field that the evidence parser ignores.
            try:
                decoded = json.loads(body)
            except ValueError:
                pass  # The source parser supplies its format-specific error.
            else:
                _guard_key(decoded, key)
        return body
    except TimeoutError:
        raise Invalid("timeout") from None
    except sources.TransportError as exc:
        raise Invalid(exc.args[0] if exc.args else "connection_error") from None
    except Invalid:
        raise
    except Exception:
        # Transport exceptions may include credentials, request URLs or raw publisher text.
        raise Invalid("connection_error") from None


def _collect_requests(paths, binding, records, lock, indices, news_db, sessions, cutoff, now,
                      include_turnover, transport, key):
    live = transport is None
    send = partial(_https_transport, _token=_LIVE_TOKEN) if live else transport
    for target in _TARGETS:
        if target in records:
            continue
        if live:
            _check_live_environment()
        request_time = stamp(now()) if live or cutoff is None else cutoff
        if live and cutoff is not None:
            _require(instant(request_time) <= instant(cutoff), "capture_after_as_of")
        request = _request(target, sessions, request_time, include_turnover)
        index = target.startswith("index:")
        if index and key:
            request["headers"]["X-API-Key"] = key
        records[target] = {"recorded_at": request_time, "status": "interrupted_or_in_progress"}
        _save_journal(paths["journal"], binding, records, key)
        _mark_reserved(lock, len(records))
        try:
            body = _dispatch(request, send, key)
            captured = stamp(now()) if live or cutoff is None else cutoff
            if live and cutoff is not None:
                _require(instant(captured) <= instant(cutoff), "capture_after_as_of")
            if index:
                status = _capture_index(indices, request["source_id"], body, sessions, captured, include_turnover, key)
            else:
                status = _capture_news(news_db, request["source_id"], body, captured, key)
        except (ValueError, RecursionError, OverflowError) as exc:
            status = exc.args[0] if isinstance(exc, Invalid) and exc.args else None
            if status == "direct_live_transport_forbidden":
                raise Invalid("direct_live_transport_forbidden") from None
            if not _allowed_result(target, status) or status == "captured":
                status = "invalid_http_response"
        else:
            records[target]["recorded_at"] = captured
        records[target]["status"] = status
        _save_journal(paths["journal"], binding, records, key)


def _market_result(indices, records, sessions, as_of):
    calendar = Calendar("daily-brief", tuple(
        Session(exchange, "Asia/Shanghai", day, day + "T15:00:00+08:00")
        for exchange in ("SSE", "SZSE") for day in sessions))
    bars = indices.load_window(sessions, run_mode="live_observation", as_of=as_of)
    eligible = [b for b in bars if records["index:" + b.symbol]["status"] == "captured"]
    result = market.evaluate_369_market(sessions, as_of, calendar, bars=eligible, run_mode="live_observation")
    summaries, amounts = {}, dict.fromkeys(market.REQUIRED_SYMBOLS)
    for row in result["benchmarks"]:
        symbol = row["symbol"]
        captured = records["index:" + symbol]["status"]
        obtained = row["status"] == "obtained"
        summaries[symbol] = dict(status=row["status"], obtained_cells=2 if obtained else 0,
                                 official_comparison=row["official_comparison"],
                                 failure_code=row["reason"] if captured == "captured" else captured)
        if obtained:
            amounts[symbol] = daily._load_private(indices.db, symbol).get(sessions[-1])
    return result, summaries, amounts


def _news_result(db, records, as_of, mode):
    items, outcomes = [], {}
    for source in _NEWS:
        status = records["core_news:" + source]["status"]
        fresh = []
        if status == "captured":
            if source == "nvidia_ir":
                rows = daily._load_private(db.db, source)
                fresh = [r for r in rows if r["item_url"].startswith(daily.NVIDIA_ALLOWED_PREFIXES)
                         and instant(r["published_at"]) <= instant(r["retrieved_at"]) <= instant(as_of)
                         and (instant(as_of) - instant(r["published_at"])).total_seconds() <= daily.FRESHNESS_SECONDS]
            else:
                assessed = daily._assess_news(db, (source,), as_of)
                fresh = assessed["fresh_items"]
            status = None if fresh else "assessment_failed"
        verified = "live_verified" if mode == "official_https" else "offline_verified"
        outcomes[source] = dict(status=verified if fresh else "failed", fresh_items=len(fresh), failure_code=status)
        items.extend(fresh)
    return items, outcomes


def _json_bytes(document):
    return (json.dumps(document, ensure_ascii=False, indent=2, allow_nan=False) + "\n").encode("utf-8")


def _macro_observations(document, as_of):
    if not isinstance(document, str) or len(document) > 32_768:
        raise Invalid("invalid_bls_evidence")
    try:
        records = json.loads(document)
    except (ValueError, RecursionError):
        raise Invalid("invalid_bls_evidence") from None
    if not isinstance(records, list):
        raise Invalid("invalid_bls_evidence")
    observations = {}
    fields = ("series_id", "year", "period", "periodName", "value")
    for row in records:
        if not isinstance(row, dict) or not all(isinstance(row.get(k), str) for k in fields):
            continue
        series, year, period, month, value = (row[k] for k in fields)
        if (series not in daily._BLS_SERIES or not re.fullmatch(r"[0-9]{4}", year)
                or not re.fullmatch(r"M(?:0[1-9]|1[0-2])", period)
                or month != daily._MONTH_NAMES[int(period[1:]) - 1]
                or not re.fullmatch(r"[+-]?[0-9]{1,20}(?:\.[0-9]{1,16})?", value)):
            continue
        if daily._fresh_bls_rows([row], as_of):
            observations.setdefault(series, {}).setdefault((year, period), set()).add(value)
    selected = []
    for series in daily._BLS_SERIES:
        if series not in observations:
            continue
        year, period = max(observations[series])
        values = observations[series][year, period]
        if len(values) == 1:
            selected.append(dict(series_id=series, year=year, period=period,
                                 periodName=daily._MONTH_NAMES[int(period[1:]) - 1],
                                 value=next(iter(values)), label_zh=gemini.BLS_CHINESE_LABELS[series],
                                 observation_month=f"{year}-{period[1:]}",
                                 evidence_id=f"macro:{series}:{year}-{period}"))
    return selected


def _reuse_macro(news_db, source_path, as_of, mode, key):
    """Freeze the optional monthly evidence alongside this day's other evidence."""
    news_db.execute("CREATE TABLE IF NOT EXISTS daily_evidence "
                    "(source TEXT PRIMARY KEY, document TEXT NOT NULL)")
    query = "SELECT substr(document, 1, 32769) FROM daily_evidence WHERE source='bls_macro'"
    row = news_db.execute(query).fetchone()
    if row is not None:
        chosen = _macro_observations(row[0], as_of)
        daily._guard_key(chosen, key)
        return chosen
    chosen = []
    if source_path is not None and source_path.exists():
        # Immutable reads need no sidecar files. An active WAL requires a normal read-only snapshot.
        uri = store.external_path(source_path).as_uri() + "?mode=ro"
        if not Path(str(source_path) + "-wal").exists():
            uri += "&immutable=1"
        try:
            with closing(sqlite3.connect(uri, uri=True)) as source:
                tables = {r[0] for r in source.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' "
                    "AND name IN ('daily_evidence','daily_store_mode')")}
                if "daily_evidence" in tables:
                    row = source.execute(query).fetchone()
                    if row is not None:
                        chosen = _macro_observations(row[0], as_of)
                    if chosen and mode == "official_https" and ("daily_store_mode" not in tables or source.execute(
                            "SELECT mode FROM daily_store_mode WHERE id=1").fetchone() != (mode,)):
                        raise Invalid("bls_store_transport_mode_mismatch")
        except sqlite3.Error:
            raise Invalid("invalid_bls_evidence") from None
    daily._guard_key(chosen, key)
    daily._save_private(news_db, "bls_macro", chosen)
    return chosen


def _render_brief(sessions, as_of, assessment, items, macro, turnover, mode):
    previous, latest = sessions
    benchmarks = assessment["benchmarks"]
    if assessment["market_status"] != "PASS" or any(
        r["status"] != "obtained" or r["official_comparison"] == "MISMATCH" for r in benchmarks
    ):
        raise Invalid("market_evidence_blocked")
    benchmarks = [dict(r, evidence_id=f"index:{r['symbol']}:{previous}:{latest}") for r in benchmarks]
    items = sorted(items, key=lambda r: (news.CATEGORY_ORDER.index(r["category"]),
                                         -news._utc_us(r["published_at"]), r["source_id"], r["item_url"]))
    ordered_news = []
    for row in items:
        identity = f"{row['source_id']}|{row['published_at']}|{row['item_url']}"
        ordered_news.append(dict(row, evidence_id="news:" + hashlib.sha256(identity.encode()).hexdigest()[:12]))
    abandoned = {"sec_edgar": "历史采集返回 HTTP 403，已永久停止采集。"}
    sector_notice = "行业及成分股贡献、资金流均缺失（null）。"
    model_notice = "本次采集未运行模型，暂无模型分析。"
    structured = dict(as_of=as_of, transport_mode=mode,
                      part1=dict(news=ordered_news, permanently_abandoned=abandoned),
                      part2=dict(sessions=list(sessions), benchmarks=benchmarks,
                                 optional_context=assessment["optional_context"], flow=assessment["flow_context"],
                                 bls_macro=macro, turnover=turnover),
                      part3=dict(product_model_enabled=False, sector_notice=sector_notice, notice=model_notice))

    lines = [f"# A 股每日研究简报 · {latest}", ""]
    if mode == "offline_test":
        lines.extend(("离线测试样本，行情与新闻使用模拟响应。", ""))
    lines.append("## 一、来源新闻")
    for category in news.CATEGORY_ORDER:
        lines.extend(("", "### " + gemini._CATEGORIES[category]))
        for row in ordered_news:
            if row["category"] == category:
                lines.append(f"- {row['published_at']} · {row['source_id']} · {gemini._md(row['title'])} "
                             f"· {gemini._md(row['item_url'])} · {row['evidence_id']}")
    lines.extend(("", f"sec_edgar：{abandoned['sec_edgar']}", "", "## 二、A 股市场与美国宏观观察", "",
                  f"| 指数 | {previous} 收盘 | {latest} 收盘 | 涨跌点数 | 涨跌幅 | 证据 ID |",
                  "|---|---:|---:|---:|---:|---|"))
    for row in benchmarks:
        symbol = row["symbol"]
        lines.append(f"| {gemini.INDEX_CHINESE_NAMES[symbol]}（{symbol}） | {row['previous_close']} "
                     f"| {row['latest_close']} | {row['change_points']} | {row['change_pct']}% "
                     f"| {row['evidence_id']} |")
    lines.extend(("", "收盘点位来自 369 归档，尚未与交易所公布值人工复核。", "", "### 成交额"))
    for row in benchmarks:
        symbol = row["symbol"]
        amount = turnover["provider_amounts"][symbol]
        value = "缺失（null）" if amount is None else f"{amount}（单位未核验）"
        lines.append(f"- {gemini.INDEX_CHINESE_NAMES[symbol]}（{symbol}）供应商成交额：{value} · {row['evidence_id']}")
    official = turnover["official"]
    if official is None:
        lines.append("- 官方成交额：未附（null）。")
    else:
        lines.append(f"- {gemini._md(official['market_scope'])}官方成交额：{official['value']} "
                     f"{gemini._md(official['unit'])} · {gemini._md(official['source_label'])} · "
                     f"{gemini._md(official['evidence_id'])}")
    lines.extend(("", sector_notice, "", "### 美国劳工统计局（BLS）月度数据"))
    for row in macro:
        lines.append(f"- {row['label_zh']}（{row['series_id']}）· 观察月份 {row['observation_month']} "
                     f"· {row['value']} · {row['evidence_id']}")
    if not macro:
        lines.append("本期无可复用的有效月度观察。")
    lines.extend(("", "## 三、模型分析", "", model_notice))
    return structured, ("\n".join(lines) + "\n").encode("utf-8")


def _publish(paths, records, sessions, as_of, mode, indices, news_db, macro, official, key):
    assessment, benchmarks, amounts = _market_result(indices, records, sessions, as_of)
    items, news_sources = _news_result(news_db, records, as_of, mode)
    news_pass = all(r["fresh_items"] for r in news_sources.values())
    turnover = dict(provider_amounts=amounts, provider_unit=_PROVIDER_UNIT, official=official)
    if official is not None:
        turnover_status = "official_attached"
    elif any(value is not None for value in amounts.values()):
        turnover_status = _PROVIDER_UNIT
    else:
        turnover_status = "unavailable"
    receipt = dict(schema_version=1, operation_id=operation_id(sessions[-1]), sessions=list(sessions),
                   as_of=as_of, status="COMPLETED", transport_mode=mode, total_requests_used=len(records),
                   indices=benchmarks, news_sources=news_sources,
                   obtained_cells=sum(r["obtained_cells"] for r in benchmarks.values()),
                   market_status=assessment["market_status"], news_status="PASS" if news_pass else "BLOCK",
                   live_verified_news_sources=[s for s, r in news_sources.items() if r["status"] == "live_verified"],
                   bls_macro_reused=bool(macro), bls_macro_count=len(macro), turnover_status=turnover_status,
                   local_brief_sha256=None, zero_secrets_in_receipt=True, zero_raw_payloads_in_git=True)
    rendered = None
    if assessment["publishable"] and news_pass:
        structured, markdown = _render_brief(sessions, as_of, assessment, items, macro, turnover, mode)
        manifest = _json_bytes(structured)
        receipt["local_brief_sha256"] = digest(markdown)
        _guard_key([manifest, markdown, receipt], key)
        if paths["receipt"].exists():
            new_receipt = _json_bytes(receipt)
            with paths["receipt"].open("rb") as previous:
                changed = previous.read(len(new_receipt) + 1) != new_receipt
            if changed:
                # A crash between the two private-file replacements must not leave an older valid receipt.
                _private_write(paths["receipt"], _json_bytes(dict(receipt, local_brief_sha256=None)))
        _private_write(paths["json"], manifest)
        _private_write(paths["markdown"], markdown)
        rendered = {k: str(paths[k]) for k in ("markdown", "json", "receipt")}
    _guard_key(receipt, key)
    _private_write(paths["receipt"], _json_bytes(receipt))
    if rendered is None:
        # Withdraw our dated outputs if a later evidence check blocks a previously rendered brief.
        for k in ("markdown", "json"):
            store.external_path(paths[k]).unlink(missing_ok=True)
    return receipt, rendered


def _attached_turnover(db, official, latest, key):
    db.execute("CREATE TABLE IF NOT EXISTS daily_evidence (source TEXT PRIMARY KEY, document TEXT NOT NULL)")
    row = db.execute("SELECT document FROM daily_evidence WHERE source='official_turnover'").fetchone()
    if row:
        saved = _official_record(json.loads(row[0]), latest)
        _guard_key(saved, key)
        _require(official is None or saved == official, "conflicting_official_turnover")
        return saved
    if official is not None:
        daily._save_private(db, "official_turnover", official)
    return official


def run_trading_day(sessions, *, allow_network: bool = False, include_turnover: bool = False,
                    official_turnover: dict | None = None,
                    as_of=None, data_dir=None, bls_source_db=None, transport=None, clock=None,
                    api_key=None) -> tuple[dict, dict | None]:
    """Return a level-free receipt and private paths. Live retrieval must finish within any explicit as_of."""
    live = transport is None
    mode = "official_https" if live else "offline_test"
    if live:
        _require(allow_network is True, "network_opt_in_required")
        _check_live_environment()
        _require(clock is None and api_key is None and data_dir is None, "custom_live_parameters_forbidden")
        data_dir = _data_dir()
    else:
        _require(callable(transport) and data_dir is not None, "offline_transport_requires_test_directory")
        sender = transport.func if isinstance(transport, partial) else transport
        _require(all(sender is not fn for fn in (_https_transport, daily._https_transport, fetch._https_transport)),
                 "live_transport_must_not_be_injected")
    now = utc_now if clock is None else clock
    _require(callable(now), "invalid_clock")
    sessions = _sessions(sessions)
    plan = plan_trading_day(sessions, as_of=as_of, include_turnover=include_turnover)
    cutoff = plan["as_of"] if as_of is not None else None
    official = _official_record(official_turnover, sessions[-1])
    paths, source = _paths(data_dir, sessions[-1], mode, bls_source_db)
    binding = dict(operation_id=plan["operation_id"], sessions=list(sessions), transport_mode=mode,
                   include_turnover=include_turnover, requested_as_of=cutoff)
    paths["lock"].parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with fetch._journal_lock(paths["lock"]) as lock:
        records = _read_journal(paths["journal"], lock, binding)
        if not paths["journal"].exists():
            # Losing both journal files must not turn an interrupted store into a fresh allowance.
            for name in ("indices", "news"):
                if paths[name].exists():
                    with closing(sqlite3.connect(paths[name].as_uri() + "?mode=ro", uri=True)) as orphan:
                        _check_store_mode(orphan, mode)
                    raise Invalid("missing_attempt_journal")
            if any(paths[k].exists() for k in ("receipt", "markdown", "json")):
                raise Invalid("missing_attempt_journal")
        if len(records) < MAX_TOTAL_REQUESTS:
            moment = stamp(now()) if live or cutoff is None else cutoff
            archive._window(market.REQUIRED_SYMBOLS[0], sessions, moment)
            if live and cutoff is not None:
                _require(instant(moment) <= instant(cutoff), "capture_after_as_of")
            reference = moment
        else:
            reference = max((r["recorded_at"] for r in records.values()), key=instant)
        if live and any(f"index:{s}" not in records for s in market.REQUIRED_SYMBOLS):
            api_key = os.environ.get("DATA369_API_KEY", "")
            _require(bool(api_key), "missing_data369_api_key")
        if api_key is not None:
            _require(type(api_key) is str and api_key and all(32 < ord(c) < 127 for c in api_key),
                     "invalid_data369_api_key")
            _guard_key([binding, official, *paths.values()], api_key)
        if not paths["journal"].exists():
            _save_journal(paths["journal"], binding, {}, api_key)
        for name in ("indices", "news"):
            _open_dated_store(paths[name], mode)
        with market.IndexBarStore(paths["indices"]) as indices, news.MultiSourceNewsStore(paths["news"]) as news_db:
            official = _attached_turnover(indices.db, official, sessions[-1], api_key)
            # Validate optional historical evidence before spending a slot. Replay uses the dated copy.
            macro = _reuse_macro(news_db.db, source, reference, mode, api_key)
            _collect_requests(paths, binding, records, lock, indices, news_db, sessions, cutoff, now,
                              include_turnover, transport, api_key)
            observed = max((r["recorded_at"] for r in records.values()), key=instant)
            macro = daily._fresh_bls_rows(macro, observed)
            return _publish(paths, records, sessions, observed, mode, indices, news_db, macro, official, api_key)


class _ArgumentParser(argparse.ArgumentParser):
    def error(self, message):
        # An unrecognized user-supplied argument might be a credential.
        raise Invalid("invalid_arguments")


def main(argv=None):
    parser = _ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for command in ("plan", "run"):
        sub = commands.add_parser(command)
        sub.add_argument("--sessions", nargs=2, required=True, metavar=("PREV", "LATEST"))
        sub.add_argument("--include-turnover", action="store_true")
        sub.add_argument("--json", action="store_true")
        if command == "run":
            sub.add_argument("--allow-network", action="store_true")
    try:
        args = parser.parse_args(argv)
        if args.command == "plan":
            result = plan_trading_day(args.sessions, include_turnover=args.include_turnover)
        else:
            result, _ = run_trading_day(args.sessions, allow_network=args.allow_network,
                                        include_turnover=args.include_turnover)
    except (ValueError, OSError, sqlite3.Error) as exc:
        public_errors = {"invalid_arguments", "network_opt_in_required", "ci_runtime_forbidden",
                         "tls_key_logging_forbidden", "invalid_session", "invalid_window", "non_trading_session",
                         "before_archive_candidate_time", "missing_data369_api_key", "journal_busy"}
        reason = exc.args[0] if isinstance(exc, Invalid) and exc.args else None
        print(reason if isinstance(reason, str) and reason in public_errors else "capture_refused", file=sys.stderr)
        return 2
    if args.json:
        print(json.dumps(result, ensure_ascii=True))
    elif args.command == "plan":
        for request in result["targets"]:
            print(request["target"], request["method"], request["host"])
        print("Request budget:", result["max_total_requests"])
    else:
        print(result["operation_id"], result["status"], result["market_status"], result["news_status"])
    return int(args.command == "run" and result["local_brief_sha256"] is None)


if __name__ == "__main__":
    raise SystemExit(main())
