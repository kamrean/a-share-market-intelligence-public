"""Offline dual-timeline event normalization and V1 news bridge for V2 Stage 2."""

from __future__ import annotations

from contextlib import closing
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone, tzinfo
import hashlib
import json
from pathlib import Path
import re
import sqlite3
from types import MappingProxyType
from typing import Any
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .models import MODES, UTC, Invalid, canonical, digest, instant, stamp, text
from .store import external_path
from .v2_contracts import V2Taxonomy, load_v2_taxonomy, resolve_sector_code

MAX_IMPORT_BYTES = 4 * 1024 * 1024
MAX_JSON_DEPTH = 32

ALLOWED_DATE_PRECISIONS = frozenset({"exact_day", "date_range", "deadline", "unresolved"})
ALLOWED_IMPACT_LEVELS = frozenset({"high", "medium", "low", "unknown"})

DEFAULT_SOURCE_TIMEZONES: MappingProxyType[str, str] = MappingProxyType({
    "cninfo_disclosure": "Asia/Shanghai",
    "hkex_news": "Asia/Hong_Kong",
    "fed_press": "America/New_York",
    "nvidia_ir": "America/Los_Angeles",
    "bls_macro": "America/New_York",
})

_FALLBACK_OFFSETS: MappingProxyType[str, tzinfo] = MappingProxyType({
    "Asia/Shanghai": timezone(timedelta(hours=8)),
    "Asia/Hong_Kong": timezone(timedelta(hours=8)),
    "UTC": timezone.utc,
    "America/New_York": timezone(timedelta(hours=-5)),
    "America/Los_Angeles": timezone(timedelta(hours=-8)),
})


def resolve_timezone(tz_name: str) -> tzinfo:
    """Resolve an IANA timezone name with safe fixed-offset fallback when tzdata is absent."""
    cleaned = text(tz_name, "source_timezone", 64).strip()
    try:
        return ZoneInfo(cleaned)
    except (ZoneInfoNotFoundError, KeyError, ValueError):
        fallback = _FALLBACK_OFFSETS.get(cleaned)
        if fallback is not None:
            return fallback
        raise Invalid(f"invalid_source_timezone:{cleaned}") from None


SHANGHAI_TZ = resolve_timezone("Asia/Shanghai")

_RANGE_PATTERNS = (
    re.compile(r"(?:\d{4}年)?\d{1,2}月\d{1,2}日\s*(?:至|到|~|—|-)\s*(?:\d{4}年)?(?:\d{1,2}月)?\d{1,2}日"),
    re.compile(r"(?:本月|下月|\d{1,2}月)\s*(?:上中旬|中下旬|上旬|中旬|下旬)"),
    re.compile(r"(?:本月内|近期|近日|下个月|未来几周|later\s+this\s+month|late\s+this\s+month|early\s+next\s+month|soon)", re.IGNORECASE),
)

_DEADLINE_PATTERNS = (
    re.compile(r"(?:本月底前|月底前|本年底前|年底前|今年年底前|年内|本季度末前|本季度前|\d{4}年底前|\d{1,2}月底前)"),
    re.compile(r"(?:by\s+year-?end|by\s+month-?end|before\s+year\s+end|before\s+end\s+of\s+month)", re.IGNORECASE),
)

_EXPLICIT_YYYY_ZH = re.compile(r"(?<!\d)(\d{4})年(\d{1,2})月(\d{1,2})日")
_EXPLICIT_ISO = re.compile(r"(?<!\d)(\d{4})-(\d{2})-(\d{2})(?!\d)")
_EXPLICIT_SLASH = re.compile(r"(?<!\d)(\d{4})/(\d{1,2})/(\d{1,2})(?!\d)")
_EXPLICIT_MD_ZH = re.compile(r"(?<!\d)(\d{1,2})月(\d{1,2})日")
_EXPLICIT_EN_MONTH = re.compile(
    r"\b(January|February|March|April|May|June|July|August|September|October|November|December)\s+(\d{1,2}),\s*(\d{4})\b",
    re.IGNORECASE,
)
_MONTH_MAP = {
    "january": 1, "february": 2, "march": 3, "april": 4,
    "may": 5, "june": 6, "july": 7, "august": 8,
    "september": 9, "october": 10, "november": 11, "december": 12,
}
_REL_TOMORROW = re.compile(r"(明日|次日|\btomorrow\b)", re.IGNORECASE)
_REL_DAY_AFTER = re.compile(r"(后天|后日)")


@dataclass(frozen=True)
class ExtractedTiming:
    """Extracted or validated timing classification for a news item."""

    raw_time_span: str | None
    event_date: str | None
    event_date_end: str | None
    date_precision: str
    needs_verification: bool
    ambiguity_reason: str | None


@dataclass(frozen=True)
class NormalizedEventCandidate:
    """Normalized dual-timeline event candidate ready for V2EventStore ingestion."""

    evidence_id: str
    source_id: str
    source_license: str
    locator: str
    title: str
    summary: str
    source_timezone: str
    published_at: str
    received_at: str
    raw_time_span: str | None
    event_date: str | None
    event_date_end: str | None
    date_precision: str
    subject: str | None
    action: str | None
    object_name: str | None
    report_period: str | None
    canonical_key: str
    impact_sectors: tuple[str, ...]
    impact_level: str
    is_official_reschedule: bool
    needs_verification: bool
    ambiguity_reason: str | None
    run_id: str


def _parse_iso_date(val: Any, label: str = "event_date") -> str:
    if type(val) is not str or len(val) != 10:
        raise Invalid(f"invalid_{label}")
    try:
        parsed = date.fromisoformat(val)
    except ValueError as exc:
        raise Invalid(f"invalid_{label}") from exc
    if parsed.isoformat() != val:
        raise Invalid(f"invalid_{label}")
    return val


def _validate_safe_locator(url: str) -> str:
    cleaned = text(url, "locator", 2048).strip()
    try:
        parsed = urlsplit(cleaned)
    except ValueError as exc:
        raise Invalid("unsafe_locator") from exc
    if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password:
        raise Invalid("unsafe_locator")
    return cleaned


def _overlaps(start: int, end: int, spans: list[tuple[int, int]]) -> bool:
    return any(not (end <= s or start >= e) for s, e in spans)


def _contains_fuzzy_keyword(span_text: str) -> bool:
    return any(p.search(span_text) for p in (*_RANGE_PATTERNS, *_DEADLINE_PATTERNS))


def extract_event_timing(
    text_blob: str,
    *,
    published_at: str,
    source_timezone: str,
    explicit_raw_time_span: str | None = None,
    explicit_event_date: str | None = None,
    explicit_date_precision: str | None = None,
    explicit_event_date_end: str | None = None,
) -> ExtractedTiming:
    """Resolve dual-timeline event timing without fabricating exact days from fuzzy spans."""
    pub_utc = instant(published_at)
    tz = resolve_timezone(source_timezone)
    pub_local_date = pub_utc.astimezone(tz).date()

    if explicit_date_precision is not None:
        prec = text(explicit_date_precision, "date_precision", 32).strip()
        if prec not in ALLOWED_DATE_PRECISIONS:
            raise Invalid(f"invalid_date_precision:{prec}")
        raw_span = (
            explicit_raw_time_span.strip()
            if isinstance(explicit_raw_time_span, str) and explicit_raw_time_span.strip()
            else None
        )
        end_date = (
            _parse_iso_date(explicit_event_date_end, "event_date_end")
            if explicit_event_date_end is not None
            else None
        )
        if prec == "exact_day":
            if raw_span is None:
                raise Invalid("missing_raw_time_span_for_exact_day")
            if _contains_fuzzy_keyword(raw_span):
                raise Invalid("fuzzy_span_cannot_be_exact_day")
            ev_date = _parse_iso_date(explicit_event_date, "event_date")
            if end_date is not None and end_date != ev_date:
                raise Invalid("range_cannot_be_exact_day")
            return ExtractedTiming(
                raw_time_span=raw_span,
                event_date=ev_date,
                event_date_end=None,
                date_precision="exact_day",
                needs_verification=False,
                ambiguity_reason=None,
            )
        if prec in ("date_range", "deadline"):
            if explicit_event_date is not None:
                raise Invalid("non_exact_precision_cannot_carry_single_event_date")
            return ExtractedTiming(
                raw_time_span=raw_span or (text_blob[:80] if text_blob else prec),
                event_date=None,
                event_date_end=end_date,
                date_precision=prec,
                needs_verification=True,
                ambiguity_reason=f"explicit_{prec}",
            )
        return ExtractedTiming(
            raw_time_span=raw_span,
            event_date=None,
            event_date_end=end_date,
            date_precision="unresolved",
            needs_verification=True,
            ambiguity_reason="explicit_unresolved",
        )

    blob = text_blob or ""
    for pat in _RANGE_PATTERNS:
        m = pat.search(blob)
        if m:
            return ExtractedTiming(
                raw_time_span=m.group(0),
                event_date=None,
                event_date_end=None,
                date_precision="date_range",
                needs_verification=True,
                ambiguity_reason="fuzzy_date_range",
            )
    for pat in _DEADLINE_PATTERNS:
        m = pat.search(blob)
        if m:
            return ExtractedTiming(
                raw_time_span=m.group(0),
                event_date=None,
                event_date_end=None,
                date_precision="deadline",
                needs_verification=True,
                ambiguity_reason="fuzzy_deadline",
            )

    matched_spans: list[tuple[int, int]] = []
    candidates: list[tuple[str, str]] = []

    def _try_add(start: int, end: int, raw: str, d_obj: date | None) -> None:
        if d_obj is None or _overlaps(start, end, matched_spans):
            return
        matched_spans.append((start, end))
        candidates.append((raw, d_obj.isoformat()))

    for m in _EXPLICIT_YYYY_ZH.finditer(blob):
        try:
            d_obj = date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
        except ValueError:
            d_obj = None
        _try_add(m.start(), m.end(), m.group(0), d_obj)

    for m in _EXPLICIT_ISO.finditer(blob):
        try:
            d_obj = date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
        except ValueError:
            d_obj = None
        _try_add(m.start(), m.end(), m.group(0), d_obj)

    for m in _EXPLICIT_SLASH.finditer(blob):
        try:
            d_obj = date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
        except ValueError:
            d_obj = None
        _try_add(m.start(), m.end(), m.group(0), d_obj)

    for m in _EXPLICIT_EN_MONTH.finditer(blob):
        mon = _MONTH_MAP.get(m.group(1).lower())
        try:
            d_obj = date(int(m.group(3)), mon or 0, int(m.group(2)))
        except ValueError:
            d_obj = None
        _try_add(m.start(), m.end(), m.group(0), d_obj)

    for m in _EXPLICIT_MD_ZH.finditer(blob):
        if _overlaps(m.start(), m.end(), matched_spans):
            continue
        mon, day = int(m.group(1)), int(m.group(2))
        d_obj = None
        try:
            cand = date(pub_local_date.year, mon, day)
            if (pub_local_date - cand).days > 180:
                cand = date(pub_local_date.year + 1, mon, day)
            d_obj = cand
        except ValueError:
            d_obj = None
        _try_add(m.start(), m.end(), m.group(0), d_obj)

    for m in _REL_TOMORROW.finditer(blob):
        _try_add(m.start(), m.end(), m.group(0), pub_local_date + timedelta(days=1))

    for m in _REL_DAY_AFTER.finditer(blob):
        _try_add(m.start(), m.end(), m.group(0), pub_local_date + timedelta(days=2))

    distinct_dates = sorted({d for _, d in candidates})
    if len(distinct_dates) == 1:
        return ExtractedTiming(
            raw_time_span=candidates[0][0],
            event_date=distinct_dates[0],
            event_date_end=None,
            date_precision="exact_day",
            needs_verification=False,
            ambiguity_reason=None,
        )
    if len(distinct_dates) > 1:
        return ExtractedTiming(
            raw_time_span="; ".join(raw for raw, _ in candidates[:4]),
            event_date=None,
            event_date_end=None,
            date_precision="unresolved",
            needs_verification=True,
            ambiguity_reason="multiple_explicit_dates",
        )
    return ExtractedTiming(
        raw_time_span=None,
        event_date=None,
        event_date_end=None,
        date_precision="unresolved",
        needs_verification=True,
        ambiguity_reason="no_explicit_event_date",
    )


def compute_canonical_key(
    subject: str | None,
    action: str | None,
    object_name: str | None,
    report_period: str | None,
    evidence_id: str,
) -> tuple[str, bool]:
    """Compute canonical 4-tuple event key or fall back to evidence_id with verification flag."""
    s = subject.strip().lower() if isinstance(subject, str) and subject.strip() else None
    a = action.strip().lower() if isinstance(action, str) and action.strip() else None
    if s is not None and a is not None:
        o = object_name.strip().lower() if isinstance(object_name, str) and object_name.strip() else ""
        p = report_period.strip().lower() if isinstance(report_period, str) and report_period.strip() else ""
        key = hashlib.sha256(canonical([s, a, o, p]).encode("utf-8")).hexdigest()
        return key, False
    return evidence_id, True


def resolve_impact_sectors(
    raw_sectors: list[str] | tuple[str, ...] | None,
    text_blob: str,
    taxonomy: V2Taxonomy,
) -> tuple[tuple[str, ...], str | None]:
    """Map explicit sector labels or longest-match text labels onto frozen SW L1 codes."""
    resolved: set[str] = set()
    notes: list[str] = []
    if raw_sectors is not None:
        if not isinstance(raw_sectors, (list, tuple)):
            raise Invalid("impact_sectors must be a list")
        for item in raw_sectors:
            if type(item) is not str or not item.strip():
                raise Invalid("invalid sector item in impact_sectors")
            code = resolve_sector_code(item, taxonomy)
            if code is None:
                notes.append(f"unmapped_sector:{item.strip()}")
            else:
                resolved.add(code)
        return tuple(sorted(resolved)), (";".join(notes) if notes else None)

    terms: list[tuple[str, str]] = []
    for entry in taxonomy.sectors:
        terms.append((entry.name_zh, entry.sector_code))
        for alias in entry.aliases:
            if len(alias.strip()) >= 2:
                terms.append((alias.strip(), entry.sector_code))
    terms.sort(key=lambda pair: (-len(pair[0]), pair[1]))

    occupied: list[tuple[int, int]] = []
    lower_blob = (text_blob or "").lower()
    for label, code in terms:
        needle = label.lower()
        start = 0
        while True:
            idx = lower_blob.find(needle, start)
            if idx < 0:
                break
            end = idx + len(needle)
            if not _overlaps(idx, end, occupied):
                occupied.append((idx, end))
                resolved.add(code)
            start = idx + len(needle)
    return tuple(sorted(resolved)), None


def _build_candidate(
    raw: dict[str, Any],
    *,
    default_run_id: str,
    taxonomy: V2Taxonomy,
) -> NormalizedEventCandidate:
    source_id = text(raw.get("source_id"), "source_id", 80).strip()
    source_license = text(raw.get("source_license"), "source_license", 120).strip()
    locator = _validate_safe_locator(raw.get("locator"))
    title = text(raw.get("title"), "title", 512).strip()
    summary_raw = raw.get("summary")
    summary = summary_raw.strip() if isinstance(summary_raw, str) and summary_raw.strip() else title
    summary = text(summary, "summary", 2000)

    tz_name = raw.get("source_timezone") or DEFAULT_SOURCE_TIMEZONES.get(source_id) or "Asia/Shanghai"
    resolve_timezone(tz_name)

    pub_raw = raw.get("published_at")
    rec_raw = raw.get("received_at")
    if pub_raw is None or rec_raw is None:
        raise Invalid("published_at and received_at are both required")
    pub_dt = instant(pub_raw)
    rec_dt = instant(rec_raw)
    if pub_dt > rec_dt:
        raise Invalid("published_after_received")
    pub_iso = stamp(pub_dt)
    rec_iso = stamp(rec_dt)

    timing = extract_event_timing(
        f"{title}\n{summary}",
        published_at=pub_iso,
        source_timezone=tz_name,
        explicit_raw_time_span=raw.get("raw_time_span"),
        explicit_event_date=raw.get("event_date"),
        explicit_date_precision=raw.get("date_precision"),
        explicit_event_date_end=raw.get("event_date_end"),
    )

    evidence_id = digest({
        "source_id": source_id,
        "locator": locator,
        "title": title,
        "published_at": pub_iso,
    })

    subject = raw.get("subject")
    action = raw.get("action")
    object_name = raw.get("object_name")
    report_period = raw.get("report_period")
    for name, val in (
        ("subject", subject),
        ("action", action),
        ("object_name", object_name),
        ("report_period", report_period),
    ):
        if val is not None and (type(val) is not str or len(val.strip()) > 200):
            raise Invalid(f"invalid_{name}")

    canonical_key, key_missing = compute_canonical_key(
        subject, action, object_name, report_period, evidence_id
    )
    sectors, sector_note = resolve_impact_sectors(
        raw.get("impact_sectors"),
        f"{title} {summary}",
        taxonomy,
    )

    impact_level = raw.get("impact_level") or "unknown"
    if type(impact_level) is not str or impact_level not in ALLOWED_IMPACT_LEVELS:
        raise Invalid(f"invalid_impact_level:{impact_level}")

    resched_raw = raw.get("is_official_reschedule", False)
    if type(resched_raw) is not bool:
        raise Invalid("is_official_reschedule must be boolean")

    run_id_val = raw.get("run_id") or default_run_id
    run_id_str = text(run_id_val, "run_id", 120).strip()

    reasons = [r for r in (timing.ambiguity_reason, "missing_canonical_identity" if key_missing else None, sector_note) if r]
    return NormalizedEventCandidate(
        evidence_id=evidence_id,
        source_id=source_id,
        source_license=source_license,
        locator=locator,
        title=title,
        summary=summary,
        source_timezone=tz_name,
        published_at=pub_iso,
        received_at=rec_iso,
        raw_time_span=timing.raw_time_span,
        event_date=timing.event_date,
        event_date_end=timing.event_date_end,
        date_precision=timing.date_precision,
        subject=subject.strip() if isinstance(subject, str) and subject.strip() else None,
        action=action.strip() if isinstance(action, str) and action.strip() else None,
        object_name=object_name.strip() if isinstance(object_name, str) and object_name.strip() else None,
        report_period=report_period.strip() if isinstance(report_period, str) and report_period.strip() else None,
        canonical_key=canonical_key,
        impact_sectors=sectors,
        impact_level=impact_level,
        is_official_reschedule=resched_raw,
        needs_verification=timing.needs_verification,
        ambiguity_reason="; ".join(reasons) if reasons else None,
        run_id=run_id_str,
    )


def _unique_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in pairs:
        if k in out:
            raise Invalid(f"duplicate_json_key:{k}")
        out[k] = v
    return out


def _reject_nonfinite(token: str) -> Any:
    raise Invalid(f"nonfinite_json_constant:{token}")


def _check_json_depth(raw_text: str) -> None:
    depth = 0
    quoted = False
    escaped = False
    for ch in raw_text:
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


def parse_events_json(
    raw_bytes_or_text: bytes | str,
    *,
    run_id: str = "v2-event-ingest",
    taxonomy: V2Taxonomy | None = None,
) -> tuple[NormalizedEventCandidate, ...]:
    """Parse and normalize a JSON array or envelope of event records."""
    if isinstance(raw_bytes_or_text, bytes):
        if len(raw_bytes_or_text) > MAX_IMPORT_BYTES:
            raise Invalid("import_payload_too_large")
        try:
            raw_text = raw_bytes_or_text.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise Invalid("invalid_utf8_payload") from exc
    elif isinstance(raw_bytes_or_text, str):
        if len(raw_bytes_or_text.encode("utf-8")) > MAX_IMPORT_BYTES:
            raise Invalid("import_payload_too_large")
        raw_text = raw_bytes_or_text
    else:
        raise Invalid("invalid_payload_type")
    if raw_text.startswith("\ufeff"):
        raw_text = raw_text[1:]
    if not raw_text.strip():
        raise Invalid("empty_events_payload")

    _check_json_depth(raw_text)
    try:
        parsed = json.loads(raw_text, object_pairs_hook=_unique_pairs, parse_constant=_reject_nonfinite)
    except Invalid:
        raise
    except ValueError as exc:
        raise Invalid("malformed_events_json") from exc

    if isinstance(parsed, dict):
        default_run = parsed.get("run_id") or run_id
        rows = parsed.get("events")
    elif isinstance(parsed, list):
        default_run = run_id
        rows = parsed
    else:
        raise Invalid("events_json_root_must_be_list_or_object")

    if not isinstance(rows, list) or not all(isinstance(r, dict) for r in rows):
        raise Invalid("events_list_invalid")

    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    return tuple(_build_candidate(row, default_run_id=str(default_run), taxonomy=tax) for row in rows)


def load_events_json_file(
    path: str | Path,
    *,
    run_id: str = "v2-event-ingest",
    taxonomy: V2Taxonomy | None = None,
) -> tuple[NormalizedEventCandidate, ...]:
    """Load bounded JSON events file from disk."""
    target = Path(path)
    try:
        if not target.is_file():
            raise Invalid(f"events_input_not_found:{target}")
        if target.stat().st_size > MAX_IMPORT_BYTES:
            raise Invalid("import_payload_too_large")
        raw_bytes = target.read_bytes()
    except Invalid:
        raise
    except OSError as exc:
        raise Invalid(f"unreadable_events_input:{target}") from exc
    return parse_events_json(raw_bytes, run_id=run_id, taxonomy=taxonomy)


def load_from_v1_news_store(
    v1_db_path: str | Path,
    *,
    run_mode: str = "live_observation",
    as_of: str | None = None,
    source_id: str | None = None,
    run_id: str = "v1-news-import",
    source_license: str = "primary_public_feed",
    taxonomy: V2Taxonomy | None = None,
) -> tuple[NormalizedEventCandidate, ...]:
    """Read existing V1 MultiSourceNewsStore items read-only, preserving original retrieved_at."""
    if run_mode not in MODES:
        raise Invalid("invalid_run_mode")
    path = external_path(v1_db_path)
    if not path.exists():
        raise Invalid(f"v1_news_db_not_found:{path}")
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()

    cutoff_utc = stamp(instant(as_of)) if as_of is not None else None
    try:
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                """
                SELECT source_id, item_url, title, published_at, retrieved_at
                FROM multi_news_items
                WHERE run_mode = ?
                  AND (? IS NULL OR source_id = ?)
                ORDER BY published_utc DESC, source_id ASC, item_url ASC
                """,
                (run_mode, source_id, source_id),
            ).fetchall()
    except sqlite3.Error as exc:
        raise Invalid("unreadable_v1_news_store") from exc

    out = []
    for row in rows:
        ret_iso = stamp(instant(row["retrieved_at"]))
        if cutoff_utc is not None and ret_iso > cutoff_utc:
            continue
        out.append(
            _build_candidate(
                {
                    "source_id": row["source_id"],
                    "source_license": source_license,
                    "locator": row["item_url"],
                    "title": row["title"],
                    "summary": row["title"],
                    "source_timezone": DEFAULT_SOURCE_TIMEZONES.get(row["source_id"], "Asia/Shanghai"),
                    "published_at": row["published_at"],
                    "received_at": ret_iso,
                    "impact_level": "unknown",
                },
                default_run_id=run_id,
                taxonomy=tax,
            )
        )
    return tuple(out)
