"""Offline primary news evidence, local brief, and text-free receipt."""

from collections import defaultdict
from dataclasses import dataclass
from datetime import timedelta
from email.utils import parsedate_to_datetime
import re, sqlite3
from urllib.parse import urlsplit
from xml.etree import ElementTree
from . import store
from .index_brief_369 import render_369_daily_brief
from .models import MODES, Invalid, digest, fingerprint, instant, integer, locator, stamp, text
SOURCE_ID, FEED_URL = "fed_press", "https://www.federalreserve.gov/feeds/press_monetary.xml"
ALLOWED_ITEM_PREFIX = "https://www.federalreserve.gov/newsevents/pressreleases/"
MAX_BODY_BYTES, MAX_ITEMS, DEFAULT_MAX_AGE_SECONDS = 512_000, 500, 2_678_400
ALLOWED_REASONS = frozenset({"empty_news_day", "missing_news_evidence", "conflicting_news_evidence", "conflicting_feed",
    "invalid_body", "invalid_encoding", "unsafe_xml", "invalid_xml", "invalid_feed", "rejected_feed"})
DIAG_STATUSES = ALLOWED_REASONS | {"parsed", "empty_feed"}
def _utc_key(value):
    dt = instant(value)
    return f"{dt.year:04d}-{dt.month:02d}-{dt.day:02d}T{dt.hour:02d}:{dt.minute:02d}:{dt.second:02d}.{dt.microsecond:06d}Z"
def _item_digest(item): return digest((item.item_url, item.title, _utc_key(item.published_at)))
def _validate_title(title):
    if any(c in "\r\n\t\u2028\u2029" or 127 <= ord(c) <= 159 for c in text(title, "title", 512)): raise Invalid("invalid title")
def _validate_url(url):
    locator(url); raw = urlsplit(url).path
    if any(not 33 <= ord(c) <= 126 or c in "?#%\\" for c in url) or "//" in raw or any(p in (".", "..") for p in raw.split("/")): raise Invalid("unsafe_path")
def _valid_news_row(row, cutoff, max_age):
    try:
        if not isinstance(row, dict) or row.get("source_id") != SOURCE_ID or row.get("tier") != "A": return False
        _validate_title(row.get("title")); _validate_url(row.get("item_url"))
        pub, ret = instant(row.get("published_at")), instant(row.get("retrieved_at"))
        return row["item_url"].startswith(ALLOWED_ITEM_PREFIX) and pub <= ret <= cutoff and cutoff - pub <= max_age
    except Invalid: return False

@dataclass(frozen=True)
class NewsParseDiagnostic:
    status: str; total_items: int = 0; accepted_items: int = 0; duplicate_items: int = 0
    conflicting_items: int = 0; rejected_items: int = 0; out_of_scope_items: int = 0
    retrieved_at: str | None = None; run_mode: str | None = None
    accepted_digests: tuple[str, ...] = (); tainted_digests: tuple[str, ...] = (); conflict_digests: tuple[str, ...] = ()
@dataclass(frozen=True)
class PrimaryNewsItem:
    source_id: str; tier: str; item_url: str; title: str
    published_at: str; retrieved_at: str; run_mode: str; payload_sha256: str
    def __post_init__(self):
        if self.source_id != SOURCE_ID or self.tier != "A": raise Invalid("invalid_source_metadata")
        if self.run_mode not in MODES: raise Invalid("invalid_run_mode")
        _validate_url(self.item_url)
        if not self.item_url.startswith(ALLOWED_ITEM_PREFIX): raise Invalid("out_of_scope_item")
        _validate_title(self.title)
        if instant(self.published_at) > instant(self.retrieved_at): raise Invalid("published_after_retrieval")
        fingerprint(self.payload_sha256)
def _field(item, name):
    fields = item.findall(name)
    if len(fields) != 1 or len(fields[0]): raise Invalid("invalid item field")
    return fields[0].text or ""

def parse_primary_rss(body, *, retrieved_at, run_mode="synthetic_test"
                      ) -> tuple[NewsParseDiagnostic, tuple[PrimaryNewsItem, ...]]:
    retrieved = instant(retrieved_at)
    if run_mode not in MODES: raise Invalid("invalid_run_mode")
    diag = lambda st, *a: (NewsParseDiagnostic(st, *a, retrieved_at=retrieved_at, run_mode=run_mode), ())
    if type(body) is not bytes or not 0 < len(body) <= MAX_BODY_BYTES: return diag("invalid_body")
    try: xml = body.decode("utf-8")
    except UnicodeDecodeError: return diag("invalid_encoding")
    enc = re.match(r"""^\ufeff?<\?xml\s+[^?]*?\bencoding\s*=\s*(['"])([^'"]*)\1""", xml)
    if "\x00" in xml or (enc and enc[2].lower() not in {"utf-8", "utf8", "us-ascii"}): return diag("invalid_encoding")
    if re.search(r"<!\s*(?:DOCTYPE|ENTITY)\b", xml, re.IGNORECASE): return diag("unsafe_xml")
    try: root = ElementTree.fromstring(xml)
    except ElementTree.ParseError: return diag("invalid_xml")
    if (root.tag != "rss" or root.get("version") != "2.0" or len(root) != 1 or root[0].tag != "channel"
            or not ((ch_title := root[0].find("title")) is not None and (ch_title.text or "").strip())
            or len(items := root[0].findall("item")) > MAX_ITEMS):
        return diag("invalid_feed")
    groups, tainted, frag_tainted, conf_urls, rejected, out_of_scope, duplicates, conflicts = defaultdict(list), set(), set(), set(), 0, 0, 0, 0
    for item in items:
        try:
            title = _field(item, "title").strip(" "); _validate_title(title)
            link = _field(item, "link").strip(" "); _validate_url(link)
            published = stamp(parsedate_to_datetime(_field(item, "pubDate").strip()))
            if instant(published) > retrieved: raise Invalid("published_after_retrieval")
        except (ValueError, OverflowError):
            rejected += 1
            for field in item.findall("link"):
                raw = (field.text or "").strip()
                if raw.startswith(ALLOWED_ITEM_PREFIX) and "?" not in (base := raw.split("#", 1)[0]): (frag_tainted if "#" in raw else tainted).add(base)
            continue
        if not link.startswith(ALLOWED_ITEM_PREFIX): out_of_scope += 1; continue
        groups[link].append((title, published, _utc_key(published)))
    accepted, payload_sha256 = [], digest(body)
    for link, rows in groups.items():
        if len({(t, k) for t, _, k in rows}) > 1 or link in frag_tainted: conflicts += len(rows); conf_urls.add(link)
        elif link in tainted: rejected += len(rows)
        else:
            title, published, _ = rows[0]
            accepted.append(PrimaryNewsItem(SOURCE_ID, "A", link, title, published, retrieved_at, run_mode, payload_sha256))
            duplicates += len(rows) - 1
    tainted_digests = tuple(sorted(digest(u) for u in (tainted | frag_tainted) - conf_urls))
    conflict_digests = tuple(sorted(digest(u) for u in conf_urls))
    if conflicts: return NewsParseDiagnostic("conflicting_feed", len(items), 0, duplicates, conflicts, rejected, out_of_scope, retrieved_at, run_mode, (), tainted_digests, conflict_digests), ()
    status = "parsed" if accepted else "rejected_feed" if rejected else "empty_feed"
    accepted.sort(key=lambda item: (_utc_key(item.published_at), item.item_url))
    return NewsParseDiagnostic(status, len(items), len(accepted), duplicates, 0, rejected, out_of_scope, retrieved_at, run_mode, tuple(_item_digest(i) for i in accepted), tainted_digests, conflict_digests), tuple(accepted)
class PrimaryNewsStore:
    def __init__(self, path):
        self.db = sqlite3.connect(store.external_path(path))
        try:
            self.db.execute("CREATE TABLE IF NOT EXISTS primary_news_items (source_id TEXT NOT NULL, tier TEXT NOT NULL, item_url TEXT NOT NULL, title TEXT NOT NULL, published_at TEXT NOT NULL, published_utc TEXT NOT NULL, retrieved_at TEXT NOT NULL, retrieved_utc TEXT NOT NULL, run_mode TEXT NOT NULL, payload_sha256 TEXT NOT NULL, UNIQUE(source_id, item_url, title, published_utc, run_mode))")
            self.db.execute("CREATE TABLE IF NOT EXISTS primary_news_taints (url_digest TEXT NOT NULL, retrieved_utc TEXT NOT NULL, run_mode TEXT NOT NULL, confirmed INTEGER NOT NULL, UNIQUE(url_digest, run_mode, confirmed))")
        except sqlite3.Error: self.close(); raise
    def put_items(self, items, *, diagnostic=None):
        with self.db:
            self.db.executemany(
                "INSERT INTO primary_news_items VALUES (?,?,?,?,?,?,?,?,?,?) ON CONFLICT(source_id, item_url, title, published_utc, run_mode) DO UPDATE SET retrieved_at=excluded.retrieved_at, retrieved_utc=excluded.retrieved_utc, payload_sha256=excluded.payload_sha256 WHERE excluded.retrieved_utc < primary_news_items.retrieved_utc",
                ((i.source_id, i.tier, i.item_url, i.title, i.published_at, _utc_key(i.published_at), i.retrieved_at, _utc_key(i.retrieved_at), i.run_mode, i.payload_sha256) for i in items))
            if diagnostic and (diagnostic.tainted_digests or diagnostic.conflict_digests):
                if diagnostic.run_mode not in MODES: raise Invalid("invalid_run_mode")
                ret_utc = _utc_key(diagnostic.retrieved_at)
                entries = [(td, ret_utc, diagnostic.run_mode, 0) for td in diagnostic.tainted_digests] + [(cd, ret_utc, diagnostic.run_mode, 1) for cd in diagnostic.conflict_digests]
                for td, _, _, _ in entries: fingerprint(td)
                self.db.executemany(
                    "INSERT INTO primary_news_taints VALUES (?,?,?,?) ON CONFLICT(url_digest, run_mode, confirmed) DO UPDATE SET retrieved_utc=excluded.retrieved_utc WHERE excluded.retrieved_utc < primary_news_taints.retrieved_utc", entries)
    def load_items(self, *, run_mode, as_of=None) -> tuple[PrimaryNewsItem, ...]:
        if run_mode not in MODES: raise Invalid("invalid_run_mode")
        cutoff = _utc_key(as_of) if as_of is not None else None
        rows = self.db.execute("SELECT source_id, tier, item_url, title, published_at, retrieved_at, run_mode, payload_sha256 FROM primary_news_items WHERE run_mode = ? AND (? IS NULL OR retrieved_utc <= ?) ORDER BY published_utc DESC, item_url ASC, title ASC", (run_mode, cutoff, cutoff))
        return tuple(PrimaryNewsItem(*row) for row in rows)
    def _load_digests(self, *, run_mode, as_of, confirmed) -> tuple[str, ...]:
        if run_mode not in MODES: raise Invalid("invalid_run_mode")
        cutoff = _utc_key(as_of) if as_of is not None else None
        out = tuple(r[0] for r in self.db.execute("SELECT url_digest FROM primary_news_taints WHERE run_mode = ? AND confirmed = ? AND (? IS NULL OR retrieved_utc <= ?) ORDER BY url_digest", (run_mode, confirmed, cutoff, cutoff)))
        for td in out: fingerprint(td)
        return out
    def load_taints(self, *, run_mode, as_of=None) -> tuple[str, ...]: return self._load_digests(run_mode=run_mode, as_of=as_of, confirmed=0)
    def load_conflicts(self, *, run_mode, as_of=None) -> tuple[str, ...]: return self._load_digests(run_mode=run_mode, as_of=as_of, confirmed=1)
    def close(self): self.db.close()
    def __enter__(self): return self
    def __exit__(self, *args): self.close()
def evaluate_primary_news(as_of, *, items=(), diagnostic=None, run_mode="synthetic_test", max_age_seconds=DEFAULT_MAX_AGE_SECONDS, tainted_digests=(), conflict_digests=()) -> dict:
    cutoff = instant(as_of)
    if run_mode not in MODES: raise Invalid("invalid_run_mode")
    max_age = timedelta(seconds=integer(max_age_seconds, 1, 31_557_600))
    stored_taints, stored_conflicts = tuple(tainted_digests), tuple(conflict_digests)
    for td in stored_taints + stored_conflicts: fingerprint(td)
    if diagnostic is not None and diagnostic.status not in DIAG_STATUSES: raise Invalid("invalid_diagnostic")
    if diagnostic is not None and diagnostic.run_mode != run_mode: raise Invalid("mixed_run_mode")
    diag_time = instant(diagnostic.retrieved_at) if diagnostic and diagnostic.retrieved_at is not None else None
    if diag_time is not None and diag_time > cutoff: raise Invalid("diagnostic_retrieved_after_as_of")
    groups = defaultdict(list)
    for item in items:
        if item.run_mode != run_mode: raise Invalid("mixed_run_mode")
        if instant(item.retrieved_at) > cutoff: raise Invalid("item_retrieved_after_as_of")
        groups[item.item_url].append(item)
    diag_taints = tuple(diagnostic.tainted_digests) if diagnostic else ()
    diag_conflicts = tuple(diagnostic.conflict_digests) if diagnostic else ()
    for td in diag_taints + diag_conflicts: fingerprint(td)
    all_taints, all_conflicts = set(stored_taints) | set(diag_taints), set(stored_conflicts) | set(diag_conflicts)
    conflict_urls = ({digest(u) for u, g in groups.items() if len({(i.title, _utc_key(i.published_at)) for i in g}) > 1}
                     | all_conflicts | {digest(u) for u in groups if digest(u) in all_taints})
    conflicts = max(len(conflict_urls), diagnostic.conflicting_items if diagnostic else 0)
    result = dict(schema_version=1, source_id=SOURCE_ID, run_mode=run_mode, as_of=as_of,
                  max_age_seconds=max_age_seconds, news_status="BLOCK", empty_day=False, publishable=False,
                  live_verified=False, fresh_items=[], fresh_count=0, stale_count=0, conflicting_count=conflicts)
    if conflicts: return dict(result, reasons=["conflicting_news_evidence"])
    if diagnostic and diagnostic.status not in ("parsed", "empty_feed"): return dict(result, reasons=[diagnostic.status])
    canonical = [min(groups[u], key=lambda i: (_utc_key(i.retrieved_at), i.retrieved_at, i.published_at, i.payload_sha256)) for u in sorted(groups)]
    item_digests = {_item_digest(i) for i in canonical}
    diag_fresh = bool(diagnostic and diag_time is not None and cutoff - diag_time <= max_age)
    diag_matches = bool(diagnostic and diagnostic.status == "parsed" and diagnostic.accepted_items > 0
                        and len(diagnostic.accepted_digests) == diagnostic.accepted_items and set(diagnostic.accepted_digests) <= item_digests)
    if diagnostic and ((diagnostic.status == "parsed" and not diag_matches) or (diagnostic.status == "empty_feed" and (diagnostic.accepted_items or diagnostic.rejected_items or diagnostic.accepted_digests))):
        return dict(result, reasons=["missing_news_evidence"])
    fresh = sorted((i for i in canonical if cutoff - instant(i.published_at) <= max_age), key=lambda i: _utc_key(i.published_at), reverse=True)
    if not fresh and not (diag_fresh and diagnostic.rejected_items == 0 and (diagnostic.status == "empty_feed" or diag_matches)):
        return dict(result, reasons=["rejected_feed" if diagnostic and diagnostic.rejected_items > 0 else "missing_news_evidence"])
    keys = ("source_id", "tier", "item_url", "title", "published_at", "retrieved_at", "payload_sha256")
    return dict(result, news_status="PASS", empty_day=not fresh, publishable=True,
                reasons=[] if fresh else ["empty_news_day"], fresh_count=len(fresh),
                fresh_items=[{k: getattr(i, k) for k in keys} for i in fresh], stale_count=len(canonical) - len(fresh))
def render_combined_daily_brief(market_assessment, news_assessment, *, sector_notes=()) -> dict:
    if news_assessment.get("news_status") != "PASS": raise Invalid("publication_blocked:" + ",".join(news_assessment.get("reasons", ())))
    if market_assessment.get("market_status") != "PASS": raise Invalid("publication_blocked:" + ",".join(market_assessment.get("reasons", ())))
    if market_assessment.get("run_mode") not in MODES or market_assessment.get("run_mode") != news_assessment.get("run_mode"): raise Invalid("publication_blocked:mismatched_run_mode")
    try:
        cutoff = instant(market_assessment.get("as_of"))
        if instant(news_assessment.get("as_of")) != cutoff: raise Invalid("mismatched_as_of")
    except Invalid: raise Invalid("publication_blocked:mismatched_as_of") from None
    try: max_age = timedelta(seconds=integer(news_assessment.get("max_age_seconds"), 1, 31_557_600))
    except Invalid: raise Invalid("publication_blocked:invalid_news_assessment") from None
    empty_day, fresh = news_assessment.get("empty_day"), news_assessment.get("fresh_items", ())
    if (news_assessment.get("publishable") is not True or news_assessment.get("live_verified") is not False
            or news_assessment.get("conflicting_count") != 0 or type(news_assessment.get("conflicting_count")) is not int
            or type(empty_day) is not bool or news_assessment.get("reasons") != (["empty_news_day"] if empty_day else [])
            or not isinstance(fresh, (list, tuple)) or empty_day == bool(fresh)
            or any(not _valid_news_row(row, cutoff, max_age) for row in fresh) or len({row["item_url"] for row in fresh}) != len(fresh)):
        raise Invalid("publication_blocked:invalid_news_assessment")
    news_lines = ("No fresh sourced primary news within window; empty material-news day disclosed.",) if empty_day else tuple(
        f"[{row['published_at']}] ({row['source_id']} Tier {row['tier']}) {row['title']} | {row['item_url']}" for row in fresh)
    return render_369_daily_brief(market_assessment, news_items=news_lines, sector_notes=sector_notes)
def sanitize_news_receipt(news_assessment) -> dict:
    integer(news_assessment.get("schema_version"), 1, 1); instant(news_assessment.get("as_of")); integer(news_assessment.get("max_age_seconds"), 1, 31_557_600)
    if (news_assessment.get("source_id") != SOURCE_ID or news_assessment.get("run_mode") not in MODES
            or news_assessment.get("news_status") not in ("PASS", "BLOCK") or news_assessment.get("live_verified") is not False
            or any(type(news_assessment.get(k)) is not bool for k in ("empty_day", "publishable"))):
        raise Invalid("invalid_news_assessment")
    for k in ("fresh_count", "stale_count", "conflicting_count"): integer(news_assessment.get(k), 0, 100_000)
    reasons, fresh = news_assessment.get("reasons"), news_assessment.get("fresh_items")
    if type(reasons) is not list or any(type(r) is not str or r not in ALLOWED_REASONS for r in reasons): raise Invalid("invalid_reasons")
    if news_assessment["news_status"] == "PASS" and (news_assessment["conflicting_count"] != 0 or reasons != (["empty_news_day"] if news_assessment["empty_day"] else [])): raise Invalid("invalid_news_assessment")
    if not isinstance(fresh, (list, tuple)): raise Invalid("invalid_news_assessment")
    digests = []
    for row in fresh:
        if not isinstance(row, dict): raise Invalid("invalid_news_assessment")
        _validate_url(row.get("item_url")); instant(row.get("published_at")); fingerprint(row.get("payload_sha256"))
        if not row["item_url"].startswith(ALLOWED_ITEM_PREFIX): raise Invalid("out_of_scope_item")
        digests.append(digest({k: row[k] for k in ("item_url", "published_at", "payload_sha256")}))
    keys = ("schema_version", "source_id", "run_mode", "as_of", "max_age_seconds", "news_status", "empty_day", "publishable", "live_verified", "fresh_count", "stale_count", "conflicting_count")
    return dict({k: news_assessment[k] for k in keys}, reasons=list(reasons), item_digests=digests)
