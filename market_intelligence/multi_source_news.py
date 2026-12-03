"""Offline multi-source primary news parsers, SQLite store, gate, and brief."""

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta
from email.utils import parsedate_to_datetime
import json, re, sqlite3
from urllib.parse import urlsplit
from xml.etree import ElementTree
from . import store
from .index_brief_369 import render_369_daily_brief
from .models import MODES, UTC, Invalid, digest, fingerprint, instant, integer, stamp, text

MAX_BODY_BYTES, MAX_ITEMS, DEFAULT_MAX_AGE_SECONDS = 512_000, 500, 2_678_400
PER_SOURCE_MAX_ATTEMPTS = 3
CATEGORY_ORDER = ("a_share_disclosure", "hk_connect", "macro", "us_tech")
SEC_ALLOWED_FORMS = frozenset({"8-K", "10-Q", "10-K", "6-K", "20-F"})
SOURCE_REGISTRY = {
    "fed_press": {"category": "macro", "format": "rss", "allowed_queries": (),
                  "prefixes": ("https://www.federalreserve.gov/newsevents/pressreleases/",)},
    "bls_macro": {"category": "macro", "format": "rss", "allowed_queries": (),
                  "prefixes": ("https://www.bls.gov/news.release/",)},
    "hkex_news": {"category": "hk_connect", "format": "rss", "allowed_queries": ("sc_lang=en", "sc_lang=zh-HK"),
                  "prefixes": ("https://www.hkex.com.hk/",)},
    "nvidia_ir": {"category": "us_tech", "format": "rss", "allowed_queries": (),
                  "prefixes": ("https://nvidianews.nvidia.com/", "https://investor.nvidia.com/")},
    "sec_edgar": {"category": "us_tech", "format": "sec_json", "allowed_queries": (),
                  "prefixes": ("https://www.sec.gov/Archives/edgar/data/",)},
    "cninfo_disclosure": {"category": "a_share_disclosure", "format": "cninfo_json", "allowed_queries": (),
                          "prefixes": ("https://static.cninfo.com.cn/",)},
}
ALLOWED_REASONS = frozenset({
    "empty_news_day", "partial_source_degradation", "missing_news_evidence", "required_source_unavailable",
    "conflicting_news_evidence", "conflicting_feed", "invalid_body", "invalid_encoding", "unsafe_xml",
    "invalid_xml", "invalid_json", "invalid_feed", "rejected_feed",
})
DIAG_STATUSES = ALLOWED_REASONS | {"parsed", "empty_feed"}
_MS_MIN, _MS_MAX = 1_000_000_000_000, 4_102_444_800_000

def _utc_key(value):
    dt = instant(value)
    return f"{dt.year:04d}-{dt.month:02d}-{dt.day:02d}T{dt.hour:02d}:{dt.minute:02d}:{dt.second:02d}.{dt.microsecond:06d}Z"
def _utc_us(value):
    dt = instant(value)
    return ((dt.toordinal() * 86_400 + dt.hour * 3600 + dt.minute * 60 + dt.second) * 1_000_000) + dt.microsecond
def _item_digest(item): return digest((item.source_id, item.item_url, item.title, _utc_key(item.published_at)))
def _validate_title(title):
    if any(c in "\r\n\t\u2028\u2029" or 127 <= ord(c) <= 159 for c in text(title, "title", 512)): raise Invalid("invalid title")
def _in_scope(url, source_id): return any(url.startswith(p) for p in SOURCE_REGISTRY[source_id]["prefixes"])
def _validate_url(url, source_id=None, *, require_scope=False):
    text(url, "locator", 2048)
    if any(not 33 <= ord(c) <= 126 or c in "#%\\" for c in url) or url.count("?") > 1: raise Invalid("unsafe_path")
    try:
        parsed = urlsplit(url); port = parsed.port
    except ValueError as exc: raise Invalid("unsafe locator") from exc
    if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password or parsed.fragment or port not in (None, 443):
        raise Invalid("unsafe locator")
    if "//" in parsed.path or any(p in (".", "..") for p in parsed.path.split("/")): raise Invalid("unsafe_path")
    allowed_q = SOURCE_REGISTRY[source_id]["allowed_queries"] if source_id in SOURCE_REGISTRY else ()
    if "?" in url and (not parsed.query or parsed.query not in allowed_q): raise Invalid("unsafe_path")
    if require_scope and (source_id not in SOURCE_REGISTRY or not _in_scope(url, source_id)): raise Invalid("out_of_scope_item")
    if require_scope and source_id == "cninfo_disclosure" and not parsed.path.lower().endswith(".pdf"):
        raise Invalid("out_of_scope_item")

@dataclass(frozen=True)
class SourceParseDiagnostic:
    source_id: str; status: str; total_items: int = 0; accepted_items: int = 0; duplicate_items: int = 0
    conflicting_items: int = 0; rejected_items: int = 0; out_of_scope_items: int = 0
    retrieved_at: str | None = None; run_mode: str | None = None
    accepted_digests: tuple[str, ...] = (); tainted_digests: tuple[str, ...] = (); conflict_digests: tuple[str, ...] = ()

@dataclass(frozen=True)
class SourcedNewsItem:
    source_id: str; category: str; tier: str; item_url: str; title: str
    published_at: str; retrieved_at: str; run_mode: str; payload_sha256: str
    def __post_init__(self):
        if self.source_id not in SOURCE_REGISTRY or self.tier != "A": raise Invalid("invalid_source_metadata")
        if self.category != SOURCE_REGISTRY[self.source_id]["category"]: raise Invalid("invalid_source_metadata")
        if self.run_mode not in MODES: raise Invalid("invalid_run_mode")
        _validate_url(self.item_url, self.source_id, require_scope=True)
        _validate_title(self.title)
        if instant(self.published_at) > instant(self.retrieved_at): raise Invalid("published_after_retrieval")
        fingerprint(self.payload_sha256)

def _decode_utf8(body):
    if type(body) is not bytes or not 0 < len(body) <= MAX_BODY_BYTES: return None, "invalid_body"
    try: raw = body.decode("utf-8")
    except UnicodeDecodeError: return None, "invalid_encoding"
    if "\x00" in raw: return None, "invalid_encoding"
    return raw, None

def _finalize_parsed_rows(source_id, body, retrieved_at, run_mode, total, groups, tainted, frag_tainted, rejected, out_of_scope):
    accepted, payload_sha256, category, duplicates, conflicts, conf_urls = [], digest(body), SOURCE_REGISTRY[source_id]["category"], 0, 0, set()
    for link, rows in groups.items():
        if len({(t, k) for t, _, k in rows}) > 1 or link in frag_tainted: conflicts += len(rows); conf_urls.add(link)
        elif link in tainted: rejected += len(rows)
        else:
            title, published, _ = rows[0]
            accepted.append(SourcedNewsItem(source_id, category, "A", link, title, published, retrieved_at, run_mode, payload_sha256))
            duplicates += len(rows) - 1
    tainted_digests = tuple(sorted(digest(u) for u in (tainted | frag_tainted) - conf_urls))
    conflict_digests = tuple(sorted(digest(u) for u in conf_urls))
    if conflicts:
        return SourceParseDiagnostic(source_id, "conflicting_feed", total, 0, duplicates, conflicts, rejected, out_of_scope, retrieved_at, run_mode, (), tainted_digests, conflict_digests), ()
    status = "parsed" if accepted else "rejected_feed" if rejected else "empty_feed"
    accepted.sort(key=lambda item: (_utc_key(item.published_at), item.item_url))
    return SourceParseDiagnostic(source_id, status, total, len(accepted), duplicates, 0, rejected, out_of_scope, retrieved_at, run_mode, tuple(_item_digest(i) for i in accepted), tainted_digests, conflict_digests), tuple(accepted)

def _xml_field(item, name):
    fields = item.findall(name)
    if len(fields) != 1 or len(fields[0]): raise Invalid("invalid item field")
    return fields[0].text or ""

def parse_source_rss(source_id, body, *, retrieved_at, run_mode="synthetic_test"
                     ) -> tuple[SourceParseDiagnostic, tuple[SourcedNewsItem, ...]]:
    if source_id not in SOURCE_REGISTRY or SOURCE_REGISTRY[source_id]["format"] != "rss": raise Invalid("unsupported_source_format")
    retrieved = instant(retrieved_at)
    if run_mode not in MODES: raise Invalid("invalid_run_mode")
    diag = lambda st: (SourceParseDiagnostic(source_id, st, retrieved_at=retrieved_at, run_mode=run_mode), ())
    xml, err = _decode_utf8(body)
    if err: return diag(err)
    enc = re.match(r"""^\ufeff?<\?xml\s+[^?]*?\bencoding\s*=\s*(['"])([^'"]*)\1""", xml)
    if enc and enc[2].lower() not in {"utf-8", "utf8", "us-ascii"}: return diag("invalid_encoding")
    if re.search(r"<!\s*(?:DOCTYPE|ENTITY)\b", xml, re.IGNORECASE): return diag("unsafe_xml")
    try: root = ElementTree.fromstring(xml)
    except ElementTree.ParseError: return diag("invalid_xml")
    if (root.tag != "rss" or root.get("version") != "2.0" or len(root) != 1 or root[0].tag != "channel"
            or not ((ch := root[0].find("title")) is not None and (ch.text or "").strip())
            or len(items := root[0].findall("item")) > MAX_ITEMS):
        return diag("invalid_feed")
    groups, tainted, frag_tainted, rejected, out_of_scope = defaultdict(list), set(), set(), 0, 0
    allowed_q = SOURCE_REGISTRY[source_id]["allowed_queries"]
    for item in items:
        try:
            title = _xml_field(item, "title").strip(" "); _validate_title(title)
            link = _xml_field(item, "link").strip(" "); _validate_url(link, source_id)
            published = stamp(parsedate_to_datetime(_xml_field(item, "pubDate").strip()))
            if instant(published) > retrieved: raise Invalid("published_after_retrieval")
        except (ValueError, OverflowError):
            rejected += 1
            for field in item.findall("link"):
                raw = (field.text or "").strip(); base = raw.split("#", 1)[0]
                if _in_scope(base, source_id) and ("?" not in base or base.split("?", 1)[1] in allowed_q):
                    (frag_tainted if "#" in raw else tainted).add(base)
            continue
        if not _in_scope(link, source_id): out_of_scope += 1; continue
        groups[link].append((title, published, _utc_key(published)))
    return _finalize_parsed_rows(source_id, body, retrieved_at, run_mode, len(items), groups, tainted, frag_tainted, rejected, out_of_scope)

def _load_json_dict(body):
    raw, err = _decode_utf8(body)
    if err: return None, err
    try: data = json.loads(raw, parse_constant=lambda c: (_ for _ in ()).throw(ValueError(c)))
    except ValueError: return None, "invalid_json"
    return (data, None) if isinstance(data, dict) else (None, "invalid_feed")

def parse_sec_edgar_submissions(body, *, retrieved_at, run_mode="synthetic_test", allowed_forms=SEC_ALLOWED_FORMS
                                ) -> tuple[SourceParseDiagnostic, tuple[SourcedNewsItem, ...]]:
    source_id, retrieved = "sec_edgar", instant(retrieved_at)
    if run_mode not in MODES: raise Invalid("invalid_run_mode")
    forms = frozenset(allowed_forms)
    if not forms or not forms <= SEC_ALLOWED_FORMS or any(type(f) is not str for f in forms):
        raise Invalid("invalid_allowed_forms")
    diag = lambda st: (SourceParseDiagnostic(source_id, st, retrieved_at=retrieved_at, run_mode=run_mode), ())
    data, err = _load_json_dict(body)
    if err: return diag(err)
    cik, name = data.get("cik"), data.get("name")
    recent = (data.get("filings") or {}).get("recent") if isinstance(data.get("filings"), dict) else None
    if (type(cik) is not str or not re.fullmatch(r"\d{1,10}", cik) or int(cik) <= 0
            or type(name) is not str or not isinstance(recent, dict)):
        return diag("invalid_feed")
    try: name = name.strip(" "); _validate_title(name)
    except Invalid: return diag("invalid_feed")
    cols = [recent.get(k) for k in ("accessionNumber", "form", "acceptanceDateTime", "primaryDocument")]
    if any(type(c) is not list for c in cols) or len({len(c) for c in cols}) != 1 or len(cols[0]) > MAX_ITEMS:
        return diag("invalid_feed")
    groups, tainted, frag_tainted, rejected, out_of_scope, cik_int = defaultdict(list), set(), set(), 0, 0, int(cik)
    for acc, form, accepted_at, doc in zip(*cols):
        if type(form) is str and form not in forms: out_of_scope += 1; continue
        cand_url = None
        try:
            if type(form) is not str or form not in forms: raise Invalid("invalid_form")
            if type(acc) is not str or not re.fullmatch(r"\d{10}-\d{2}-\d{6}", acc): raise Invalid("invalid_accession")
            if type(doc) is not str or not re.fullmatch(r"[A-Za-z0-9._-]{1,128}", doc) or doc in (".", ".."):
                if type(doc) is str and "#" in doc and re.fullmatch(r"[A-Za-z0-9._-]{1,128}", base_doc := doc.split("#", 1)[0]) and base_doc not in (".", ".."):
                    frag_tainted.add(f"https://www.sec.gov/Archives/edgar/data/{cik_int}/{acc.replace('-', '')}/{base_doc}")
                raise Invalid("invalid_doc")
            cand_url = f"https://www.sec.gov/Archives/edgar/data/{cik_int}/{acc.replace('-', '')}/{doc}"
            _validate_url(cand_url, source_id, require_scope=True)
            pub_dt = instant(accepted_at)
            if pub_dt > retrieved: raise Invalid("published_after_retrieval")
            published = stamp(pub_dt); title = f"{name} [{form}] {acc} ({doc})"; _validate_title(title)
        except Invalid:
            rejected += 1
            if cand_url and _in_scope(cand_url, source_id): tainted.add(cand_url)
            continue
        groups[cand_url].append((title, published, _utc_key(published)))
    return _finalize_parsed_rows(source_id, body, retrieved_at, run_mode, len(cols[0]), groups, tainted, frag_tainted, rejected, out_of_scope)

def parse_cninfo_announcements(body, *, retrieved_at, run_mode="synthetic_test"
                               ) -> tuple[SourceParseDiagnostic, tuple[SourcedNewsItem, ...]]:
    source_id, retrieved = "cninfo_disclosure", instant(retrieved_at)
    if run_mode not in MODES: raise Invalid("invalid_run_mode")
    diag = lambda st: (SourceParseDiagnostic(source_id, st, retrieved_at=retrieved_at, run_mode=run_mode), ())
    data, err = _load_json_dict(body)
    if err: return diag(err)
    rows = data.get("announcements")
    if type(rows) is not list or len(rows) > MAX_ITEMS: return diag("invalid_feed")
    groups, tainted, frag_tainted, rejected = defaultdict(list), set(), set(), 0
    for row in rows:
        cand_url = None
        try:
            if not isinstance(row, dict): raise Invalid("invalid_row")
            code, sname, raw_title, ts, rel = (row.get(k) for k in ("secCode", "secName", "announcementTitle", "announcementTime", "adjunctUrl"))
            if type(rel) is not str or not rel or rel.startswith("/") or "://" in rel: raise Invalid("invalid_adjunct")
            cand_url = f"https://static.cninfo.com.cn/{rel.strip(' ')}"
            _validate_url(cand_url, source_id, require_scope=True)
            if type(code) is not str or not re.fullmatch(r"[0-9A-Za-z]{4,10}", code): raise Invalid("invalid_code")
            if type(sname) is not str or type(raw_title) is not str: raise Invalid("invalid_title")
            clean_title = re.sub(r"</?em>", "", raw_title).strip(" ")
            if "<" in clean_title or ">" in clean_title: raise Invalid("unsafe_html")
            sname = sname.strip(" ")
            _validate_title(sname)
            _validate_title(clean_title)
            title = f"[{code} {sname}] {clean_title}"
            _validate_title(title)
            if type(ts) is not int or not _MS_MIN <= ts <= _MS_MAX: raise Invalid("invalid_timestamp")
            pub_dt = datetime.fromtimestamp(ts / 1000, tz=UTC)
            if pub_dt > retrieved: raise Invalid("published_after_retrieval")
            published = stamp(pub_dt)
        except Invalid:
            rejected += 1
            if cand_url:
                raw_c = cand_url.strip(); base_c = raw_c.split("#", 1)[0]
                if _in_scope(base_c, source_id) and "?" not in base_c: (frag_tainted if "#" in raw_c else tainted).add(base_c)
            continue
        groups[cand_url].append((title, published, _utc_key(published)))
    return _finalize_parsed_rows(source_id, body, retrieved_at, run_mode, len(rows), groups, tainted, frag_tainted, rejected, 0)

class MultiSourceNewsStore:
    def __init__(self, path):
        self.db = sqlite3.connect(store.external_path(path))
        try:
            self.db.execute("CREATE TABLE IF NOT EXISTS multi_news_items (source_id TEXT NOT NULL, category TEXT NOT NULL, tier TEXT NOT NULL, item_url TEXT NOT NULL, title TEXT NOT NULL, published_at TEXT NOT NULL, published_utc TEXT NOT NULL, retrieved_at TEXT NOT NULL, retrieved_utc TEXT NOT NULL, run_mode TEXT NOT NULL, payload_sha256 TEXT NOT NULL, UNIQUE(source_id, item_url, title, published_utc, run_mode))")
            self.db.execute("CREATE TABLE IF NOT EXISTS multi_news_taints (source_id TEXT NOT NULL, url_digest TEXT NOT NULL, retrieved_utc TEXT NOT NULL, run_mode TEXT NOT NULL, confirmed INTEGER NOT NULL, UNIQUE(source_id, url_digest, run_mode, confirmed))")
        except sqlite3.Error: self.close(); raise
    def put_items(self, items, *, diagnostic=None):
        batch = tuple(items)
        if any(not isinstance(i, SourcedNewsItem) for i in batch): raise Invalid("invalid_item")
        t_digests = tuple(diagnostic.tainted_digests) if diagnostic else ()
        c_digests = tuple(diagnostic.conflict_digests) if diagnostic else ()
        with self.db:
            self.db.executemany(
                "INSERT INTO multi_news_items VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(source_id, item_url, title, published_utc, run_mode) DO UPDATE SET retrieved_at=excluded.retrieved_at, retrieved_utc=excluded.retrieved_utc, payload_sha256=excluded.payload_sha256 WHERE excluded.retrieved_utc < multi_news_items.retrieved_utc",
                ((i.source_id, i.category, i.tier, i.item_url, i.title, i.published_at, _utc_key(i.published_at), i.retrieved_at, _utc_key(i.retrieved_at), i.run_mode, i.payload_sha256) for i in batch))
            if diagnostic and (t_digests or c_digests):
                if diagnostic.source_id not in SOURCE_REGISTRY or diagnostic.run_mode not in MODES or diagnostic.status not in DIAG_STATUSES: raise Invalid("invalid_diagnostic")
                ret_utc = _utc_key(diagnostic.retrieved_at)
                entries = [(diagnostic.source_id, td, ret_utc, diagnostic.run_mode, 0) for td in t_digests] + [
                    (diagnostic.source_id, cd, ret_utc, diagnostic.run_mode, 1) for cd in c_digests]
                for _, d, _, _, _ in entries: fingerprint(d)
                self.db.executemany("INSERT INTO multi_news_taints VALUES (?,?,?,?,?) ON CONFLICT(source_id, url_digest, run_mode, confirmed) DO UPDATE SET retrieved_utc=excluded.retrieved_utc WHERE excluded.retrieved_utc < multi_news_taints.retrieved_utc", entries)
    def load_items(self, *, run_mode, as_of=None, source_id=None) -> tuple[SourcedNewsItem, ...]:
        if run_mode not in MODES or (source_id is not None and source_id not in SOURCE_REGISTRY): raise Invalid("invalid_query")
        cutoff = _utc_key(as_of) if as_of is not None else None
        rows = self.db.execute("SELECT source_id, category, tier, item_url, title, published_at, retrieved_at, run_mode, payload_sha256 FROM multi_news_items WHERE run_mode = ? AND (? IS NULL OR source_id = ?) AND (? IS NULL OR retrieved_utc <= ?) ORDER BY published_utc DESC, source_id ASC, item_url ASC, title ASC", (run_mode, source_id, source_id, cutoff, cutoff))
        return tuple(SourcedNewsItem(*row) for row in rows)
    def _load_pairs(self, *, run_mode, as_of, source_id, confirmed) -> tuple[tuple[str, str], ...]:
        if run_mode not in MODES or (source_id is not None and source_id not in SOURCE_REGISTRY): raise Invalid("invalid_query")
        cutoff = _utc_key(as_of) if as_of is not None else None
        out = tuple((r[0], r[1]) for r in self.db.execute("SELECT source_id, url_digest FROM multi_news_taints WHERE run_mode = ? AND confirmed = ? AND (? IS NULL OR source_id = ?) AND (? IS NULL OR retrieved_utc <= ?) ORDER BY source_id, url_digest", (run_mode, confirmed, source_id, source_id, cutoff, cutoff)))
        for sid, d in out:
            if sid not in SOURCE_REGISTRY: raise Invalid("invalid_source_metadata")
            fingerprint(d)
        return out
    def load_taints(self, *, run_mode, as_of=None, source_id=None): return self._load_pairs(run_mode=run_mode, as_of=as_of, source_id=source_id, confirmed=0)
    def load_conflicts(self, *, run_mode, as_of=None, source_id=None): return self._load_pairs(run_mode=run_mode, as_of=as_of, source_id=source_id, confirmed=1)
    def close(self): self.db.close()
    def __enter__(self): return self
    def __exit__(self, *args): self.close()

def _parse_pairs(pairs):
    by_src = defaultdict(set)
    for pair in tuple(pairs):
        if not isinstance(pair, tuple) or len(pair) != 2 or pair[0] not in SOURCE_REGISTRY: raise Invalid("invalid_digest_pair")
        fingerprint(pair[1]); by_src[pair[0]].add(pair[1])
    return by_src

def evaluate_multi_source_news(as_of, *, items=(), diagnostics=(), run_mode="synthetic_test",
                               max_age_seconds=DEFAULT_MAX_AGE_SECONDS, tainted_digests=(),
                               conflict_digests=(), required_sources=()) -> dict:
    cutoff, max_age = instant(as_of), timedelta(seconds=integer(max_age_seconds, 1, 31_557_600))
    if run_mode not in MODES: raise Invalid("invalid_run_mode")
    req_sources = tuple(required_sources)
    if any(s not in SOURCE_REGISTRY for s in req_sources): raise Invalid("unknown_required_source")
    stored_taints, stored_conflicts = _parse_pairs(tainted_digests), _parse_pairs(conflict_digests)
    diags = {}
    for d in tuple(diagnostics):
        if d.source_id not in SOURCE_REGISTRY or d.status not in DIAG_STATUSES: raise Invalid("invalid_diagnostic")
        if d.source_id in diags: raise Invalid("duplicate_source_diagnostic")
        if d.run_mode != run_mode: raise Invalid("mixed_run_mode")
        if d.retrieved_at is not None and instant(d.retrieved_at) > cutoff: raise Invalid("diagnostic_retrieved_after_as_of")
        for x in tuple(d.tainted_digests) + tuple(d.conflict_digests): fingerprint(x)
        diags[d.source_id] = d
    by_source = defaultdict(lambda: defaultdict(list))
    for item in tuple(items):
        if item.run_mode != run_mode: raise Invalid("mixed_run_mode")
        if instant(item.retrieved_at) > cutoff: raise Invalid("item_retrieved_after_as_of")
        by_source[item.source_id][item.item_url].append(item)
    active = sorted(set(by_source) | set(diags) | set(stored_taints) | set(stored_conflicts) | set(req_sources))
    source_statuses, all_fresh, total_stale, total_conflicts = {}, [], 0, 0
    for sid in active:
        groups, d = by_source[sid], diags.get(sid)
        diag_t = set(d.tainted_digests) if d else set(); diag_c = set(d.conflict_digests) if d else set()
        conf_urls = ({digest(u) for u, g in groups.items() if len({(i.title, _utc_key(i.published_at)) for i in g}) > 1}
                     | stored_conflicts[sid] | diag_c | {digest(u) for u in groups if digest(u) in (stored_taints[sid] | diag_t)})
        conflicts = max(len(conf_urls), d.conflicting_items if d else 0)
        total_conflicts += conflicts
        if conflicts:
            source_statuses[sid] = {"status": "BLOCK", "fresh_count": 0, "stale_count": 0, "conflicting_count": conflicts, "empty_day": False, "reasons": ["conflicting_news_evidence"]}
            continue
        canonical = [min(groups[u], key=lambda i: (_utc_key(i.retrieved_at), i.retrieved_at, i.published_at, i.payload_sha256)) for u in sorted(groups)]
        fresh = sorted((i for i in canonical if cutoff - instant(i.published_at) <= max_age), key=lambda i: _utc_key(i.published_at), reverse=True)
        stale = len(canonical) - len(fresh)
        total_stale += stale
        if d and d.status not in ("parsed", "empty_feed"):
            source_statuses[sid] = {"status": "degraded", "fresh_count": 0, "stale_count": stale, "conflicting_count": 0, "empty_day": False, "reasons": [d.status]}
            continue
        item_digests = {_item_digest(i) for i in canonical}
        diag_time = instant(d.retrieved_at) if d and d.retrieved_at is not None else None
        diag_fresh = bool(d and diag_time is not None and cutoff - diag_time <= max_age)
        diag_matches = bool(d and d.status == "parsed" and d.accepted_items > 0 and len(d.accepted_digests) == d.accepted_items and set(d.accepted_digests) <= item_digests)
        if d and ((d.status == "parsed" and not diag_matches) or (d.status == "empty_feed" and (d.accepted_items or d.rejected_items or d.accepted_digests))):
            source_statuses[sid] = {"status": "degraded", "fresh_count": 0, "stale_count": stale, "conflicting_count": 0, "empty_day": False, "reasons": ["missing_news_evidence"]}
            continue
        if not fresh and not (diag_fresh and d.rejected_items == 0 and (d.status == "empty_feed" or diag_matches)):
            rejected = d.rejected_items > 0 if d else bool(stored_taints[sid])
            reason = "rejected_feed" if rejected else "missing_news_evidence"
            source_statuses[sid] = {"status": "degraded", "fresh_count": 0, "stale_count": stale, "conflicting_count": 0, "empty_day": False, "reasons": [reason]}
            continue
        all_fresh.extend(fresh)
        source_statuses[sid] = {"status": "PASS", "fresh_count": len(fresh), "stale_count": stale, "conflicting_count": 0,
                                "empty_day": not fresh, "reasons": [] if fresh else ["empty_news_day"]}
    cat_rank = {c: idx for idx, c in enumerate(CATEGORY_ORDER)}
    all_fresh.sort(key=lambda i: (cat_rank[i.category], -_utc_us(i.published_at), i.source_id, i.item_url))
    base = dict(schema_version=1, run_mode=run_mode, as_of=as_of, max_age_seconds=max_age_seconds,
                news_status="BLOCK", empty_day=False, publishable=False, live_verified=False,
                source_statuses=source_statuses, degraded_sources=sorted(s for s, st in source_statuses.items() if st["status"] == "degraded"),
                fresh_items=[], fresh_count=0, stale_count=total_stale, conflicting_count=total_conflicts)
    if total_conflicts: return dict(base, reasons=["conflicting_news_evidence"])
    if any(source_statuses[s]["status"] != "PASS" for s in req_sources): return dict(base, reasons=["required_source_unavailable"])
    passing = [s for s, st in source_statuses.items() if st["status"] == "PASS"]
    if not passing: return dict(base, reasons=["missing_news_evidence"])
    keys = ("source_id", "category", "tier", "item_url", "title", "published_at", "retrieved_at", "payload_sha256")
    reasons = (["empty_news_day"] if not all_fresh else []) + (["partial_source_degradation"] if base["degraded_sources"] else [])
    return dict(base, news_status="PASS", empty_day=not all_fresh, publishable=True, reasons=reasons,
                fresh_count=len(all_fresh), fresh_items=[{k: getattr(i, k) for k in keys} for i in all_fresh])

def _valid_multi_row(row, cutoff, max_age):
    try:
        sid = row.get("source_id") if isinstance(row, dict) else None
        if sid not in SOURCE_REGISTRY or row.get("tier") != "A" or row.get("category") != SOURCE_REGISTRY[sid]["category"]: return False
        _validate_title(row.get("title")); _validate_url(row.get("item_url"), sid, require_scope=True)
        pub, ret = instant(row.get("published_at")), instant(row.get("retrieved_at"))
        return pub <= ret <= cutoff and cutoff - pub <= max_age
    except Invalid: return False

def render_multi_source_daily_brief(market_assessment, news_assessment, *, sector_notes=()) -> dict:
    if news_assessment.get("news_status") != "PASS": raise Invalid("publication_blocked:" + ",".join(news_assessment.get("reasons", ())))
    if market_assessment.get("market_status") != "PASS": raise Invalid("publication_blocked:" + ",".join(market_assessment.get("reasons", ())))
    if market_assessment.get("run_mode") not in MODES or market_assessment.get("run_mode") != news_assessment.get("run_mode"): raise Invalid("publication_blocked:mismatched_run_mode")
    try:
        cutoff = instant(market_assessment.get("as_of"))
        if instant(news_assessment.get("as_of")) != cutoff: raise Invalid("mismatched_as_of")
    except Invalid: raise Invalid("publication_blocked:mismatched_as_of") from None
    try: max_age = timedelta(seconds=integer(news_assessment.get("max_age_seconds"), 1, 31_557_600))
    except Invalid: raise Invalid("publication_blocked:invalid_news_assessment") from None
    empty_day, fresh, degraded = news_assessment.get("empty_day"), news_assessment.get("fresh_items", ()), news_assessment.get("degraded_sources", ())
    statuses = news_assessment.get("source_statuses", {})
    expected_reasons = (["empty_news_day"] if empty_day is True else []) + (["partial_source_degradation"] if degraded else [])
    if (news_assessment.get("publishable") is not True or news_assessment.get("live_verified") is not False
            or type(news_assessment.get("conflicting_count")) is not int or news_assessment.get("conflicting_count") != 0
            or type(empty_day) is not bool or not isinstance(fresh, (list, tuple)) or empty_day == bool(fresh)
            or not isinstance(degraded, (list, tuple)) or list(degraded) != sorted(set(degraded)) or any(s not in SOURCE_REGISTRY for s in degraded)
            or not isinstance(statuses, dict) or any(not isinstance(st, dict) or st.get("status") == "BLOCK" or st.get("conflicting_count", 0) != 0 for st in statuses.values())
            or news_assessment.get("reasons") != expected_reasons
            or any(not _valid_multi_row(row, cutoff, max_age) for row in fresh)
            or len({(row["source_id"], row["item_url"]) for row in fresh}) != len(fresh)):
        raise Invalid("publication_blocked:invalid_news_assessment")
    lines = ["No fresh sourced primary news within window; empty material-news day disclosed."] if empty_day else [
        f"[{row['category']}] [{row['published_at']}] ({row['source_id']} Tier {row['tier']}) {row['title']} | {row['item_url']}" for row in fresh]
    if degraded: lines.append("Degraded or unavailable news sources disclosed: " + ", ".join(sorted(set(degraded))) + ".")
    return render_369_daily_brief(market_assessment, news_items=tuple(lines), sector_notes=sector_notes)

def sanitize_multi_news_receipt(news_assessment) -> dict:
    integer(news_assessment.get("schema_version"), 1, 1); instant(news_assessment.get("as_of")); integer(news_assessment.get("max_age_seconds"), 1, 31_557_600)
    if (news_assessment.get("run_mode") not in MODES or news_assessment.get("news_status") not in ("PASS", "BLOCK")
            or news_assessment.get("live_verified") is not False or any(type(news_assessment.get(k)) is not bool for k in ("empty_day", "publishable"))):
        raise Invalid("invalid_news_assessment")
    for k in ("fresh_count", "stale_count", "conflicting_count"): integer(news_assessment.get(k), 0, 100_000)
    reasons, fresh, statuses, degraded = (news_assessment.get(k) for k in ("reasons", "fresh_items", "source_statuses", "degraded_sources"))
    if type(reasons) is not list or any(type(r) is not str or r not in ALLOWED_REASONS for r in reasons): raise Invalid("invalid_reasons")
    if type(degraded) is not list or degraded != sorted(set(degraded)) or any(s not in SOURCE_REGISTRY for s in degraded): raise Invalid("invalid_news_assessment")
    if news_assessment["news_status"] == "PASS":
        expected = (["empty_news_day"] if news_assessment["empty_day"] else []) + (["partial_source_degradation"] if degraded else [])
        if news_assessment["conflicting_count"] != 0 or reasons != expected: raise Invalid("invalid_news_assessment")
    if not isinstance(statuses, dict) or not isinstance(fresh, (list, tuple)): raise Invalid("invalid_news_assessment")
    clean_statuses = {}
    for sid, st in sorted(statuses.items()):
        if sid not in SOURCE_REGISTRY or not isinstance(st, dict) or st.get("status") not in ("PASS", "BLOCK", "degraded") or type(st.get("empty_day")) is not bool:
            raise Invalid("invalid_news_assessment")
        for ck in ("fresh_count", "stale_count", "conflicting_count"): integer(st.get(ck), 0, 100_000)
        if news_assessment["news_status"] == "PASS" and (st["status"] == "BLOCK" or st["conflicting_count"] != 0): raise Invalid("invalid_news_assessment")
        sreasons = st.get("reasons")
        if type(sreasons) is not list or any(type(r) is not str or r not in ALLOWED_REASONS for r in sreasons): raise Invalid("invalid_reasons")
        clean_statuses[sid] = {"status": st["status"], "fresh_count": st["fresh_count"], "stale_count": st["stale_count"],
                               "conflicting_count": st["conflicting_count"], "empty_day": st["empty_day"], "reasons": list(sreasons)}
    digests = []
    for row in fresh:
        if not isinstance(row, dict) or row.get("source_id") not in SOURCE_REGISTRY: raise Invalid("invalid_news_assessment")
        _validate_url(row.get("item_url"), row["source_id"], require_scope=True); instant(row.get("published_at")); fingerprint(row.get("payload_sha256"))
        digests.append(digest({k: row[k] for k in ("source_id", "item_url", "published_at", "payload_sha256")}))
    keys = ("schema_version", "run_mode", "as_of", "max_age_seconds", "news_status", "empty_day", "publishable", "live_verified", "fresh_count", "stale_count", "conflicting_count")
    return dict({k: news_assessment[k] for k in keys}, reasons=list(reasons), degraded_sources=list(degraded),
                source_statuses=clean_statuses, item_digests=digests)
