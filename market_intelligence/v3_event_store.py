"""256 MiB WAL SQLite store with full-field point-in-time state versions for V3 Stage 2 events."""

from __future__ import annotations

from contextlib import closing
from datetime import date, datetime
import hashlib
import json
from pathlib import Path
import re
import sqlite3
from typing import Any, Mapping, Sequence
import unicodedata
import uuid

from .models import Invalid, canonical, digest, instant, stamp, text, utc_now
from .store import external_path
from .v2_contracts import V2Taxonomy, load_v2_taxonomy
from .v2_event_ingest import SHANGHAI_TZ, resolve_impact_sectors
from .v2_event_store import TradingCalendar
from .v3_transport import normalize_utc_key, sanitize_utf8_text

_CNINFO_PREFIX_SHELL_RE = re.compile(
    r"^\s*[\[【]\s*[0-9A-Za-z]{4,10}(?:\s*\.\s*(?:SH|SZ|BJ|HK))?\s+([^\]】\n]{1,128}?)\s*[\]】]\s*",
    re.IGNORECASE,
)
_SIX_DIGIT_STOCK_RE = re.compile(
    r"(?<!\d)(?:\d{6}\s*\.\s*(?:SH|SZ|BJ|HK)|"
    r"(?:00[0-4]\d{3}|200\d{3}|30[0-9]\d{3}|60[0-5]\d{3}|68[89]\d{3}|900\d{3}|8[2378]\d{4}|43\d{4}|920\d{3}))(?!\d)",
    re.IGNORECASE,
)
_ENTITY_LONG_DIGIT_RE = re.compile(r"\d{6,}")

# Material corporate catalysts vs routine company-governance / intermediary noise (CNINFO & Block 6 filter)
_CRITICAL_CORPORATE_OVERRIDE_RE = re.compile(
    r"(?:"
    r"重大资产重组|发行股份购买资产|吸收合并|要约收购|借壳|控制权变更|实际控制人变更|实控人变更|"
    r"立案调查|立案告知书|行政处罚|终止上市|退市风险|退市风险警示|其他风险警示|"
    r"破产重整|预重整|破产清算|重整计划"
    r")"
)
_ROUTINE_INTERMEDIARY_DOC_RE = re.compile(
    r"(?:"
    r"受托管理事务报告|定期现场检查报告|法律意见书|核查意见|鉴证报告|专项说明|"
    r"募集资金.{0,16}(?:存放|置换|补流|现金管理|临时补充流动资金|借款|专户|专项账户)|"
    r"不提前赎回|不向下修正|到期兑付暨摘牌|业绩说明会"
    r")"
)
_MATERIAL_CORPORATE_EVENT_RE = re.compile(
    r"(?:"
    r"业绩预告|业绩快报|"
    r"(?:年度报告|半年度报告|季度报告)(?!.{0,6}(?:摘要|更正|补充|业绩说明会|说明会|推介会|沟通会|预约披露|披露提示|英文版))|"
    r"财务业绩|业绩大幅|扭亏为盈|净利润预增|净利润预减|预增公告|预亏公告|"
    r"重大资产重组|发行股份购买资产|吸收合并|要约收购|借壳|控制权变更|实际控制人变更|实控人变更|"
    r"重大资产收购|重大资产出售|重组预案|重组草案|并购重组|"
    r"扩产|投产|新建产能|产线建设|重大项目|重大合同|重大中标|重大签约|战略合作协议|"
    r"技术突破|核心技术|临床试验|新药获批|药品注册|获批上市|医疗器械注册证|医疗器械生产许可证|"
    r"向特定对象发行|定向增发|定增预案|"
    r"立案调查|立案告知书|行政处罚|终止上市|退市风险|退市风险警示|其他风险警示|"
    r"破产重整|预重整|破产清算|重整计划|重大诉讼|重大仲裁|停牌|复牌"
    r")"
)
_ROUTINE_CORPORATE_GOVERNANCE_RE = re.compile(
    r"(?:"
    r"投资者关系活动记录表|投资者活动关系记录表|调研活动信息|业绩说明会|集体接待日|"
    r"选举董事长|选举副董事长|董事会专门委员会|聘任高级管理人员|聘任副总经理|聘任总经理|"
    r"聘任财务总监|聘任董事会秘书|证券事务代表|内部审计负责人|董事会换届|监事会换届|"
    r"职工代表董事|职工代表监事|独立董事(?:辞职|离任|提名人声明|候选人声明)|"
    r"(?:董事|监事|高管|总经理|副总经理|财务总监|董事会秘书)(?:辞职|离任)|"
    r"补选.{0,8}(?:董事|监事)|任职资格.{0,6}审查意见|购买责任保险|"
    r"股权激励计划|股票期权|限制性股票|归属期|归属结果|行权结果|股份上市|限售股上市|解除限售|员工持股计划|"
    r"召开.{0,20}股东(?:大)?会的(?:通知|提示性公告)|股东(?:大)?会(?:决议|法律意见书)|"
    r"董事会.{0,12}决议|监事会.{0,12}决议|"
    r"对外担保|提供担保|委托理财|现金管理|募集资金|修订.{0,12}(?:章程|制度)|更正公告|补充公告|"
    r"问询函回复|异动公告|股票交易异常波动|股票交易风险提示|权益分派|分红派息|"
    r"回购.{0,12}(?:进展|方案|贷款|首次回购)|减持计划|减持进展|"
    r"股份质押|解除质押|续聘会计师事务所|变更审计项目合伙人|变更办公地址|变更公司电子邮箱|变更证券简称|"
    r"获得政府补助|获得发明专利证书|受托管理事务报告|定期现场检查报告|日常关联交易|"
    r"不提前赎回|不向下修正|到期兑付暨摘牌|翌日披露报表|外汇套期保值|综合授信额度|问责制度|管理办法"
    r")"
)


def _sanitize_cninfo_entity_slot(raw_entity: str) -> str | None:
    """Strip stock codes and any 6+ consecutive digits from a CNINFO entity name slot."""
    ent = _SIX_DIGIT_STOCK_RE.sub("", raw_entity)
    ent = _ENTITY_LONG_DIGIT_RE.sub("", ent)
    ent = ent.strip(" ：:[]【】-—–·")
    ent = " ".join(ent.split()).strip()
    if not ent or not re.search(r"[\u4e00-\u9fffA-Za-z]", ent):
        return None
    return ent


def _unwrap_cninfo_prefix_shells(normalized: str) -> tuple[list[str], str]:
    """Peel all leading `[code name]` shells deterministically so repeated calls are strictly idempotent."""
    entities: list[str] = []
    cur = normalized
    while True:
        m = _CNINFO_PREFIX_SHELL_RE.match(cur)
        if not m or m.end() <= 0:
            break
        ent = _sanitize_cninfo_entity_slot(m.group(1))
        if ent and ent not in entities:
            entities.append(ent)
        cur = cur[m.end():].lstrip(" ：:-—–·")
    return entities, cur


def extract_cninfo_entity_name(text_val: str) -> str | None:
    """Extract clean Chinese/Latin company short name from leading `[code name]` wrapper without 6+ digit codes."""
    normalized = unicodedata.normalize("NFKC", sanitize_utf8_text(text_val or ""))
    entities, _ = _unwrap_cninfo_prefix_shells(normalized)
    return entities[0] if entities else None


def strip_stock_codes_for_sector_aggregation(text_val: str) -> str:
    """Strip 6-digit stock codes (including NFKC fullwidth) while PRESERVING company/institution names from `[code name]`."""
    normalized = unicodedata.normalize("NFKC", sanitize_utf8_text(text_val or ""))
    entities, rest = _unwrap_cninfo_prefix_shells(normalized)
    if entities:
        prefix = " / ".join(entities)
        if not rest:
            cleaned = prefix
        elif rest.startswith(entities[0]) and len(entities) == 1:
            cleaned = rest
        else:
            cleaned = f"{prefix} - {rest}"
    else:
        cleaned = rest
    cleaned = _SIX_DIGIT_STOCK_RE.sub("[相关标的]", cleaned)
    return " ".join(cleaned.split()).strip()


def is_material_corporate_event_title(title: str) -> bool:
    """Return True when a corporate announcement title reflects material earnings, M&A, capacity, or regulatory impact."""
    clean = strip_stock_codes_for_sector_aggregation(str(title or ""))
    if not clean:
        return False
    if _ROUTINE_INTERMEDIARY_DOC_RE.search(clean) and not _CRITICAL_CORPORATE_OVERRIDE_RE.search(clean):
        return False
    return bool(_MATERIAL_CORPORATE_EVENT_RE.search(clean))


def is_routine_corporate_governance_noise(title: str) -> bool:
    """Return True for routine single-company governance disclosures (IR notes, board elections, routine vesting) lacking material catalysts."""
    clean = strip_stock_codes_for_sector_aggregation(str(title or ""))
    if not clean or is_material_corporate_event_title(clean):
        return False
    return bool(_ROUTINE_CORPORATE_GOVERNANCE_RE.search(clean))


def classify_cninfo_impact_level(title: str) -> str:
    """Classify CNINFO corporate disclosures: only material earnings/M&A/capacity/regulatory items get `medium`; routine/ordinary items get `low`."""
    if is_material_corporate_event_title(title):
        return "medium"
    return "low"


def sanitize_cninfo_locator(raw_url: str, ev_digest: str) -> str:
    """Replace static.cninfo.com.cn PDF URL with non-PDF CNINFO disclosure locator."""
    low = (raw_url or "").lower()
    if "static.cninfo.com.cn" in low or low.endswith(".pdf"):
        return f"https://www.cninfo.com.cn/new/disclosure/detail?digest={ev_digest[:16]}"
    return raw_url

APPLICATION_ID = 0x56334531  # "V3E1"
SCHEMA_VERSION = 1
PAGE_SIZE = 4096
MAX_PAGE_COUNT = 65536
DATABASE_LIMIT = 268435456  # 256 MiB

ALLOWED_RECORD_KINDS = frozenset({"formal", "shadow", "replay", "drill"})
ALLOWED_SOURCE_TIERS = frozenset({"tier_a_official", "tier_b_fast_news", "legacy_import"})
ALLOWED_TIER_A_OFFICIAL_SOURCES = frozenset(
    {"cninfo_disclosure", "fed_press", "hkex_news", "nvidia_ir", "bls_macro"}
)
FORBIDDEN_EVENT_SOURCES = frozenset({"sec_edgar"})
ALLOWED_DATE_PRECISIONS = frozenset(
    {"exact_day", "date_range", "deadline", "month", "month_conservative_estimate", "quarter", "relative", "unresolved"}
)
ALLOWED_DIRECTIONS = frozenset({"positive", "negative", "neutral", "mixed", "unknown"})
ALLOWED_RESOLVED_DIRECTIONS = frozenset({"positive", "negative", "neutral", "mixed"})
ALLOWED_EVENT_STATUSES = frozenset(
    {"upcoming", "needs_verification", "rescheduled", "confirmed", "cancelled", "expired_unverified"}
)
ALLOWED_IMPACT_LEVELS = frozenset({"high", "medium", "low", "unknown"})

_IMPACT_ORDER = {"high": 4, "medium": 3, "low": 2, "unknown": 1}

SCHEMA = f"""
CREATE TABLE v3_events (
    event_id TEXT PRIMARY KEY,
    record_kind TEXT NOT NULL,
    canonical_key TEXT NOT NULL,
    exact_4tuple INTEGER NOT NULL,
    source_tier TEXT NOT NULL,
    subject TEXT,
    action TEXT,
    object_name TEXT,
    report_period TEXT,
    title TEXT NOT NULL,
    summary TEXT NOT NULL,
    raw_time_span TEXT,
    first_received_at TEXT NOT NULL,
    first_received_at_utc TEXT NOT NULL,
    last_updated_at_utc TEXT NOT NULL,
    UNIQUE(record_kind, canonical_key)
);
CREATE INDEX idx_v3_ev_kind_rec ON v3_events(record_kind, first_received_at_utc);

CREATE TABLE v3_event_evidence (
    link_id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL REFERENCES v3_events(event_id),
    record_kind TEXT NOT NULL,
    evidence_id TEXT NOT NULL,
    evidence_digest TEXT NOT NULL,
    source_id TEXT NOT NULL,
    source_tier TEXT NOT NULL,
    source_license TEXT NOT NULL,
    locator TEXT NOT NULL,
    title TEXT NOT NULL,
    summary TEXT NOT NULL,
    raw_time_span TEXT,
    source_timezone TEXT NOT NULL,
    published_at TEXT NOT NULL,
    published_at_utc TEXT NOT NULL,
    received_at TEXT NOT NULL,
    received_at_utc TEXT NOT NULL,
    parsed_event_date TEXT,
    parsed_date_precision TEXT NOT NULL,
    parsed_event_date_end TEXT,
    parsed_direction TEXT NOT NULL DEFAULT 'unknown',
    parsed_impact_level TEXT NOT NULL DEFAULT 'unknown',
    parsed_impact_sectors_json TEXT NOT NULL DEFAULT '[]',
    parsed_exact_4tuple INTEGER NOT NULL DEFAULT 0,
    has_rumor_cue INTEGER NOT NULL,
    has_occurrence_cue INTEGER NOT NULL,
    is_official_reschedule INTEGER NOT NULL,
    parsed_needs_verification INTEGER NOT NULL DEFAULT 0,
    run_id TEXT NOT NULL,
    ingested_at_utc TEXT NOT NULL,
    UNIQUE(event_id, evidence_id)
);
CREATE UNIQUE INDEX idx_v3_ee_rk_evid ON v3_event_evidence(record_kind, evidence_id);
CREATE INDEX idx_v3_eev_rec ON v3_event_evidence(event_id, received_at_utc);

CREATE TABLE v3_event_state_versions (
    version_id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL REFERENCES v3_events(event_id),
    record_kind TEXT NOT NULL,
    version_seq INTEGER NOT NULL,
    revision INTEGER NOT NULL,
    change_type TEXT NOT NULL,
    impact_sectors_json TEXT NOT NULL,
    impact_level TEXT NOT NULL,
    direction TEXT NOT NULL,
    date_precision TEXT NOT NULL,
    event_date TEXT,
    event_date_end TEXT,
    actual_event_date TEXT,
    status TEXT NOT NULL,
    confirmed_anchor_utc TEXT,
    has_conflict INTEGER NOT NULL,
    needs_verification INTEGER NOT NULL,
    is_active INTEGER NOT NULL,
    effective_received_at_utc TEXT NOT NULL,
    detail_json TEXT NOT NULL,
    recorded_at_utc TEXT NOT NULL,
    UNIQUE(event_id, version_seq)
);
CREATE INDEX idx_v3_esv_asof ON v3_event_state_versions(event_id, effective_received_at_utc, version_seq);

CREATE TABLE v3_event_resolution (
    resolution_id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL REFERENCES v3_events(event_id),
    record_kind TEXT NOT NULL,
    evidence_digest TEXT NOT NULL,
    rule_version TEXT NOT NULL,
    resolver_type TEXT NOT NULL,
    status TEXT NOT NULL,
    direction TEXT NOT NULL,
    actual_event_date TEXT NOT NULL,
    confirmed_anchor_utc TEXT NOT NULL,
    detail_json TEXT NOT NULL,
    resolved_at_utc TEXT NOT NULL,
    UNIQUE(event_id, evidence_digest, rule_version)
);

CREATE TABLE v3_role0_triage_queue (
    queue_id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL REFERENCES v3_events(event_id),
    record_kind TEXT NOT NULL,
    evidence_digest TEXT NOT NULL,
    prompt_version TEXT NOT NULL,
    queue_status TEXT NOT NULL,
    proposed_impact_level TEXT,
    proposed_direction TEXT,
    proposed_sectors_json TEXT NOT NULL,
    rationale TEXT,
    model TEXT,
    triage_at_utc TEXT NOT NULL,
    operator_decision TEXT,
    decided_at_utc TEXT,
    UNIQUE(event_id, evidence_digest, prompt_version)
);
CREATE INDEX idx_v3_r0_queue ON v3_role0_triage_queue(record_kind, queue_status, triage_at_utc);

CREATE TABLE v3_event_reminder_acks (
    ack_id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL REFERENCES v3_events(event_id),
    record_kind TEXT NOT NULL,
    revision INTEGER NOT NULL,
    broadcast_date TEXT NOT NULL,
    reminder_key TEXT NOT NULL,
    run_id TEXT NOT NULL,
    trigger_reasons_json TEXT NOT NULL,
    acked_at_utc TEXT NOT NULL,
    UNIQUE(record_kind, event_id, revision, broadcast_date),
    UNIQUE(record_kind, event_id, revision, reminder_key)
);
CREATE INDEX idx_v3_ack_asof ON v3_event_reminder_acks(record_kind, event_id, revision, acked_at_utc);

CREATE TABLE v3_event_audit_log (
    audit_id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT,
    record_kind TEXT NOT NULL,
    event_type TEXT NOT NULL,
    detail_json TEXT NOT NULL,
    recorded_at_utc TEXT NOT NULL
);

PRAGMA user_version={SCHEMA_VERSION};
PRAGMA application_id={APPLICATION_ID};
"""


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


def _schema_signature(conn: sqlite3.Connection) -> list[tuple[Any, ...]]:
    return [
        tuple(r)
        for r in conn.execute(
            "SELECT type,name,tbl_name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name"
        ).fetchall()
    ]


def _sidecar_bytes(path: Path) -> int:
    sidecars = [Path(str(path) + suffix) for suffix in ("-journal", "-wal", "-shm")]
    return sum(p.stat().st_size for p in (path, *sidecars) if p.exists())


def _readonly_sqlite_uri(path: Path) -> str:
    """Use immutable=1 when no active WAL/SHM exists so read-only opens never create sidecar files."""
    wal = Path(str(path) + "-wal")
    shm = Path(str(path) + "-shm")
    if wal.exists() or shm.exists():
        return path.as_uri() + "?mode=ro"
    return path.as_uri() + "?mode=ro&immutable=1"


def _verify_connection_schema(conn: sqlite3.Connection) -> None:
    if (
        conn.execute("PRAGMA user_version").fetchone()[0] != SCHEMA_VERSION
        or conn.execute("PRAGMA application_id").fetchone()[0] != APPLICATION_ID
    ):
        raise Invalid("unrelated_or_unsupported_v3_event_db")
    with closing(sqlite3.connect(":memory:")) as ref:
        ref.executescript(SCHEMA)
        if _schema_signature(conn) != _schema_signature(ref):
            raise Invalid("existing_v3_event_store_schema_mismatch")
    if conn.execute("PRAGMA quick_check").fetchone()[0] != "ok":
        raise Invalid("existing_v3_event_store_integrity_failure")


def _verify_existing_db(path: Path) -> bool:
    if not path.exists() or path.stat().st_size == 0:
        return False
    if _sidecar_bytes(path) > DATABASE_LIMIT:
        raise Invalid("v3_event_store_size_limit")
    try:
        with closing(sqlite3.connect(_readonly_sqlite_uri(path), uri=True)) as existing:
            _verify_connection_schema(existing)
    except sqlite3.Error as exc:
        raise Invalid("existing_v3_event_db_unreadable") from exc
    return True


def _merge_impact(cur: str, incoming: str) -> str:
    return incoming if _IMPACT_ORDER.get(incoming, 1) > _IMPACT_ORDER.get(cur, 1) else cur


def _compute_version_merge(
    *,
    base_ver: sqlite3.Row,
    existing_source_tier: str,
    src_tier: str,
    sectors: Sequence[str],
    impact_level: str,
    direction: str,
    date_prec: str,
    ev_date: str | None,
    is_resched: bool,
    exact_4tuple: bool,
    incoming_needs_ver: bool = False,
) -> tuple[list[str], str, str, str, str | None, str | None, str, bool, bool, bool, str, int]:
    """Compute merged state fields atop a given base state version without advancing earlier timestamps."""
    old_rev = int(base_ver["revision"])
    new_rev = old_rev
    old_sectors = json.loads(base_ver["impact_sectors_json"])
    new_sectors = list(old_sectors)
    new_impact = base_ver["impact_level"]
    new_dir = base_ver["direction"]
    new_prec = base_ver["date_precision"]
    new_date = base_ver["event_date"]
    new_end = base_ver["event_date_end"]
    new_status = base_ver["status"]
    has_conflict = bool(base_ver["has_conflict"])
    new_needs_ver = bool(base_ver["needs_verification"])
    change_type = "evidence_merged"
    conflict_delta = 0
    resched_delta = 0

    if base_ver["status"] in ("confirmed", "cancelled"):
        change_type = "evidence_attached_after_decision"
    elif existing_source_tier == "tier_a_official" and src_tier != "tier_a_official":
        change_type = "tier_b_evidence_attached"
    elif existing_source_tier != "tier_a_official" and src_tier == "tier_a_official":
        # Official Tier A arriving atop unverified Tier B replaces speculative rumor sectors/impact/direction.
        new_sectors = sorted(set(sectors))
        new_impact = impact_level
        new_dir = direction
        change_type = "tier_a_evidence_supersedes_rumor"
        if date_prec == "exact_day" and ev_date is not None:
            if is_resched:
                if new_date != ev_date or new_status != "rescheduled":
                    new_rev = old_rev + 1
                new_status = "rescheduled"
                new_prec = "exact_day"
                new_date = ev_date
                has_conflict = False
                new_needs_ver = bool(incoming_needs_ver)
                resched_delta = 1
                change_type = "rescheduled"
            elif has_conflict:
                new_needs_ver = True
                new_status = "needs_verification"
            elif new_prec != "exact_day":
                new_prec = "exact_day"
                new_date = ev_date
                new_needs_ver = bool(incoming_needs_ver) or (not exact_4tuple)
                new_status = "needs_verification" if new_needs_ver else "upcoming"
                new_rev = old_rev + 1
                change_type = "date_upgraded"
            elif new_date != ev_date and new_date is not None:
                has_conflict = True
                new_needs_ver = True
                new_status = "needs_verification"
                new_rev = old_rev + 1
                conflict_delta = 1
                change_type = "conflict_flagged"
            else:
                new_needs_ver = bool(incoming_needs_ver) or (not exact_4tuple)
                new_status = "needs_verification" if new_needs_ver else "upcoming"
        else:
            new_needs_ver = bool(incoming_needs_ver) or (new_prec != "exact_day") or (not exact_4tuple)
            if new_needs_ver:
                new_status = "needs_verification"
    else:
        new_sectors = sorted(set(old_sectors) | set(sectors))
        new_impact = _merge_impact(base_ver["impact_level"], impact_level)
        new_dir = base_ver["direction"] if base_ver["direction"] != "unknown" else direction
        if date_prec == "exact_day" and ev_date is not None:
            if is_resched:
                if new_date != ev_date or new_status != "rescheduled":
                    new_rev = old_rev + 1
                new_status = "rescheduled"
                new_prec = "exact_day"
                new_date = ev_date
                has_conflict = False
                new_needs_ver = bool(incoming_needs_ver)
                resched_delta = 1
                change_type = "rescheduled"
            elif has_conflict:
                pass
            elif new_prec != "exact_day":
                new_prec = "exact_day"
                new_date = ev_date
                new_needs_ver = bool(incoming_needs_ver) or (not exact_4tuple)
                if new_status == "needs_verification" and not new_needs_ver:
                    new_status = "upcoming"
                new_rev = old_rev + 1
                change_type = "date_upgraded"
            elif new_date != ev_date and new_date is not None:
                has_conflict = True
                new_needs_ver = True
                new_status = "needs_verification"
                new_rev = old_rev + 1
                conflict_delta = 1
                change_type = "conflict_flagged"
            elif incoming_needs_ver:
                new_needs_ver = True
                new_status = "needs_verification"
        elif incoming_needs_ver:
            new_needs_ver = True
            new_status = "needs_verification"

    if new_prec == "exact_day":
        new_end = None

    return (
        new_sectors,
        new_impact,
        new_dir,
        new_prec,
        new_date,
        new_end,
        new_status,
        has_conflict,
        new_needs_ver,
        bool(base_ver["is_active"]),
        change_type,
        new_rev,
        conflict_delta,
        resched_delta,
    )


V2State = tuple[int, str, str | None, str, bool]


def _step_v2_evidence_state(
    state: V2State,
    p_prec: str,
    p_dt: str | None,
    is_resched: bool,
) -> V2State:
    rev, prec, dt, st, conf = state
    if p_prec == "exact_day" and p_dt is not None:
        if is_resched:
            return (rev + 1, "exact_day", p_dt, "rescheduled", False)
        if conf:
            return state
        if prec != "exact_day":
            return (rev + 1, "exact_day", p_dt, st, False)
        if dt == p_dt:
            return state
        return (rev + 1, prec, dt, st, True)
    return state


def _solve_revisionless_v2_pit_states(
    norm_ev_rows: Sequence[tuple[str, sqlite3.Row, str, str, list[str]]],
    *,
    final_rev: int,
    final_prec: str,
    final_dt: str | None,
    raw_v2_status: str,
    final_conf: bool,
    final_is_active: bool,
) -> list[set[V2State]] | None:
    """Exact forward-backward V2 state-machine DP for revisionless V2 imports."""
    m = len(norm_ev_rows)
    if m == 0:
        return None
    link_ids = [int(t[1]["link_id"]) for t in norm_ev_rows]
    if any(link_ids[i] >= link_ids[i + 1] for i in range(m - 1)):
        return None

    row0 = norm_ev_rows[0][1]
    raw_p0 = row0["parsed_date_precision"]
    p0_prec = str(raw_p0) if raw_p0 in ALLOWED_DATE_PRECISIONS else "unresolved"
    p0_dt = row0["parsed_event_date"]
    s0: V2State = (1, p0_prec, p0_dt, "upcoming", False)
    if s0[0] > final_rev:
        return None

    fwd: list[set[V2State]] = [{s0}]
    edges: list[dict[V2State, set[V2State]]] = []
    for i in range(1, m):
        row_i = norm_ev_rows[i][1]
        raw_pi = row_i["parsed_date_precision"]
        p_prec = str(raw_pi) if raw_pi in ALLOWED_DATE_PRECISIONS else "unresolved"
        p_dt = row_i["parsed_event_date"]
        nxt: set[V2State] = set()
        step_edges: dict[V2State, set[V2State]] = {}
        resched_choices = (False, True) if (p_prec == "exact_day" and p_dt is not None) else (False,)
        cur_rts = norm_ev_rows[i][0]
        for s in fwd[i - 1]:
            rev, prec, dt, st, conf = s
            cand_sources: list[V2State] = [s]
            if prec == "exact_day" and dt is not None and st in ("upcoming", "rescheduled") and rev + 1 <= final_rev:
                if normalize_utc_key(f"{dt}T15:00:00+08:00") <= cur_rts:
                    cand_sources.append((rev + 1, prec, dt, "awaiting_verification", conf))
            for src_s in cand_sources:
                for is_resched in resched_choices:
                    ns = _step_v2_evidence_state(src_s, p_prec, p_dt, is_resched)
                    if ns[0] <= final_rev:
                        nxt.add(ns)
                        step_edges.setdefault(s, set()).add(ns)
        if not nxt or len(nxt) > 2048:
            return None
        fwd.append(nxt)
        edges.append(step_edges)

    if raw_v2_status not in ("upcoming", "needs_verification", "rescheduled") or not final_is_active:
        if m >= 2:
            return None
    if raw_v2_status in ("upcoming", "needs_verification", "rescheduled") and final_is_active:
        target_st = "upcoming" if raw_v2_status == "needs_verification" else raw_v2_status
        valid_last = {
            s
            for s in fwd[m - 1]
            if s == (final_rev, final_prec, final_dt, target_st, final_conf)
        }
    else:
        valid_last = {
            s
            for s in fwd[m - 1]
            if s[1] == final_prec
            and s[2] == final_dt
            and s[4] == final_conf
            and s[0] < final_rev
            and (raw_v2_status != "awaiting_verification" or final_rev < 2 or s[0] == final_rev - 1)
        }
    if not valid_last:
        return None

    valid: list[set[V2State]] = [set() for _ in range(m)]
    valid[m - 1] = valid_last
    for i in range(m - 1, 0, -1):
        valid[i - 1] = {
            s for s in fwd[i - 1] if edges[i - 1].get(s, set()) & valid[i]
        }
    return valid


class V3EventStore:
    """Persistent 256 MiB WAL SQLite store for dual-timeline V3 events and point-in-time queries."""

    def __init__(
        self,
        path: str | Path,
        *,
        taxonomy: V2Taxonomy | None = None,
        cooldown_days: int = 3,
        clock=None,
        read_only: bool = False,
    ):
        if type(read_only) is not bool:
            raise Invalid("read_only_must_be_bool")
        self.read_only = read_only
        self.path = external_path(path)
        if not read_only:
            self.path.parent.mkdir(parents=True, exist_ok=True)
        elif not self.path.exists() or self.path.stat().st_size == 0:
            raise Invalid(f"v3_event_store_missing_readonly:{self.path}")
        if self.path.exists() and _sidecar_bytes(self.path) > DATABASE_LIMIT:
            raise Invalid("v3_event_store_size_limit")
        exists = True if read_only else _verify_existing_db(self.path)
        self.taxonomy = taxonomy if taxonomy is not None else load_v2_taxonomy()
        self.cooldown_days = int(cooldown_days)
        self.clock = clock or utc_now
        if read_only:
            try:
                self.db = sqlite3.connect(_readonly_sqlite_uri(self.path), uri=True, timeout=5, isolation_level=None)
                self.db.row_factory = sqlite3.Row
                self.db.execute("PRAGMA foreign_keys=ON")
                self.db.execute("PRAGMA query_only=ON")
                if self.db.execute("PRAGMA page_size").fetchone()[0] != PAGE_SIZE:
                    raise Invalid("unsupported_sqlite_page_size")
                _verify_connection_schema(self.db)
            except Invalid:
                if hasattr(self, "db"):
                    self.close()
                raise
            except sqlite3.Error as exc:
                if hasattr(self, "db"):
                    self.close()
                raise Invalid("existing_v3_event_db_unreadable") from exc
        else:
            self.db = sqlite3.connect(self.path, timeout=5, isolation_level=None)
            self.db.row_factory = sqlite3.Row
            self.db.execute("PRAGMA foreign_keys=ON")
            self.db.execute("PRAGMA synchronous=FULL")
            if self.db.execute("PRAGMA page_size").fetchone()[0] != PAGE_SIZE:
                self.close()
                raise Invalid("unsupported_sqlite_page_size")
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.execute(f"PRAGMA max_page_count={MAX_PAGE_COUNT}")
            if not exists:
                self.db.executescript(SCHEMA)

    @classmethod
    def open_readonly(
        cls,
        path: str | Path,
        *,
        taxonomy: V2Taxonomy | None = None,
        cooldown_days: int = 3,
        clock=None,
    ) -> V3EventStore:
        """Open an existing V3EventStore strictly read-only without creating dirs or mutating WAL."""
        return cls(
            path,
            taxonomy=taxonomy,
            cooldown_days=cooldown_days,
            clock=clock,
            read_only=True,
        )

    def close(self) -> None:
        self.db.close()

    def __enter__(self) -> V3EventStore:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def storage_stats(self) -> dict[str, Any]:
        total_bytes = _sidecar_bytes(self.path)
        page_count = int(self.db.execute("PRAGMA page_count").fetchone()[0])
        counts = {
            tbl: int(self.db.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0])
            for tbl in (
                "v3_events",
                "v3_event_evidence",
                "v3_event_state_versions",
                "v3_event_resolution",
                "v3_role0_triage_queue",
                "v3_event_reminder_acks",
            )
        }
        return {
            "path": str(self.path),
            "total_bytes": total_bytes,
            "max_db_bytes": DATABASE_LIMIT,
            "page_count": page_count,
            "max_page_count": MAX_PAGE_COUNT,
            "utilization_ratio": round(total_bytes / DATABASE_LIMIT, 6),
            "row_counts": counts,
        }

    def _assert_capacity(self) -> None:
        sidecar = _sidecar_bytes(self.path)
        page_bytes = int(self.db.execute("PRAGMA page_count").fetchone()[0]) * PAGE_SIZE
        if sidecar >= DATABASE_LIMIT or page_bytes >= DATABASE_LIMIT:
            raise Invalid("v3_event_store_capacity_exceeded")

    def _latest_version_row(
        self,
        event_id: str,
        *,
        cutoff_utc: str | None = None,
    ) -> sqlite3.Row | None:
        if cutoff_utc is None:
            return self.db.execute(
                """
                SELECT * FROM v3_event_state_versions
                WHERE event_id = ?
                ORDER BY effective_received_at_utc DESC, version_seq DESC LIMIT 1
                """,
                (event_id,),
            ).fetchone()
        return self.db.execute(
            """
            SELECT * FROM v3_event_state_versions
            WHERE event_id = ? AND effective_received_at_utc <= ?
            ORDER BY effective_received_at_utc DESC, version_seq DESC LIMIT 1
            """,
            (event_id, cutoff_utc),
        ).fetchone()

    def _next_version_seq(self, event_id: str) -> int:
        row = self.db.execute(
            "SELECT COALESCE(MAX(version_seq), 0) AS max_seq FROM v3_event_state_versions WHERE event_id = ?",
            (event_id,),
        ).fetchone()
        return int(row["max_seq"]) + 1

    def _append_state_version(
        self,
        *,
        event_id: str,
        record_kind: str,
        version_seq: int,
        revision: int,
        change_type: str,
        impact_sectors: Sequence[str],
        impact_level: str,
        direction: str,
        date_precision: str,
        event_date: str | None,
        event_date_end: str | None,
        actual_event_date: str | None,
        status: str,
        confirmed_anchor_utc: str | None,
        has_conflict: bool,
        needs_verification: bool,
        is_active: bool,
        effective_received_at_utc: str,
        detail: Mapping[str, Any],
        recorded_at_utc: str,
    ) -> None:
        if self.read_only:
            raise Invalid("v3_event_store_read_only")
        if impact_level not in ALLOWED_IMPACT_LEVELS:
            raise Invalid(f"invalid_impact_level:{impact_level}")
        if direction not in ALLOWED_DIRECTIONS:
            raise Invalid(f"invalid_direction:{direction}")
        if status not in ALLOWED_EVENT_STATUSES:
            raise Invalid(f"invalid_event_status:{status}")
        self.db.execute(
            """
            INSERT INTO v3_event_state_versions (
                event_id, record_kind, version_seq, revision, change_type,
                impact_sectors_json, impact_level, direction, date_precision,
                event_date, event_date_end, actual_event_date, status,
                confirmed_anchor_utc, has_conflict, needs_verification, is_active,
                effective_received_at_utc, detail_json, recorded_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event_id,
                record_kind,
                version_seq,
                revision,
                change_type,
                json.dumps(sorted(set(impact_sectors)), ensure_ascii=False),
                impact_level,
                direction,
                date_precision,
                event_date,
                event_date_end,
                actual_event_date,
                status,
                confirmed_anchor_utc,
                1 if has_conflict else 0,
                1 if needs_verification else 0,
                1 if is_active else 0,
                effective_received_at_utc,
                json.dumps(dict(detail), ensure_ascii=False, sort_keys=True),
                recorded_at_utc,
            ),
        )

    def ingest_normalized_events(
        self,
        candidates: Sequence[Mapping[str, Any]],
        *,
        record_kind: str = "formal",
    ) -> dict[str, Any]:
        """Atomically ingest normalized V3 event candidates with 4-tuple dedup and immutable state versions."""
        if self.read_only:
            raise Invalid("v3_event_store_read_only")
        if record_kind not in ALLOWED_RECORD_KINDS:
            raise Invalid(f"invalid_record_kind:{record_kind}")
        self._assert_capacity()
        now_utc = normalize_utc_key(self.clock())

        created = 0
        merged = 0
        duplicates = 0
        conflicts = 0
        rescheduled = 0
        touched_ids: list[str] = []

        self.db.execute("BEGIN IMMEDIATE")
        try:
            for raw in candidates:
                src_tier = str(raw.get("source_tier", "tier_b_fast_news")).strip()
                if src_tier not in ALLOWED_SOURCE_TIERS:
                    raise Invalid(f"invalid_source_tier:{src_tier}")
                source_id = text(raw.get("source_id"), "source_id", 80).strip()
                if source_id.lower() in FORBIDDEN_EVENT_SOURCES:
                    raise Invalid(f"forbidden_source_id:{source_id}")
                if src_tier == "tier_a_official" and source_id not in ALLOWED_TIER_A_OFFICIAL_SOURCES:
                    raise Invalid(f"unauthorized_tier_a_source:{source_id}")
                cand_kind = str(raw.get("record_kind", record_kind))
                if cand_kind != record_kind:
                    raise Invalid("mixed_record_kind_in_ingest")

                subj_val = sanitize_utf8_text(str(raw.get("subject") or "")).strip() or None
                act_val = sanitize_utf8_text(str(raw.get("action") or "")).strip() or None
                obj_val = sanitize_utf8_text(str(raw.get("object_name") or "")).strip() or None
                rep_val = sanitize_utf8_text(str(raw.get("report_period") or "")).strip() or None
                exact_4tuple = bool(subj_val and act_val and obj_val and rep_val)

                raw_title_in = sanitize_utf8_text(str(raw.get("title") or "")).strip()
                raw_summary_in = sanitize_utf8_text(str(raw.get("summary") or raw_title_in)).strip()
                if source_id == "cninfo_disclosure":
                    raw_title_in = strip_stock_codes_for_sector_aggregation(raw_title_in) or raw_title_in
                    raw_summary_in = strip_stock_codes_for_sector_aggregation(raw_summary_in) or raw_title_in
                title_clean = text(raw_title_in, "title", 512).strip()
                summary_clean = text(raw_summary_in or title_clean, "summary", 2000).strip()
                locator_raw = text(raw.get("locator"), "locator", 2048).strip()

                evidence_id = text(raw.get("evidence_id"), "evidence_id", 128).strip()
                if exact_4tuple:
                    expected_canon_key = hashlib.sha256(
                        canonical(
                            [subj_val.lower(), act_val.lower(), obj_val.lower(), rep_val.lower()]
                        ).encode("utf-8")
                    ).hexdigest()
                    allowed_raw_keys = {expected_canon_key}
                    canon_key = expected_canon_key
                else:
                    expected_canon_key = evidence_id
                    canon_key = f"single:{evidence_id}"
                    allowed_raw_keys = {evidence_id, canon_key}
                raw_ck = raw.get("canonical_key")
                if raw_ck is not None and str(raw_ck).strip() not in allowed_raw_keys:
                    raise Invalid("canonical_key_mismatch_with_4tuple")
                pub_raw = text(raw.get("published_at"), "published_at", 64).strip()
                rec_raw = text(raw.get("received_at"), "received_at", 64).strip()
                pub_utc = normalize_utc_key(pub_raw)
                rec_utc = normalize_utc_key(rec_raw)
                if pub_utc > rec_utc:
                    raise Invalid("published_after_received")
                computed_digest = digest(
                    canonical(
                        {
                            "evidence_id": evidence_id,
                            "title": title_clean,
                            "summary": summary_clean,
                            "published_at": pub_utc,
                        }
                    )
                )
                raw_dig = raw.get("evidence_digest")
                if raw_dig is not None:
                    raw_dig_s = text(raw_dig, "evidence_digest", 128).strip()
                    if raw_dig_s != computed_digest:
                        raise Invalid("evidence_digest_mismatch")
                ev_digest = computed_digest
                if source_id == "cninfo_disclosure":
                    locator_raw = sanitize_cninfo_locator(locator_raw, ev_digest)

                ev_date = raw.get("event_date")
                if ev_date is not None:
                    ev_date = _parse_iso_date(ev_date, "event_date")
                ev_end = raw.get("event_date_end")
                if ev_end is not None:
                    ev_end = _parse_iso_date(ev_end, "event_date_end")
                date_prec = str(raw.get("date_precision", "unresolved")).strip()
                if date_prec not in ALLOWED_DATE_PRECISIONS:
                    raise Invalid(f"invalid_date_precision:{date_prec}")
                impact_level = str(raw.get("impact_level", "unknown")).strip()
                direction = str(raw.get("direction", "unknown")).strip()
                sectors = sorted({str(s) for s in (raw.get("impact_sectors") or ())})
                sectors_json = json.dumps(sectors, ensure_ascii=False)
                for bkey in ("has_rumor_cue", "has_occurrence_cue", "is_official_reschedule", "needs_verification"):
                    if bkey in raw and raw[bkey] is not None and type(raw[bkey]) is not bool:
                        raise Invalid(f"invalid_bool_field:{bkey}")
                has_rumor = raw.get("has_rumor_cue") if raw.get("has_rumor_cue") is not None else False
                has_occ = raw.get("has_occurrence_cue") if raw.get("has_occurrence_cue") is not None else False
                is_resched = raw.get("is_official_reschedule") if raw.get("is_official_reschedule") is not None else False
                raw_nv = raw.get("needs_verification")
                needs_ver = (
                    (raw_nv if raw_nv is not None else (date_prec != "exact_day" or src_tier == "tier_b_fast_news"))
                    or (date_prec != "exact_day")
                )

                existing = self.db.execute(
                    "SELECT * FROM v3_events WHERE record_kind = ? AND canonical_key = ?",
                    (record_kind, canon_key),
                ).fetchone()
                dup_global = self.db.execute(
                    "SELECT event_id, evidence_digest, received_at_utc FROM v3_event_evidence WHERE record_kind = ? AND evidence_id = ? LIMIT 1",
                    (record_kind, evidence_id),
                ).fetchone()
                if dup_global is not None:
                    if existing is None or str(dup_global["event_id"]) != str(existing["event_id"]):
                        raise Invalid("duplicate_evidence_id_across_events")
                    if dup_global["evidence_digest"] != ev_digest:
                        raise Invalid("conflicting_duplicate_evidence_digest")
                    if rec_utc < dup_global["received_at_utc"]:
                        raise Invalid("duplicate_evidence_earlier_received_at_conflict")
                    duplicates += 1
                    continue

                if existing is None:
                    event_id = str(raw.get("event_id") or f"ev3-{digest([record_kind, canon_key])[:16]}")
                    self.db.execute(
                        """
                        INSERT INTO v3_events (
                            event_id, record_kind, canonical_key, exact_4tuple, source_tier,
                            subject, action, object_name, report_period,
                            title, summary, raw_time_span,
                            first_received_at, first_received_at_utc, last_updated_at_utc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            event_id,
                            record_kind,
                            canon_key,
                            1 if exact_4tuple else 0,
                            src_tier,
                            subj_val,
                            act_val,
                            obj_val,
                            rep_val,
                            title_clean,
                            summary_clean,
                            raw.get("raw_time_span"),
                            rec_raw,
                            rec_utc,
                            now_utc,
                        ),
                    )
                    self.db.execute(
                        """
                        INSERT INTO v3_event_evidence (
                            event_id, record_kind, evidence_id, evidence_digest,
                            source_id, source_tier, source_license, locator,
                            title, summary, raw_time_span, source_timezone,
                            published_at, published_at_utc, received_at, received_at_utc,
                            parsed_event_date, parsed_date_precision, parsed_event_date_end,
                            parsed_direction, parsed_impact_level, parsed_impact_sectors_json, parsed_exact_4tuple,
                            has_rumor_cue, has_occurrence_cue, is_official_reschedule,
                            parsed_needs_verification, run_id, ingested_at_utc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            event_id,
                            record_kind,
                            evidence_id,
                            ev_digest,
                            source_id,
                            src_tier,
                            text(raw.get("source_license"), "source_license", 120).strip(),
                            locator_raw,
                            title_clean,
                            summary_clean,
                            raw.get("raw_time_span"),
                            text(raw.get("source_timezone", "Asia/Shanghai"), "source_timezone", 64).strip(),
                            pub_raw,
                            pub_utc,
                            rec_raw,
                            rec_utc,
                            ev_date,
                            date_prec,
                            ev_end,
                            direction,
                            impact_level,
                            sectors_json,
                            1 if exact_4tuple else 0,
                            1 if has_rumor else 0,
                            1 if has_occ else 0,
                            1 if is_resched else 0,
                            1 if needs_ver else 0,
                            text(raw.get("run_id", "v3-ingest"), "run_id", 120).strip(),
                            now_utc,
                        ),
                    )
                    init_status = "needs_verification" if needs_ver else "upcoming"
                    self._append_state_version(
                        event_id=event_id,
                        record_kind=record_kind,
                        version_seq=1,
                        revision=1,
                        change_type="created",
                        impact_sectors=sectors,
                        impact_level=impact_level,
                        direction=direction,
                        date_precision=date_prec,
                        event_date=ev_date,
                        event_date_end=ev_end,
                        actual_event_date=None,
                        status=init_status,
                        confirmed_anchor_utc=None,
                        has_conflict=False,
                        needs_verification=needs_ver,
                        is_active=True,
                        effective_received_at_utc=rec_utc,
                        detail={"source_id": source_id, "date_precision": date_prec},
                        recorded_at_utc=now_utc,
                    )
                    created += 1
                    touched_ids.append(event_id)
                    continue

                event_id = existing["event_id"]
                dup = self.db.execute(
                    "SELECT link_id, evidence_digest, received_at_utc FROM v3_event_evidence WHERE event_id = ? AND evidence_id = ?",
                    (event_id, evidence_id),
                ).fetchone()
                if dup is not None:
                    if dup["evidence_digest"] != ev_digest:
                        raise Invalid("conflicting_duplicate_evidence_digest")
                    if rec_utc < dup["received_at_utc"]:
                        raise Invalid("duplicate_evidence_earlier_received_at_conflict")
                    duplicates += 1
                    continue

                if bool(existing["exact_4tuple"]) != exact_4tuple or not exact_4tuple:
                    raise Invalid("non_4tuple_event_cannot_merge_evidence")
                if (
                    str(existing["subject"] or "").strip().lower(),
                    str(existing["action"] or "").strip().lower(),
                    str(existing["object_name"] or "").strip().lower(),
                    str(existing["report_period"] or "").strip().lower(),
                ) != (subj_val.lower(), act_val.lower(), obj_val.lower(), rep_val.lower()):
                    raise Invalid("canonical_key_4tuple_mismatch")

                self.db.execute(
                    """
                    INSERT INTO v3_event_evidence (
                        event_id, record_kind, evidence_id, evidence_digest,
                        source_id, source_tier, source_license, locator,
                        title, summary, raw_time_span, source_timezone,
                        published_at, published_at_utc, received_at, received_at_utc,
                        parsed_event_date, parsed_date_precision, parsed_event_date_end,
                        parsed_direction, parsed_impact_level, parsed_impact_sectors_json, parsed_exact_4tuple,
                        has_rumor_cue, has_occurrence_cue, is_official_reschedule,
                        parsed_needs_verification, run_id, ingested_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        event_id,
                        record_kind,
                        evidence_id,
                        ev_digest,
                        source_id,
                        src_tier,
                        text(raw.get("source_license"), "source_license", 120).strip(),
                        locator_raw,
                        title_clean,
                        summary_clean,
                        raw.get("raw_time_span"),
                        text(raw.get("source_timezone", "Asia/Shanghai"), "source_timezone", 64).strip(),
                        pub_raw,
                        pub_utc,
                        rec_raw,
                        rec_utc,
                        ev_date,
                        date_prec,
                        ev_end,
                        direction,
                        impact_level,
                        sectors_json,
                        1 if exact_4tuple else 0,
                        1 if has_rumor else 0,
                        1 if has_occ else 0,
                        1 if is_resched else 0,
                        1 if needs_ver else 0,
                        text(raw.get("run_id", "v3-ingest"), "run_id", 120).strip(),
                        now_utc,
                    ),
                )
                merged += 1
                if event_id not in touched_ids:
                    touched_ids.append(event_id)

                latest_v = self._latest_version_row(event_id)
                assert latest_v is not None
                next_seq = self._next_version_seq(event_id)

                # P1-07->P0: When out-of-order earlier evidence arrives before existing state versions,
                # append chronologically recomputed immutable state versions from ALL visible evidence
                # at every timestamp >= rec_utc so intermediate cutoffs see complete past state without
                # leaking any future evidence.
                if rec_utc < existing["first_received_at_utc"]:
                    self.db.execute(
                        "UPDATE v3_events SET first_received_at = ?, first_received_at_utc = ?, last_updated_at_utc = ? WHERE event_id = ?",
                        (rec_raw, rec_utc, now_utc, event_id),
                    )
                if src_tier == "tier_a_official" and existing["source_tier"] != "tier_a_official":
                    self.db.execute(
                        "UPDATE v3_events SET source_tier = 'tier_a_official', last_updated_at_utc = ? WHERE event_id = ?",
                        (now_utc, event_id),
                    )

                if rec_utc < latest_v["effective_received_at_utc"]:
                    stale_replay_ids = [
                        int(r["version_id"])
                        for r in self.db.execute(
                            "SELECT version_id, detail_json, effective_received_at_utc FROM v3_event_state_versions WHERE event_id = ?",
                            (event_id,),
                        ).fetchall()
                        if str(r["effective_received_at_utc"]) >= rec_utc
                        and json.loads(r["detail_json"] or "{}").get("backdated_replay")
                    ]
                    for vid in stale_replay_ids:
                        self.db.execute("DELETE FROM v3_event_state_versions WHERE version_id = ?", (vid,))
                    all_ev = self.db.execute(
                        "SELECT * FROM v3_event_evidence WHERE event_id = ? ORDER BY received_at_utc ASC, link_id ASC",
                        (event_id,),
                    ).fetchall()
                    raw_manual = self.db.execute(
                        """
                        SELECT * FROM v3_event_state_versions
                        WHERE event_id = ?
                          AND change_type IN ('tier_a_auto_confirmed', 'human_confirmed', 'human_cancelled', 'human_rescheduled')
                        ORDER BY effective_received_at_utc ASC, version_seq ASC
                        """,
                        (event_id,),
                    ).fetchall()
                    manual_vers = [
                        r
                        for r in raw_manual
                        if not json.loads(r["detail_json"] or "{}").get("backdated_replay")
                    ]
                    timeline: list[tuple[str, int, int, sqlite3.Row]] = []
                    for idx, er in enumerate(all_ev):
                        timeline.append((str(er["received_at_utc"]), 0, idx, er))
                    for mv in manual_vers:
                        timeline.append((str(mv["effective_received_at_utc"]), 1, int(mv["version_seq"]), mv))
                    timeline.sort(key=lambda item: (item[0], item[1], item[2]))

                    def _state_sig(obj: Mapping[str, Any] | sqlite3.Row) -> tuple[Any, ...]:
                        return (
                            int(obj["revision"]),
                            str(obj["impact_sectors_json"]),
                            str(obj["impact_level"]),
                            str(obj["direction"]),
                            str(obj["date_precision"]),
                            obj["event_date"],
                            obj["event_date_end"],
                            obj["actual_event_date"],
                            str(obj["status"]),
                            obj["confirmed_anchor_utc"],
                            int(obj["has_conflict"]),
                            int(obj["needs_verification"]),
                            int(obj["is_active"]),
                        )

                    cur_ver_dict: dict[str, Any] | None = None
                    seen_tier_a = False
                    for _, kind_flag, _, row_obj in timeline:
                        if kind_flag == 1:
                            mv = row_obj
                            mv_ts = str(mv["effective_received_at_utc"])
                            prior_secs = json.loads(cur_ver_dict["impact_sectors_json"]) if cur_ver_dict else []
                            mv_secs = json.loads(mv["impact_sectors_json"] or "[]")
                            if mv["status"] in ("confirmed", "cancelled"):
                                merged_secs = list(mv_secs)
                                merged_imp = mv["impact_level"]
                                merged_dir = mv["direction"]
                            else:
                                merged_secs = sorted(set(prior_secs) | set(mv_secs))
                                merged_imp = (
                                    _merge_impact(cur_ver_dict["impact_level"], mv["impact_level"])
                                    if cur_ver_dict and mv["impact_level"] != "unknown"
                                    else (
                                        cur_ver_dict["impact_level"]
                                        if cur_ver_dict and mv["impact_level"] == "unknown"
                                        else mv["impact_level"]
                                    )
                                )
                                merged_dir = (
                                    mv["direction"]
                                    if mv["direction"] != "unknown"
                                    else (cur_ver_dict["direction"] if cur_ver_dict else mv["direction"])
                                )
                            cur_rev = max(int(mv["revision"]), cur_ver_dict["revision"] if cur_ver_dict else 1)
                            cur_ver_dict = {
                                "revision": cur_rev,
                                "impact_sectors_json": json.dumps(merged_secs, ensure_ascii=False),
                                "impact_level": merged_imp,
                                "direction": merged_dir,
                                "date_precision": mv["date_precision"],
                                "event_date": mv["event_date"],
                                "event_date_end": mv["event_date_end"],
                                "actual_event_date": mv["actual_event_date"],
                                "status": mv["status"],
                                "confirmed_anchor_utc": mv["confirmed_anchor_utc"],
                                "has_conflict": int(mv["has_conflict"]),
                                "needs_verification": int(mv["needs_verification"]),
                                "is_active": int(mv["is_active"]),
                                "effective_received_at_utc": mv_ts,
                            }
                            if mv_ts >= rec_utc:
                                cur_vis = self._latest_version_row(event_id, cutoff_utc=mv_ts)
                                if cur_vis is None or _state_sig(cur_vis) != _state_sig(cur_ver_dict):
                                    self._append_state_version(
                                        event_id=event_id,
                                        record_kind=record_kind,
                                        version_seq=next_seq,
                                        revision=cur_rev,
                                        change_type=str(mv["change_type"]),
                                        impact_sectors=merged_secs,
                                        impact_level=merged_imp,
                                        direction=merged_dir,
                                        date_precision=mv["date_precision"],
                                        event_date=mv["event_date"],
                                        event_date_end=mv["event_date_end"],
                                        actual_event_date=mv["actual_event_date"],
                                        status=mv["status"],
                                        confirmed_anchor_utc=mv["confirmed_anchor_utc"],
                                        has_conflict=bool(mv["has_conflict"]),
                                        needs_verification=bool(mv["needs_verification"]),
                                        is_active=bool(mv["is_active"]),
                                        effective_received_at_utc=mv_ts,
                                        detail={"replayed_transition": str(mv["change_type"]), "backdated_replay": True},
                                        recorded_at_utc=now_utc,
                                    )
                                    next_seq += 1
                            continue

                        er = row_obj
                        er_ts = er["received_at_utc"]
                        er_tier = er["source_tier"]
                        er_secs = json.loads(er["parsed_impact_sectors_json"] or "[]")
                        er_prec = er["parsed_date_precision"]
                        er_dt = er["parsed_event_date"]
                        er_end = er["parsed_event_date_end"]
                        er_4t = bool(er["parsed_exact_4tuple"])
                        er_nver = bool(er["parsed_needs_verification"]) or (er_prec != "exact_day")
                        if cur_ver_dict is None:
                            cur_ver_dict = {
                                "revision": 1,
                                "impact_sectors_json": json.dumps(sorted(set(er_secs)), ensure_ascii=False),
                                "impact_level": er["parsed_impact_level"],
                                "direction": er["parsed_direction"],
                                "date_precision": er_prec,
                                "event_date": er_dt,
                                "event_date_end": er_end,
                                "actual_event_date": None,
                                "status": "needs_verification" if er_nver else "upcoming",
                                "confirmed_anchor_utc": None,
                                "has_conflict": 0,
                                "needs_verification": 1 if er_nver else 0,
                                "is_active": 1,
                                "effective_received_at_utc": er_ts,
                            }
                            if er_tier == "tier_a_official":
                                seen_tier_a = True
                            if er_ts >= rec_utc:
                                cur_vis = self._latest_version_row(event_id, cutoff_utc=er_ts)
                                if cur_vis is None or _state_sig(cur_vis) != _state_sig(cur_ver_dict):
                                    self._append_state_version(
                                        event_id=event_id,
                                        record_kind=record_kind,
                                        version_seq=next_seq,
                                        revision=1,
                                        change_type="backdated_initial",
                                        impact_sectors=er_secs,
                                        impact_level=cur_ver_dict["impact_level"],
                                        direction=cur_ver_dict["direction"],
                                        date_precision=er_prec,
                                        event_date=er_dt,
                                        event_date_end=er_end,
                                        actual_event_date=None,
                                        status=cur_ver_dict["status"],
                                        confirmed_anchor_utc=None,
                                        has_conflict=False,
                                        needs_verification=er_nver,
                                        is_active=True,
                                        effective_received_at_utc=er_ts,
                                        detail={"source_id": er["source_id"], "evidence_id": er["evidence_id"], "backdated_replay": True},
                                        recorded_at_utc=now_utc,
                                    )
                                    next_seq += 1
                            continue

                        prior_tier = "tier_a_official" if seen_tier_a else "tier_b_fast_news"
                        if er_tier == "tier_a_official":
                            seen_tier_a = True
                        (
                            m_sec, m_imp, m_dir, m_prec, m_dt, m_end, m_st, m_conf,
                            m_nver, m_act, m_ctype, m_rev, m_cdelta, m_rdelta
                        ) = _compute_version_merge(
                            base_ver=cur_ver_dict,
                            existing_source_tier=prior_tier,
                            src_tier=er_tier,
                            sectors=er_secs,
                            impact_level=er["parsed_impact_level"],
                            direction=er["parsed_direction"],
                            date_prec=er_prec,
                            ev_date=er_dt,
                            is_resched=bool(er["is_official_reschedule"]),
                            exact_4tuple=er_4t,
                            incoming_needs_ver=er_nver,
                        )
                        if er["evidence_id"] == evidence_id:
                            conflicts += m_cdelta
                            rescheduled += m_rdelta
                        cur_ver_dict = {
                            "revision": m_rev,
                            "impact_sectors_json": json.dumps(sorted(set(m_sec)), ensure_ascii=False),
                            "impact_level": m_imp,
                            "direction": m_dir,
                            "date_precision": m_prec,
                            "event_date": m_dt,
                            "event_date_end": m_end,
                            "actual_event_date": cur_ver_dict["actual_event_date"],
                            "status": m_st,
                            "confirmed_anchor_utc": cur_ver_dict["confirmed_anchor_utc"],
                            "has_conflict": 1 if m_conf else 0,
                            "needs_verification": 1 if m_nver else 0,
                            "is_active": 1 if m_act else 0,
                            "effective_received_at_utc": er_ts,
                        }
                        if er_ts >= rec_utc:
                            cur_vis = self._latest_version_row(event_id, cutoff_utc=er_ts)
                            if cur_vis is None or _state_sig(cur_vis) != _state_sig(cur_ver_dict):
                                self._append_state_version(
                                    event_id=event_id,
                                    record_kind=record_kind,
                                    version_seq=next_seq,
                                    revision=m_rev,
                                    change_type=f"backdated_{m_ctype}" if er_ts < latest_v["effective_received_at_utc"] else m_ctype,
                                    impact_sectors=m_sec,
                                    impact_level=m_imp,
                                    direction=m_dir,
                                    date_precision=m_prec,
                                    event_date=m_dt,
                                    event_date_end=m_end,
                                    actual_event_date=cur_ver_dict["actual_event_date"],
                                    status=m_st,
                                    confirmed_anchor_utc=cur_ver_dict["confirmed_anchor_utc"],
                                    has_conflict=m_conf,
                                    needs_verification=m_nver,
                                    is_active=m_act,
                                    effective_received_at_utc=er_ts,
                                    detail={"source_id": er["source_id"], "evidence_id": er["evidence_id"], "backdated_replay": True},
                                    recorded_at_utc=now_utc,
                                )
                                next_seq += 1
                    self.db.execute(
                        "UPDATE v3_events SET last_updated_at_utc = ? WHERE event_id = ?",
                        (now_utc, event_id),
                    )
                    continue

                (
                    new_sectors, new_impact, new_dir, new_prec, new_date, new_end, new_status,
                    has_conflict, new_needs_ver, new_active, change_type, new_rev,
                    conflict_delta, resched_delta
                ) = _compute_version_merge(
                    base_ver=latest_v,
                    existing_source_tier=existing["source_tier"],
                    src_tier=src_tier,
                    sectors=sectors,
                    impact_level=impact_level,
                    direction=direction,
                    date_prec=date_prec,
                    ev_date=ev_date,
                    is_resched=is_resched,
                    exact_4tuple=exact_4tuple,
                    incoming_needs_ver=needs_ver,
                )
                conflicts += conflict_delta
                rescheduled += resched_delta

                eff_utc = max(rec_utc, latest_v["effective_received_at_utc"])
                self._append_state_version(
                    event_id=event_id,
                    record_kind=record_kind,
                    version_seq=next_seq,
                    revision=new_rev,
                    change_type=change_type,
                    impact_sectors=new_sectors,
                    impact_level=new_impact,
                    direction=new_dir,
                    date_precision=new_prec,
                    event_date=new_date,
                    event_date_end=new_end,
                    actual_event_date=latest_v["actual_event_date"],
                    status=new_status,
                    confirmed_anchor_utc=latest_v["confirmed_anchor_utc"],
                    has_conflict=has_conflict,
                    needs_verification=new_needs_ver,
                    is_active=new_active,
                    effective_received_at_utc=eff_utc,
                    detail={"source_id": source_id, "evidence_id": evidence_id},
                    recorded_at_utc=now_utc,
                )
                self.db.execute(
                    "UPDATE v3_events SET last_updated_at_utc = ? WHERE event_id = ?",
                    (now_utc, event_id),
                )

            self._assert_capacity()
            self.db.execute("COMMIT")
            return {
                "status": "OK",
                "record_kind": record_kind,
                "created_events": created,
                "merged_evidence": merged,
                "duplicate_evidence_skipped": duplicates,
                "conflicts_flagged": conflicts,
                "rescheduled_count": rescheduled,
                "touched_event_ids": touched_ids,
            }
        except Exception:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    def apply_state_transition(
        self,
        *,
        event_id: str,
        change_type: str,
        status: str,
        effective_received_at_utc: str,
        impact_sectors: Sequence[str] | None = None,
        impact_level: str | None = None,
        direction: str | None = None,
        date_precision: str | None = None,
        event_date: str | None = None,
        actual_event_date: str | None = None,
        confirmed_anchor_utc: str | None = None,
        has_conflict: bool | None = None,
        needs_verification: bool | None = None,
        is_active: bool | None = None,
        detail: Mapping[str, Any] = (),
    ) -> int:
        """Append an immutable state version for an existing event; returns new revision."""
        if self.read_only:
            raise Invalid("v3_event_store_read_only")
        if status not in ALLOWED_EVENT_STATUSES:
            raise Invalid(f"invalid_event_status:{status}")
        eff_utc = normalize_utc_key(effective_received_at_utc)
        now_utc = normalize_utc_key(self.clock())
        own_tx = not self.db.in_transaction
        if own_tx:
            self.db.execute("BEGIN IMMEDIATE")
        try:
            ev = self.db.execute("SELECT * FROM v3_events WHERE event_id = ?", (event_id,)).fetchone()
            if ev is None:
                raise Invalid(f"event_not_found:{event_id}")
            latest = self._latest_version_row(event_id)
            assert latest is not None
            if eff_utc < latest["effective_received_at_utc"]:
                raise Invalid("state_transition_before_latest_version")
            if change_type in ("human_confirmed", "human_cancelled", "human_rescheduled") and eff_utc < now_utc:
                raise Invalid("human_decision_cannot_backdate_before_clock")

            next_sectors = list(impact_sectors) if impact_sectors is not None else json.loads(latest["impact_sectors_json"])
            next_impact = impact_level if impact_level is not None else latest["impact_level"]
            next_dir = direction if direction is not None else latest["direction"]
            next_prec = date_precision if date_precision is not None else latest["date_precision"]
            next_date = event_date if event_date is not None else latest["event_date"]
            next_actual = actual_event_date if actual_event_date is not None else latest["actual_event_date"]
            next_active = bool(latest["is_active"]) if is_active is None else bool(is_active)

            # P0-05: Immutable decision locks on confirmed / cancelled events
            if latest["status"] == "confirmed":
                old_secs = sorted(json.loads(latest["impact_sectors_json"] or "[]"))
                if (
                    status != "confirmed"
                    or next_date != latest["event_date"]
                    or next_actual != latest["actual_event_date"]
                    or next_dir != latest["direction"]
                    or next_impact != latest["impact_level"]
                    or sorted(next_sectors) != old_secs
                    or next_prec != latest["date_precision"]
                    or not next_active
                ):
                    raise Invalid("cannot_mutate_confirmed_event")
            elif latest["status"] == "cancelled" and status != "cancelled":
                raise Invalid("cannot_mutate_cancelled_event")

            next_anchor = (
                latest["confirmed_anchor_utc"]
                if latest["confirmed_anchor_utc"] is not None
                else (normalize_utc_key(confirmed_anchor_utc) if confirmed_anchor_utc is not None else eff_utc)
            )
            if status != "confirmed":
                next_anchor = latest["confirmed_anchor_utc"]
            if status == "confirmed" and latest["status"] != "confirmed":
                if change_type not in ("tier_a_auto_confirmed", "human_confirmed"):
                    raise Invalid(f"invalid_confirm_change_type:{change_type}")
                if next_dir not in ALLOWED_RESOLVED_DIRECTIONS:
                    raise Invalid(f"confirm_requires_valid_direction:{next_dir}")
                act_raw = next_actual or next_date
                act_d = _parse_iso_date(act_raw, "actual_event_date")
                eff_sh_day = instant(eff_utc).astimezone(SHANGHAI_TZ).date().isoformat()
                if act_d > eff_sh_day:
                    raise Invalid(f"cannot_confirm_future_event:{act_d}:{eff_sh_day}")
                vis_ev = self.db.execute(
                    "SELECT * FROM v3_event_evidence WHERE event_id = ? AND received_at_utc <= ? ORDER BY received_at_utc ASC",
                    (event_id, eff_utc),
                ).fetchall()
                if not vis_ev:
                    raise Invalid("confirm_requires_visible_evidence")
                if change_type == "tier_a_auto_confirmed":
                    if any(int(r["has_rumor_cue"]) == 1 for r in vis_ev):
                        raise Invalid("rumor_cue_blocks_auto_confirm")
                    qualifying_ta = [
                        r
                        for r in vis_ev
                        if r["source_tier"] == "tier_a_official"
                        and r["source_id"] in ALLOWED_TIER_A_OFFICIAL_SOURCES
                        and int(r["parsed_exact_4tuple"]) == 1
                        and r["parsed_date_precision"] == "exact_day"
                        and int(r["has_occurrence_cue"]) == 1
                        and int(r["has_rumor_cue"]) == 0
                        and r["parsed_direction"] in ALLOWED_RESOLVED_DIRECTIONS
                        and r["parsed_event_date"] == act_d
                        and instant(str(r["received_at_utc"])).astimezone(SHANGHAI_TZ).date().isoformat() >= act_d
                    ]
                    if not qualifying_ta:
                        raise Invalid("tier_a_auto_confirm_evidence_missing")
                    ta_dirs = {str(r["parsed_direction"]) for r in qualifying_ta}
                    if ta_dirs != {next_dir}:
                        raise Invalid("conflicting_tier_a_occurrence_directions")
                    ta_digests = {str(r["evidence_digest"]) for r in qualifying_ta}
                    ta_res_rows = self.db.execute(
                        """
                        SELECT evidence_digest FROM v3_event_resolution
                        WHERE event_id = ? AND record_kind = ? AND resolver_type = 'tier_a_rule'
                          AND status = 'confirmed' AND direction = ? AND actual_event_date = ?
                          AND confirmed_anchor_utc = ?
                        """,
                        (event_id, ev["record_kind"], next_dir, act_d, next_anchor),
                    ).fetchall()
                    if not any(str(rr["evidence_digest"]) in ta_digests for rr in ta_res_rows):
                        raise Invalid("confirmed_transition_requires_resolution_record")
                elif change_type == "human_confirmed":
                    has_tier_a = any(r["source_tier"] == "tier_a_official" for r in vis_ev)
                    vis_digests = {str(r["evidence_digest"]) for r in vis_ev}
                    hum_res_rows = self.db.execute(
                        """
                        SELECT evidence_digest FROM v3_event_resolution
                        WHERE event_id = ? AND record_kind = ? AND resolver_type = 'human_operator'
                          AND status = 'confirmed' AND direction = ? AND actual_event_date = ?
                          AND confirmed_anchor_utc = ?
                        """,
                        (event_id, ev["record_kind"], next_dir, act_d, next_anchor),
                    ).fetchall()
                    if not any(str(rr["evidence_digest"]) in vis_digests for rr in hum_res_rows):
                        raise Invalid(
                            "tier_b_confirm_requires_human_resolution_record"
                            if not has_tier_a
                            else "confirmed_transition_requires_resolution_record"
                        )
                next_actual = act_d

            new_seq = self._next_version_seq(event_id)
            bump_rev = change_type in ("rescheduled", "human_rescheduled", "conflict_resolved", "date_upgraded") or (
                event_date is not None and event_date != latest["event_date"]
            )
            new_rev = int(latest["revision"]) + 1 if bump_rev else int(latest["revision"])
            next_date_end = None if next_prec == "exact_day" else latest["event_date_end"]
            eff_ts = eff_utc
            self._append_state_version(
                event_id=event_id,
                record_kind=ev["record_kind"],
                version_seq=new_seq,
                revision=new_rev,
                change_type=change_type,
                impact_sectors=next_sectors,
                impact_level=next_impact,
                direction=next_dir,
                date_precision=next_prec,
                event_date=next_date,
                event_date_end=next_date_end,
                actual_event_date=next_actual,
                status=status,
                confirmed_anchor_utc=next_anchor,
                has_conflict=bool(latest["has_conflict"]) if has_conflict is None else bool(has_conflict),
                needs_verification=(
                    bool(latest["needs_verification"])
                    if needs_verification is None
                    else bool(needs_verification)
                ),
                is_active=next_active,
                effective_received_at_utc=eff_ts,
                detail=dict(detail),
                recorded_at_utc=now_utc,
            )
            self.db.execute(
                "UPDATE v3_events SET last_updated_at_utc = ? WHERE event_id = ?",
                (now_utc, event_id),
            )
            if own_tx:
                self._assert_capacity()
                self.db.execute("COMMIT")
            return new_rev
        except Exception:
            if own_tx and self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    def load_events_as_of(
        self,
        as_of_utc: str,
        *,
        record_kind: str = "formal",
        active_only: bool = False,
    ) -> list[dict[str, Any]]:
        """Point-in-time full-field event reconstruction strictly at received_at_utc <= cutoff_utc."""
        if record_kind not in ALLOWED_RECORD_KINDS:
            raise Invalid(f"invalid_record_kind:{record_kind}")
        cutoff = normalize_utc_key(as_of_utc)
        events = self.db.execute(
            """
            SELECT * FROM v3_events
            WHERE record_kind = ? AND first_received_at_utc <= ?
            ORDER BY first_received_at_utc ASC, event_id ASC
            """,
            (record_kind, cutoff),
        ).fetchall()

        out: list[dict[str, Any]] = []
        for ev in events:
            eid = ev["event_id"]
            ev_rows = self.db.execute(
                """
                SELECT * FROM v3_event_evidence
                WHERE event_id = ? AND received_at_utc <= ?
                ORDER BY received_at_utc ASC, link_id ASC
                """,
                (eid, cutoff),
            ).fetchall()
            if not ev_rows:
                continue
            ver = self._latest_version_row(eid, cutoff_utc=cutoff)
            if ver is None:
                continue
            if active_only and (
                not ver["is_active"]
                or ver["status"] in ("cancelled", "expired_unverified")
            ):
                continue

            lead_ev = ev_rows[0]
            vis_source_tier = (
                "tier_a_official"
                if any(r["source_tier"] == "tier_a_official" for r in ev_rows)
                else (
                    "legacy_import"
                    if any(r["source_tier"] == "legacy_import" for r in ev_rows)
                    else "tier_b_fast_news"
                )
            )
            vis_raw_span = next((r["raw_time_span"] for r in reversed(ev_rows) if r["raw_time_span"]), None)

            out.append(
                {
                    "event_id": eid,
                    "record_kind": record_kind,
                    "canonical_key": ev["canonical_key"],
                    "exact_4tuple": bool(ev["exact_4tuple"]),
                    "source_tier": vis_source_tier,
                    "subject": ev["subject"],
                    "action": ev["action"],
                    "object_name": ev["object_name"],
                    "report_period": ev["report_period"],
                    "title": lead_ev["title"],
                    "summary": lead_ev["summary"],
                    "raw_time_span": vis_raw_span,
                    "revision": int(ver["revision"]),
                    "impact_sectors": json.loads(ver["impact_sectors_json"]),
                    "impact_level": ver["impact_level"],
                    "direction": ver["direction"],
                    "effective_date_precision": ver["date_precision"],
                    "effective_event_date": ver["event_date"],
                    "event_date_end": ver["event_date_end"],
                    "actual_event_date": ver["actual_event_date"],
                    "effective_status": ver["status"],
                    "confirmed_anchor_utc": ver["confirmed_anchor_utc"],
                    "effective_conflict": bool(ver["has_conflict"]),
                    "needs_verification": bool(ver["needs_verification"]),
                    "is_active": bool(ver["is_active"]),
                    "first_received_at_utc": ev["first_received_at_utc"],
                    "evidence_count_as_of": len(ev_rows),
                    "evidence": [dict(r) for r in ev_rows],
                }
            )
        return out

    def load_event_source_ids_as_of(
        self,
        event_ids: Sequence[str],
        *,
        as_of_utc: str,
        record_kind: str = "formal",
    ) -> dict[str, frozenset[str]]:
        """Point-in-time read-only lookup of visible evidence source_ids per event_id at received_at_utc <= cutoff."""
        if record_kind not in ALLOWED_RECORD_KINDS:
            raise Invalid(f"invalid_record_kind:{record_kind}")
        clean_ids = sorted({str(eid).strip() for eid in event_ids if str(eid).strip()})
        if not clean_ids:
            return {}
        cutoff = normalize_utc_key(as_of_utc)
        grouped: dict[str, set[str]] = {eid: set() for eid in clean_ids}
        chunk_size = 400
        for i in range(0, len(clean_ids), chunk_size):
            chunk = clean_ids[i : i + chunk_size]
            placeholders = ",".join("?" for _ in chunk)
            rows = self.db.execute(
                f"""
                SELECT event_id, source_id
                FROM v3_event_evidence
                WHERE record_kind = ? AND received_at_utc <= ? AND event_id IN ({placeholders})
                """,
                [record_kind, cutoff, *chunk],
            ).fetchall()
            for r in rows:
                grouped[str(r["event_id"])].add(str(r["source_id"]))
        return {eid: frozenset(sids) for eid, sids in grouped.items()}

    def query_due_reminders(
        self,
        as_of_date: str,
        calendar: TradingCalendar,
        *,
        as_of_utc: str,
        record_kind: str = "formal",
    ) -> dict[str, Any]:
        """Point-in-time read-only reminder & verification query (reconstructs state & ACKs <= cutoff)."""
        as_of_d = _parse_iso_date(as_of_date, "as_of_date")
        cutoff_utc = normalize_utc_key(as_of_utc)
        cal_covered = calendar.covers_date(as_of_d)
        is_td = calendar.is_trading_day(as_of_d)

        events = self.load_events_as_of(cutoff_utc, record_kind=record_kind, active_only=True)
        due_reminders: list[dict[str, Any]] = []
        due_today_verification: list[dict[str, Any]] = []
        needs_verification: list[dict[str, Any]] = []
        overdue_pending: list[dict[str, Any]] = []

        for ev in events:
            status = ev["effective_status"]
            if status in ("confirmed", "cancelled", "expired_unverified"):
                continue

            base_item = {
                "event_id": ev["event_id"],
                "revision": ev["revision"],
                "title": ev["title"],
                "summary": ev["summary"],
                "status": status,
                "date_precision": ev["effective_date_precision"],
                "event_date": ev["effective_event_date"],
                "event_date_end": ev["event_date_end"],
                "raw_time_span": ev["raw_time_span"],
                "impact_sectors": ev["impact_sectors"],
                "impact_level": ev["impact_level"],
                "direction": ev["direction"],
                "has_conflict": ev["effective_conflict"],
            }

            if (
                ev["effective_conflict"]
                or ev["needs_verification"]
                or ev["effective_date_precision"] != "exact_day"
                or ev["effective_event_date"] is None
            ):
                reason = "conflict" if ev["effective_conflict"] else ev["effective_date_precision"]
                needs_verification.append({**base_item, "reason": reason})
                continue

            ev_date = ev["effective_event_date"]
            if ev_date == as_of_d:
                due_today_verification.append(base_item)
                continue
            if ev_date < as_of_d:
                overdue_pending.append(base_item)
                continue

            if not cal_covered:
                needs_verification.append({**base_item, "reason": "calendar_gap_as_of_date"})
                continue
            if not is_td:
                continue

            eid = ev["event_id"]
            rev = ev["revision"]
            already = self.db.execute(
                """
                SELECT 1 FROM v3_event_reminder_acks
                WHERE record_kind = ? AND event_id = ? AND revision = ? AND broadcast_date = ? AND acked_at_utc <= ?
                """,
                (record_kind, eid, rev, as_of_d, cutoff_utc),
            ).fetchone()
            if already is not None:
                continue

            last_ack = self.db.execute(
                """
                SELECT MAX(broadcast_date) AS last_bd FROM v3_event_reminder_acks
                WHERE record_kind = ? AND event_id = ? AND revision = ? AND acked_at_utc <= ? AND broadcast_date <= ?
                """,
                (record_kind, eid, rev, cutoff_utc, as_of_d),
            ).fetchone()["last_bd"]

            triggers: list[str] = []
            if last_ack is None:
                triggers.append("initial_broadcast")
            else:
                days_since = (date.fromisoformat(as_of_d) - date.fromisoformat(last_ack)).days
                if days_since >= self.cooldown_days:
                    triggers.append("cooldown_3d")

            last_td, gap = calendar.last_trading_day_before(ev_date)
            if gap:
                needs_verification.append({**base_item, "reason": "calendar_gap_target_fallback"})
                continue
            if last_td == as_of_d:
                triggers.append("last_trading_day_before_event")

            if triggers:
                days_rem = (date.fromisoformat(ev_date) - date.fromisoformat(as_of_d)).days
                due_reminders.append(
                    {
                        **base_item,
                        "days_remaining": days_rem,
                        "trigger_reasons": triggers,
                    }
                )

        return {
            "as_of_date": as_of_d,
            "as_of_utc": cutoff_utc,
            "record_kind": record_kind,
            "due_reminders": due_reminders,
            "due_today_verification": due_today_verification,
            "needs_verification": needs_verification,
            "overdue_pending_lifecycle": overdue_pending,
        }

    def record_reminder_acks(
        self,
        *,
        items: Sequence[Mapping[str, Any]],
        broadcast_date: str,
        run_id: str,
        acked_at_utc: str | None = None,
        record_kind: str = "formal",
    ) -> int:
        """Persist cooldown ACKs strictly for actually rendered Block 6 upcoming items."""
        if self.read_only:
            raise Invalid("v3_event_store_read_only")
        bd = _parse_iso_date(broadcast_date, "broadcast_date")
        now_utc = normalize_utc_key(self.clock())
        ack_utc = normalize_utc_key(acked_at_utc) if acked_at_utc else now_utc
        if ack_utc > now_utc:
            raise Invalid(f"ack_timestamp_after_clock:{ack_utc}:{now_utc}")
        ack_sh_day = instant(ack_utc).astimezone(SHANGHAI_TZ).date().isoformat()
        if bd > ack_sh_day:
            raise Invalid(f"ack_broadcast_date_after_acked_at:{bd}:{ack_sh_day}")
        written = 0
        self.db.execute("BEGIN IMMEDIATE")
        try:
            for item in items:
                eid = text(item["event_id"], "event_id", 128).strip()
                raw_rev = item.get("revision")
                if type(raw_rev) is not int or raw_rev < 1:
                    raise Invalid(f"invalid_ack_revision:{raw_rev}")
                rev = raw_rev
                ver_at_ack = self._latest_version_row(eid, cutoff_utc=ack_utc)
                if (
                    ver_at_ack is None
                    or ver_at_ack["record_kind"] != record_kind
                    or int(ver_at_ack["revision"]) != rev
                ):
                    raise Invalid(f"ack_revision_not_found_at_cutoff:{eid}:{rev}")
                triggers = list(item.get("trigger_reasons") or ("rendered",))
                rkey = f"{record_kind}:{eid}:{rev}:{bd}"
                cur = self.db.execute(
                    """
                    INSERT OR IGNORE INTO v3_event_reminder_acks (
                        event_id, record_kind, revision, broadcast_date,
                        reminder_key, run_id, trigger_reasons_json, acked_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        eid,
                        record_kind,
                        rev,
                        bd,
                        rkey,
                        run_id,
                        json.dumps(triggers, ensure_ascii=False),
                        ack_utc,
                    ),
                )
                if cur.rowcount > 0:
                    written += 1
            self._assert_capacity()
            self.db.execute("COMMIT")
            return written
        except Exception:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    def import_from_v2_event_db(
        self,
        v2_events_db_path: str | Path,
        *,
        record_kind: str = "formal",
    ) -> dict[str, Any]:
        """Strictly read-only one-way import from existing V2 events DB into V3."""
        if self.read_only:
            raise Invalid("v3_event_store_read_only")
        if record_kind not in ALLOWED_RECORD_KINDS:
            raise Invalid(f"invalid_record_kind:{record_kind}")
        src = external_path(v2_events_db_path)
        if not src.is_file():
            raise Invalid(f"v2_event_db_not_found:{src}")

        imported = 0
        skipped = 0
        skipped_forbidden = 0
        uri = src.as_uri() + "?mode=ro"
        acks_imported = 0
        acks_skipped_invalid = 0
        ambiguous_revisionless_events = 0
        with closing(sqlite3.connect(uri, uri=True)) as v2_conn:
            v2_conn.row_factory = sqlite3.Row
            v2_tables = {
                r[0]
                for r in v2_conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
            has_rev_tbl = "v2_event_revisions" in v2_tables
            has_ack_tbl = "v2_event_reminder_acks" in v2_tables
            events = v2_conn.execute(
                "SELECT * FROM v2_events ORDER BY first_received_at ASC, event_id ASC"
            ).fetchall()

            for ev in events:
                v2_eid = ev["event_id"]
                raw_ev_rows = v2_conn.execute(
                    "SELECT * FROM v2_event_evidence WHERE event_id = ? ORDER BY received_at ASC, link_id ASC",
                    (v2_eid,),
                ).fetchall()
                ev_rows = [
                    r
                    for r in raw_ev_rows
                    if str(r["source_id"] or "").strip().lower() not in FORBIDDEN_EVENT_SOURCES
                ]
                if not ev_rows:
                    if raw_ev_rows:
                        skipped_forbidden += 1
                    continue
                had_forbidden_evidence = len(ev_rows) < len(raw_ev_rows)
                v3_eid = f"v2imp-{record_kind}-{v2_eid}"
                exists = self.db.execute(
                    "SELECT 1 FROM v3_events WHERE event_id = ?",
                    (v3_eid,),
                ).fetchone()
                if exists is not None:
                    skipped += 1
                    continue

                canon_key = f"v2imp:{record_kind}:{ev['canonical_key']}"
                has_4tuple = bool(
                    ev["subject"] and ev["action"] and ev["object_name"] and ev["report_period"]
                )
                now_utc = normalize_utc_key(self.clock())
                min_surviving_rec_utc = min(normalize_utc_key(r["received_at"]) for r in ev_rows)
                first_rec_utc = (
                    min_surviving_rec_utc
                    if had_forbidden_evidence
                    else min(min_surviving_rec_utc, normalize_utc_key(ev["first_received_at"]))
                )
                last_upd_utc = (
                    normalize_utc_key(ev_rows[-1]["received_at"])
                    if had_forbidden_evidence
                    else max(first_rec_utc, normalize_utc_key(ev["last_updated_at"]))
                )
                is_cninfo_ev = any(r["source_id"] == "cninfo_disclosure" for r in ev_rows)
                raw_ev_title = ev_rows[0]["title"] if had_forbidden_evidence else ev["title"]
                raw_ev_summary = ev_rows[0]["summary"] if had_forbidden_evidence else ev["summary"]
                raw_ev_span = ev_rows[0]["raw_time_span"] if had_forbidden_evidence else ev["raw_time_span"]
                ev_title = (
                    strip_stock_codes_for_sector_aggregation(raw_ev_title)
                    if is_cninfo_ev
                    else raw_ev_title
                ) or raw_ev_title
                ev_summary = (
                    strip_stock_codes_for_sector_aggregation(raw_ev_summary)
                    if is_cninfo_ev
                    else raw_ev_summary
                ) or ev_title

                rev_rows = (
                    v2_conn.execute(
                        "SELECT * FROM v2_event_revisions WHERE event_id = ? ORDER BY revision ASC, rev_row_id ASC",
                        (v2_eid,),
                    ).fetchall()
                    if has_rev_tbl
                    else []
                )
                ack_rows = (
                    v2_conn.execute(
                        "SELECT * FROM v2_event_reminder_acks WHERE event_id = ? ORDER BY acked_at ASC, ack_id ASC",
                        (v2_eid,),
                    ).fetchall()
                    if has_ack_tbl
                    else []
                )

                self.db.execute("BEGIN IMMEDIATE")
                try:
                    self.db.execute(
                        """
                        INSERT INTO v3_events (
                            event_id, record_kind, canonical_key, exact_4tuple, source_tier,
                            subject, action, object_name, report_period,
                            title, summary, raw_time_span,
                            first_received_at, first_received_at_utc, last_updated_at_utc
                        ) VALUES (?, ?, ?, ?, 'legacy_import', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            v3_eid,
                            record_kind,
                            canon_key,
                            1 if has_4tuple else 0,
                            ev["subject"],
                            ev["action"],
                            ev["object_name"],
                            ev["report_period"],
                            ev_title,
                            ev_summary,
                            raw_ev_span,
                            ev_rows[0]["received_at"],
                            first_rec_utc,
                            now_utc,
                        ),
                    )
                    norm_ev_rows: list[tuple[str, sqlite3.Row, str, str, list[str]]] = []
                    for r in ev_rows:
                        r_is_cninfo = r["source_id"] == "cninfo_disclosure"
                        r_title = (
                            strip_stock_codes_for_sector_aggregation(r["title"])
                            if r_is_cninfo
                            else r["title"]
                        ) or r["title"]
                        r_summary = (
                            strip_stock_codes_for_sector_aggregation(r["summary"])
                            if r_is_cninfo
                            else r["summary"]
                        ) or r_title
                        ev_dig = digest(
                            canonical(
                                {
                                    "evidence_id": r["evidence_id"],
                                    "title": r_title,
                                    "published_at": r["published_at"],
                                }
                            )
                        )
                        r_locator = sanitize_cninfo_locator(r["locator"], ev_dig) if r_is_cninfo else r["locator"]
                        r_secs_t, _ = resolve_impact_sectors(None, f"{r_title} {r_summary}", self.taxonomy)
                        r_secs = list(r_secs_t)
                        r_dict_ev = dict(r)
                        r_prec_ev = (
                            str(r["parsed_date_precision"])
                            if r["parsed_date_precision"] in ALLOWED_DATE_PRECISIONS
                            else "unresolved"
                        )
                        r_nver_ev = (
                            bool(r_dict_ev.get("parsed_needs_verification") or r_dict_ev.get("needs_verification"))
                            or (r_prec_ev != "exact_day")
                            or (not has_4tuple)
                        )
                        self.db.execute(
                            """
                            INSERT INTO v3_event_evidence (
                                event_id, record_kind, evidence_id, evidence_digest,
                                source_id, source_tier, source_license, locator,
                                title, summary, raw_time_span, source_timezone,
                                published_at, published_at_utc, received_at, received_at_utc,
                                parsed_event_date, parsed_date_precision, parsed_event_date_end,
                                parsed_direction, parsed_impact_level, parsed_impact_sectors_json, parsed_exact_4tuple,
                                has_rumor_cue, has_occurrence_cue, is_official_reschedule,
                                parsed_needs_verification, run_id, ingested_at_utc
                            ) VALUES (?, ?, ?, ?, ?, 'legacy_import', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, 'unknown', 'unknown', ?, ?, 0, 0, 0, ?, ?, ?)
                            """,
                            (
                                v3_eid,
                                record_kind,
                                r["evidence_id"],
                                ev_dig,
                                r["source_id"],
                                r["source_license"],
                                r_locator,
                                r_title,
                                r_summary,
                                r["raw_time_span"],
                                r["source_timezone"],
                                r["published_at"],
                                normalize_utc_key(r["published_at"]),
                                r["received_at"],
                                normalize_utc_key(r["received_at"]),
                                r["parsed_event_date"],
                                r["parsed_date_precision"],
                                json.dumps(r_secs, ensure_ascii=False),
                                1 if has_4tuple else 0,
                                1 if r_nver_ev else 0,
                                r["run_id"],
                                now_utc,
                            ),
                        )
                        norm_ev_rows.append((normalize_utc_key(r["received_at"]), r, r_title, r_summary, r_secs))

                    norm_ev_rows.sort(key=lambda t: (t[0], t[1]["link_id"]))
                    imp_sectors = json.loads(ev["impact_sectors_json"])
                    imp_level = ev["impact_level"] if ev["impact_level"] in ALLOWED_IMPACT_LEVELS else "unknown"
                    raw_ev_st = str(ev["status"] or "")
                    if raw_ev_st == "pruned":
                        eff_status = "confirmed"
                    elif raw_ev_st in ALLOWED_EVENT_STATUSES:
                        eff_status = raw_ev_st
                    else:
                        eff_status = "needs_verification"
                    final_prec = ev["date_precision"] if ev["date_precision"] in ALLOWED_DATE_PRECISIONS else "unresolved"
                    final_term = (
                        eff_status in ("confirmed", "cancelled", "expired_unverified")
                        or (not bool(ev["is_active"]))
                    )
                    final_nver = False if final_term else (
                        bool(ev["needs_verification"])
                        or (eff_status == "needs_verification")
                        or bool(ev["has_conflict"])
                        or (final_prec != "exact_day")
                        or (not has_4tuple)
                    )

                    def _pit_sectors(ts_utc: str) -> list[str]:
                        blob = " ".join(f"{rt} {rs}" for rts, _, rt, rs, _ in norm_ev_rows if rts <= ts_utc)
                        if not blob.strip():
                            return []
                        sec_tuple, _ = resolve_impact_sectors(None, blob, self.taxonomy)
                        return list(sec_tuple)

                    def _visible_dates_at(ts_utc: str) -> set[str]:
                        return {
                            str(r["parsed_event_date"])
                            for rts, r, _, _, _ in norm_ev_rows
                            if rts <= ts_utc and r["parsed_event_date"] is not None
                        }

                    def _first_seen_of_date(dt_val: str | None) -> str | None:
                        if dt_val is None:
                            return None
                        return min(
                            (rts for rts, r, _, _, _ in norm_ev_rows if r["parsed_event_date"] == dt_val),
                            default=None,
                        )

                    _EN_MONTH_MAP = {
                        "jan": 1, "january": 1, "feb": 2, "february": 2, "mar": 3, "march": 3,
                        "apr": 4, "april": 4, "may": 5, "jun": 6, "june": 6, "jul": 7, "july": 7,
                        "aug": 8, "august": 8, "sep": 9, "sept": 9, "september": 9,
                        "oct": 10, "october": 10, "nov": 11, "november": 11, "dec": 12, "december": 12,
                    }

                    def _validated_iso_date_end(val: Any, start_dt: str | None = None) -> str | None:
                        if not val:
                            return None
                        s = str(val).strip()
                        try:
                            d_end = date.fromisoformat(s)
                        except ValueError:
                            return None
                        if start_dt:
                            try:
                                if d_end < date.fromisoformat(str(start_dt).strip()):
                                    return None
                            except ValueError:
                                pass
                        return d_end.isoformat()

                    _NOTICE_PAREN_RE = re.compile(
                        r"\(\s*(?:notice|note|remark|errata|amendment|filing|see\s+also|通知|注|备注|公告|提示)\b[^)]*\)",
                        re.IGNORECASE,
                    )
                    _NOTICE_TAIL_RE = re.compile(
                        r"(?:\s*[;,]|\s+)\b(?:notice|note|remark|errata|amendment|通知|备注)\b"
                        r"(?:\s+(?:window|period|date|dates|extends|until|through|is|:)|\s*:).*$",
                        re.IGNORECASE,
                    )

                    def _extract_explicit_range_end(raw_span: str | None, start_dt: str | None) -> str | None:
                        if not raw_span:
                            return None
                        span_s = _NOTICE_TAIL_RE.sub(" ", _NOTICE_PAREN_RE.sub(" ", str(raw_span))).strip()
                        if not span_s:
                            return None

                        def _resolve_en_range_end(
                            m1_s: str, dy1_s: str, yr1_s: str | None, m2_s: str | None, dy2_s: str, yr2_s: str | None
                        ) -> str | None:
                            m1 = _EN_MONTH_MAP.get(m1_s.lower())
                            m2 = _EN_MONTH_MAP.get((m2_s or m1_s).lower())
                            if m1 is None or m2 is None:
                                return None
                            try:
                                if yr1_s and yr2_s:
                                    yr1, yr2 = int(yr1_s), int(yr2_s)
                                elif yr2_s:
                                    yr2 = int(yr2_s)
                                    yr1 = (yr2 - 1) if (m2 < m1) else yr2
                                elif yr1_s:
                                    yr1 = int(yr1_s)
                                    yr2 = (yr1 + 1) if (m2 < m1) else yr1
                                elif start_dt and len(start_dt) >= 4 and start_dt[:4].isdigit():
                                    yr1 = int(start_dt[:4])
                                    yr2 = (yr1 + 1) if (m2 < m1) else yr1
                                else:
                                    return None
                                d1_iso = date(yr1, m1, int(dy1_s)).isoformat()
                                d2_iso = date(yr2, m2, int(dy2_s)).isoformat()
                                if (start_dt is None or d1_iso == start_dt) and d2_iso >= d1_iso:
                                    return d2_iso
                            except ValueError:
                                return None
                            return None

                        best_match: tuple[int, str] | None = None

                        def _consider(pos: int, end_iso: str | None) -> None:
                            nonlocal best_match
                            if end_iso is None:
                                return
                            if best_match is None or pos < best_match[0]:
                                best_match = (pos, end_iso)

                        for m_rng in re.finditer(
                            r"(?<!\d)(\d{4}-\d{2}-\d{2})(?!\d)\s*(?:\.\.|~|—|–|-|至|到|to|through|thru|/)\s*(?<!\d)(\d{4}-\d{2}-\d{2})(?!\d)|"
                            r"\bbetween\s+(?<!\d)(\d{4}-\d{2}-\d{2})(?!\d)\s+and\s+(?<!\d)(\d{4}-\d{2}-\d{2})(?!\d)",
                            span_s,
                            re.IGNORECASE,
                        ):
                            d1 = m_rng.group(1) or m_rng.group(3)
                            d2 = m_rng.group(2) or m_rng.group(4)
                            if d1 and d2:
                                try:
                                    d1_v = date.fromisoformat(d1).isoformat()
                                    d2_v = date.fromisoformat(d2).isoformat()
                                    if (start_dt is None or d1_v == start_dt) and d2_v >= d1_v:
                                        _consider(m_rng.start(), d2_v)
                                except ValueError:
                                    pass

                        for m_en in re.finditer(
                            r"(?:\bbetween\s+)?\b([a-z]{3,9})\.?\s+(?<!\d)(\d{1,2})(?!\d)(?:\s*,?\s*(?<!\d)(\d{4})(?!\d))?\s*"
                            r"(?:to|through|thru|—|–|-|~|and)\s*"
                            r"(?:([a-z]{3,9})\.?\s+)?(?<!\d)(\d{1,2})(?!\d)(?:\s*,?\s*(?<!\d)(\d{4})(?!\d))?\b",
                            span_s,
                            re.IGNORECASE,
                        ):
                            _consider(
                                m_en.start(),
                                _resolve_en_range_end(
                                    m_en.group(1), m_en.group(2), m_en.group(3), m_en.group(4), m_en.group(5), m_en.group(6)
                                ),
                            )
                        for m_en_dmy in re.finditer(
                            r"(?<!\d)(\d{1,2})(?!\d)\s+([a-z]{3,9})\.?(?:\s*,?\s*(?<!\d)(\d{4})(?!\d))?\s*"
                            r"(?:to|through|thru|—|–|-|~)\s*"
                            r"(?<!\d)(\d{1,2})(?!\d)(?:\s+([a-z]{3,9})\.?)?(?:\s*,?\s*(?<!\d)(\d{4})(?!\d))?\b",
                            span_s,
                            re.IGNORECASE,
                        ):
                            _consider(
                                m_en_dmy.start(),
                                _resolve_en_range_end(
                                    m_en_dmy.group(2), m_en_dmy.group(1), m_en_dmy.group(3), m_en_dmy.group(5), m_en_dmy.group(4), m_en_dmy.group(6)
                                ),
                            )
                        for m_cn in re.finditer(
                            r"(?:(?<!\d)(\d{4})\s*年\s*)?(?<!\d)(\d{1,2})(?!\d)\s*月\s*(?<!\d)(\d{1,2})(?!\d)\s*日?\s*"
                            r"(?:至|到|~|—|–|-)\s*"
                            r"(?:(?<!\d)(\d{4})\s*年\s*)?(?:(?<!\d)(\d{1,2})(?!\d)\s*月\s*)?(?<!\d)(\d{1,2})(?!\d)\s*日?",
                            span_s,
                        ):
                            try:
                                if m_cn.group(1):
                                    y1 = int(m_cn.group(1))
                                elif start_dt and len(start_dt) >= 4 and start_dt[:4].isdigit():
                                    y1 = int(start_dt[:4])
                                else:
                                    continue
                                mo1, dy1 = int(m_cn.group(2)), int(m_cn.group(3))
                                mo2 = int(m_cn.group(5)) if m_cn.group(5) else mo1
                                if m_cn.group(4):
                                    y2 = int(m_cn.group(4))
                                else:
                                    y2 = (y1 + 1) if (mo2 < mo1) else y1
                                dy2 = int(m_cn.group(6))
                                d1_iso = date(y1, mo1, dy1).isoformat()
                                d2_iso = date(y2, mo2, dy2).isoformat()
                                if (start_dt is None or d1_iso == start_dt) and d2_iso >= d1_iso:
                                    _consider(m_cn.start(), d2_iso)
                            except ValueError:
                                continue
                        return best_match[1] if best_match is not None else None

                    ev_first_ingest_row = min(norm_ev_rows, key=lambda t: int(t[1]["link_id"])) if norm_ev_rows else None

                    def _pit_event_date_end(ts_utc: str, dt_val: str | None, prec_val: str) -> str | None:
                        if prec_val != "date_range":
                            return None
                        le_ranges = [
                            (rts, r)
                            for rts, r, _, _, _ in norm_ev_rows
                            if rts <= ts_utc and r["parsed_date_precision"] == "date_range"
                        ]
                        le_ranges.sort(
                            key=lambda pair: (
                                pair[0],
                                str(pair[1]["parsed_event_date"] or ""),
                                str(pair[1]["raw_time_span"] or ""),
                                str(pair[1]["evidence_id"] or ""),
                            )
                        )
                        for _, r in le_ranges:
                            if dt_val is None or r["parsed_event_date"] == dt_val:
                                parsed_end = _extract_explicit_range_end(r["raw_time_span"], r["parsed_event_date"])
                                if parsed_end is not None:
                                    return parsed_end
                        # V2 v2_event_evidence does not store per-evidence event_date_end; when link_id=1 came
                        # from a future >ts_utc row and no visible raw_time_span parses, fail closed to prevent
                        # leaking that future endpoint into earlier PIT cutoffs.
                        if ev_first_ingest_row is not None and ev_first_ingest_row[0] > ts_utc:
                            return None
                        return _validated_iso_date_end(ev["event_date_end"], dt_val)

                    def _pit_precision(
                        ts_utc: str,
                        dt_val: str | None,
                        *,
                        prev_prec: str | None = None,
                        prev_dt: str | None = None,
                    ) -> str:
                        le = [r for rts, r, _, _, _ in norm_ev_rows if rts <= ts_utc]
                        if dt_val is not None:
                            if prev_prec == "exact_day" and dt_val == prev_dt:
                                return "exact_day"
                            matching = [
                                str(r["parsed_date_precision"])
                                for r in le
                                if r["parsed_event_date"] == dt_val and r["parsed_date_precision"] in ALLOWED_DATE_PRECISIONS
                            ]
                            if "exact_day" in matching:
                                return "exact_day"
                            if matching:
                                return matching[-1]
                            for r in reversed(le):
                                if r["parsed_date_precision"] in ("date_range", "month", "exact_day"):
                                    return str(r["parsed_date_precision"])
                            return "exact_day"
                        for r in reversed(le):
                            p = r["parsed_date_precision"]
                            if p in ALLOWED_DATE_PRECISIONS:
                                return str(p)
                        return "unresolved"

                    def _pit_has_conflict(ts_utc: str, ch_type: str | None) -> bool:
                        c_low = (ch_type or "").lower()
                        if "conflict_resolved" in c_low or "rescheduled" in c_low:
                            return False
                        if "conflict" in c_low:
                            return True
                        le_dates = {
                            r["parsed_event_date"]
                            for rts, r, _, _, _ in norm_ev_rows
                            if rts <= ts_utc
                            and r["parsed_date_precision"] == "exact_day"
                            and r["parsed_event_date"] is not None
                        }
                        return len(le_dates) > 1

                    seq_counter = 0
                    first_confirmed_anchor: str | None = None
                    sanitized_max_rev = 1
                    if had_forbidden_evidence:
                        # P0-12: Mixed-source events containing stripped sec_edgar rows MUST reconstruct
                        # state versions purely from surviving allowed evidence rows (ignoring contaminated V2 state/revisions).
                        cur_san: dict[str, Any] | None = None
                        for rts, row_s, _, _, row_secs in norm_ev_rows:
                            r_dict = dict(row_s)
                            s_prec = (
                                str(r_dict["parsed_date_precision"])
                                if r_dict.get("parsed_date_precision") in ALLOWED_DATE_PRECISIONS
                                else "unresolved"
                            )
                            s_dt = r_dict.get("parsed_event_date")
                            seq_counter += 1
                            if cur_san is None:
                                init_nver = (s_prec != "exact_day") or (not has_4tuple)
                                cur_san = {
                                    "revision": 1,
                                    "impact_sectors_json": json.dumps(sorted(set(row_secs)), ensure_ascii=False),
                                    "impact_level": "unknown",
                                    "direction": "unknown",
                                    "date_precision": s_prec,
                                    "event_date": s_dt,
                                    "event_date_end": None,
                                    "actual_event_date": None,
                                    "status": "needs_verification" if init_nver else "upcoming",
                                    "confirmed_anchor_utc": None,
                                    "has_conflict": 0,
                                    "needs_verification": 1 if init_nver else 0,
                                    "is_active": 1,
                                }
                                self._append_state_version(
                                    event_id=v3_eid,
                                    record_kind=record_kind,
                                    version_seq=seq_counter,
                                    revision=1,
                                    change_type="v2_ro_import_sanitized_initial",
                                    impact_sectors=sorted(set(row_secs)),
                                    impact_level="unknown",
                                    direction="unknown",
                                    date_precision=s_prec,
                                    event_date=s_dt,
                                    event_date_end=None,
                                    actual_event_date=None,
                                    status=cur_san["status"],
                                    confirmed_anchor_utc=None,
                                    has_conflict=False,
                                    needs_verification=init_nver,
                                    is_active=True,
                                    effective_received_at_utc=max(first_rec_utc, rts),
                                    detail={"imported_from_v2_event_id": v2_eid, "sanitized_mixed_source": True},
                                    recorded_at_utc=now_utc,
                                )
                            else:
                                (
                                    m_sec, m_imp, m_dir, m_prec, m_dt, m_end, m_st, m_conf,
                                    m_nver, m_act, m_ctype, m_rev, _, _
                                ) = _compute_version_merge(
                                    base_ver=cur_san,
                                    existing_source_tier="legacy_import",
                                    src_tier="legacy_import",
                                    sectors=row_secs,
                                    impact_level="unknown",
                                    direction="unknown",
                                    date_prec=s_prec,
                                    ev_date=s_dt,
                                    is_resched=bool(r_dict.get("is_official_reschedule", False)),
                                    exact_4tuple=has_4tuple,
                                )
                                cur_san = {
                                    "revision": m_rev,
                                    "impact_sectors_json": json.dumps(sorted(set(m_sec)), ensure_ascii=False),
                                    "impact_level": m_imp,
                                    "direction": m_dir,
                                    "date_precision": m_prec,
                                    "event_date": m_dt,
                                    "event_date_end": m_end,
                                    "actual_event_date": None,
                                    "status": m_st,
                                    "confirmed_anchor_utc": None,
                                    "has_conflict": 1 if m_conf else 0,
                                    "needs_verification": 1 if m_nver else 0,
                                    "is_active": 1 if m_act else 0,
                                }
                                sanitized_max_rev = m_rev
                                self._append_state_version(
                                    event_id=v3_eid,
                                    record_kind=record_kind,
                                    version_seq=seq_counter,
                                    revision=m_rev,
                                    change_type=f"v2_ro_import_sanitized:{m_ctype}",
                                    impact_sectors=sorted(set(m_sec)),
                                    impact_level=m_imp,
                                    direction=m_dir,
                                    date_precision=m_prec,
                                    event_date=m_dt,
                                    event_date_end=m_end,
                                    actual_event_date=None,
                                    status=m_st,
                                    confirmed_anchor_utc=None,
                                    has_conflict=m_conf,
                                    needs_verification=m_nver,
                                    is_active=m_act,
                                    effective_received_at_utc=max(first_rec_utc, rts),
                                    detail={"imported_from_v2_event_id": v2_eid, "sanitized_mixed_source": True},
                                    recorded_at_utc=now_utc,
                                )
                    elif rev_rows:
                        ordered_revs = sorted(
                            rev_rows,
                            key=lambda r: (
                                normalize_utc_key(r["effective_received_at"]),
                                int(r["revision"]),
                                int(r["rev_row_id"]),
                            ),
                        )
                        rev_schedule: list[tuple[str, str, int, int, sqlite3.Row]] = []
                        for r_item in ordered_revs:
                            raw_e = max(first_rec_utc, normalize_utc_key(r_item["effective_received_at"]))
                            c_item_low = str(r_item["change_type"] or "").lower()
                            is_op_status_rev = c_item_low in ("status_changed", "pruned", "expired_unverified")
                            nd = r_item["new_event_date"]
                            vis_e = _first_seen_of_date(nd) if nd is not None else None
                            rdy_e = raw_e if is_op_status_rev else (max(raw_e, vis_e) if (vis_e is not None and vis_e > raw_e) else raw_e)
                            rev_schedule.append((rdy_e, raw_e, int(r_item["revision"]), int(r_item["rev_row_id"]), r_item))
                        applied_rev_ids: set[int] = set()

                        r0 = ordered_revs[0]
                        r0_rdy = rev_schedule[0][0]
                        prev_eff = first_rec_utc
                        running_conflict = False
                        running_active = True
                        running_impact = "unknown"
                        confirmed_actual_date: str | None = None
                        max_rev_applied = 0
                        last_applied: dict[str, Any] | None = None
                        unres_exact_dates: set[str] = set()

                        def _emit_visible_pit_initial(ts_utc: str, c_type: str) -> None:
                            nonlocal seq_counter, max_rev_applied, last_applied
                            vis_init = _visible_dates_at(ts_utc)
                            if len(vis_init) == 1:
                                v_dt: str | None = next(iter(vis_init))
                                v_prec = _pit_precision(ts_utc, v_dt)
                                v_conf = False
                                v_st = "needs_verification" if (v_prec != "exact_day" or (not has_4tuple)) else "upcoming"
                                if v_prec == "exact_day" and v_dt is not None:
                                    unres_exact_dates.add(v_dt)
                            elif len(vis_init) > 1:
                                v_dt = None
                                v_prec = "unresolved"
                                v_conf = True
                                v_st = "needs_verification"
                            else:
                                v_dt = None
                                v_prec = _pit_precision(ts_utc, None)
                                v_conf = False
                                v_st = "needs_verification" if (v_prec != "exact_day" or (not has_4tuple)) else "upcoming"
                            v_nver = v_conf or (v_st == "needs_verification") or (v_prec != "exact_day") or (not has_4tuple)
                            v_end = _pit_event_date_end(ts_utc, v_dt, v_prec)
                            v_secs = _pit_sectors(ts_utc)
                            seq_counter += 1
                            max_rev_applied = 1
                            self._append_state_version(
                                event_id=v3_eid,
                                record_kind=record_kind,
                                version_seq=seq_counter,
                                revision=1,
                                change_type=c_type,
                                impact_sectors=v_secs,
                                impact_level=running_impact,
                                direction="unknown",
                                date_precision=v_prec,
                                event_date=v_dt,
                                event_date_end=v_end,
                                actual_event_date=None,
                                status=v_st,
                                confirmed_anchor_utc=None,
                                has_conflict=v_conf,
                                needs_verification=v_nver,
                                is_active=True,
                                effective_received_at_utc=ts_utc,
                                detail={"imported_from_v2_event_id": v2_eid, "pit_visible_only": True},
                                recorded_at_utc=now_utc,
                            )
                            last_applied = {
                                "revision": 1,
                                "impact_sectors": v_secs,
                                "impact_level": running_impact,
                                "date_precision": v_prec,
                                "event_date": v_dt,
                                "event_date_end": v_end,
                                "actual_event_date": None,
                                "status": v_st,
                                "confirmed_anchor_utc": None,
                                "has_conflict": v_conf,
                                "needs_verification": v_nver,
                                "is_active": True,
                            }

                        has_due_at_first = any(item[0] <= first_rec_utc for item in rev_schedule)
                        if not has_due_at_first and r0_rdy > first_rec_utc:
                            raw_init_dt = r0["old_event_date"]
                            vis0 = _visible_dates_at(first_rec_utc)
                            if r0["old_status"] in ALLOWED_EVENT_STATUSES and (raw_init_dt is None or raw_init_dt in vis0):
                                seq_counter += 1
                                init_st = str(r0["old_status"])
                                init_dt = raw_init_dt
                                init_prec = _pit_precision(first_rec_utc, init_dt)
                                init_conf = False
                                init_term = init_st in ("confirmed", "cancelled", "expired_unverified")
                                init_nver = False if init_term else (
                                    init_st == "needs_verification"
                                    or init_conf
                                    or init_prec != "exact_day"
                                    or (not has_4tuple)
                                )
                                if init_st == "confirmed":
                                    first_confirmed_anchor = first_rec_utc
                                if init_dt is not None and init_prec == "exact_day":
                                    unres_exact_dates.add(init_dt)
                                init_secs = _pit_sectors(first_rec_utc)
                                init_end = _pit_event_date_end(first_rec_utc, init_dt, init_prec)
                                init_act_dt = init_dt if init_st == "confirmed" else None
                                init_anchor = first_confirmed_anchor if init_st == "confirmed" else None
                                init_active = init_st not in ("cancelled", "expired_unverified")
                                running_active = init_active
                                self._append_state_version(
                                    event_id=v3_eid,
                                    record_kind=record_kind,
                                    version_seq=seq_counter,
                                    revision=1,
                                    change_type="v2_ro_import_initial",
                                    impact_sectors=init_secs,
                                    impact_level=running_impact,
                                    direction="unknown",
                                    date_precision=init_prec,
                                    event_date=init_dt,
                                    event_date_end=init_end,
                                    actual_event_date=init_act_dt,
                                    status=init_st,
                                    confirmed_anchor_utc=init_anchor,
                                    has_conflict=init_conf,
                                    needs_verification=init_nver,
                                    is_active=init_active,
                                    effective_received_at_utc=first_rec_utc,
                                    detail={"imported_from_v2_event_id": v2_eid},
                                    recorded_at_utc=now_utc,
                                )
                                max_rev_applied = 1
                                last_applied = {
                                    "revision": 1,
                                    "impact_sectors": init_secs,
                                    "impact_level": running_impact,
                                    "date_precision": init_prec,
                                    "event_date": init_dt,
                                    "event_date_end": init_end,
                                    "actual_event_date": init_act_dt,
                                    "status": init_st,
                                    "confirmed_anchor_utc": init_anchor,
                                    "has_conflict": init_conf,
                                    "needs_verification": init_nver,
                                    "is_active": init_active,
                                }
                            else:
                                _emit_visible_pit_initial(first_rec_utc, "v2_ro_import_initial")

                        def _apply_rev_row(rev_r: sqlite3.Row, eff_ts: str) -> None:
                            nonlocal prev_eff, max_rev_applied, seq_counter, running_conflict
                            nonlocal running_active, running_impact, first_confirmed_anchor, confirmed_actual_date, last_applied
                            r_rev_num = int(rev_r["revision"])
                            r_ctype = str(rev_r["change_type"] or "")
                            c_low = r_ctype.lower()
                            try:
                                r_detail_obj = json.loads(rev_r["detail_json"]) if rev_r["detail_json"] else {}
                            except Exception:
                                r_detail_obj = {}
                            if not isinstance(r_detail_obj, dict):
                                r_detail_obj = {}
                            if r_rev_num < max_rev_applied and last_applied is not None:
                                prev_eff = eff_ts
                                cur_secs = _pit_sectors(eff_ts)
                                if sorted(cur_secs) != sorted(last_applied["impact_sectors"]):
                                    seq_counter += 1
                                    self._append_state_version(
                                        event_id=v3_eid,
                                        record_kind=record_kind,
                                        version_seq=seq_counter,
                                        revision=last_applied["revision"],
                                        change_type=f"v2_rev_ooo_sectors:{r_ctype}",
                                        impact_sectors=cur_secs,
                                        impact_level=last_applied["impact_level"],
                                        direction="unknown",
                                        date_precision=last_applied["date_precision"],
                                        event_date=last_applied["event_date"],
                                        event_date_end=last_applied["event_date_end"],
                                        actual_event_date=last_applied["actual_event_date"],
                                        status=last_applied["status"],
                                        confirmed_anchor_utc=last_applied["confirmed_anchor_utc"],
                                        has_conflict=last_applied["has_conflict"],
                                        needs_verification=last_applied["needs_verification"],
                                        is_active=last_applied["is_active"],
                                        effective_received_at_utc=eff_ts,
                                        detail={"imported_from_v2_event_id": v2_eid, "v2_change_type": r_ctype},
                                        recorded_at_utc=now_utc,
                                    )
                                    last_applied = {**last_applied, "impact_sectors": cur_secs}
                                return
                            prev_eff = eff_ts
                            max_rev_applied = r_rev_num
                            seq_counter += 1
                            raw_new_st = str(rev_r["new_status"] or "")
                            if raw_new_st == "pruned" or "pruned" in c_low:
                                ds_fin = str(r_detail_obj.get("final_status") or "")
                                if ds_fin in ("confirmed", "cancelled"):
                                    r_st = ds_fin
                                elif raw_new_st == "pruned" and last_applied is not None and last_applied["status"] in ("confirmed", "cancelled"):
                                    r_st = last_applied["status"]
                                elif raw_new_st == "pruned":
                                    r_st = "confirmed"
                                else:
                                    r_st = "cancelled"
                                running_active = False
                            else:
                                r_st = raw_new_st if raw_new_st in ALLOWED_EVENT_STATUSES else "needs_verification"
                                if r_st in ("cancelled", "expired_unverified"):
                                    running_active = False
                                elif c_low == "status_changed" and r_st == "confirmed":
                                    running_active = True
                            det_imp = r_detail_obj.get("impact_level")
                            if isinstance(det_imp, str) and det_imp in ALLOWED_IMPACT_LEVELS:
                                running_impact = det_imp
                            elif (
                                (r_st in ("confirmed", "cancelled") or (not running_active))
                                and running_impact == "unknown"
                                and not any(rts > eff_ts for rts, _, _, _, _ in norm_ev_rows)
                                and not any(
                                    item[0] > eff_ts
                                    for item in rev_schedule
                                    if int(item[4]["rev_row_id"]) != int(rev_r["rev_row_id"])
                                )
                            ):
                                running_impact = imp_level if imp_level in ALLOWED_IMPACT_LEVELS else running_impact
                            vis_now = _visible_dates_at(eff_ts)
                            raw_r_dt = rev_r["new_event_date"]
                            if (
                                raw_r_dt is not None
                                and raw_r_dt not in vis_now
                                and _first_seen_of_date(raw_r_dt) is not None
                            ):
                                r_dt = (
                                    last_applied["event_date"]
                                    if (
                                        last_applied is not None
                                        and last_applied["event_date"] is not None
                                        and last_applied["event_date"] in vis_now
                                    )
                                    else None
                                )
                                r_prec = _pit_precision(
                                    eff_ts,
                                    r_dt,
                                    prev_prec=last_applied["date_precision"] if last_applied is not None else None,
                                    prev_dt=last_applied["event_date"] if last_applied is not None else None,
                                )
                            else:
                                r_dt = raw_r_dt
                                r_prec = _pit_precision(
                                    eff_ts,
                                    r_dt,
                                    prev_prec=last_applied["date_precision"] if last_applied is not None else None,
                                    prev_dt=last_applied["event_date"] if last_applied is not None else None,
                                )
                            if "conflict_resolved" in c_low or "rescheduled" in c_low:
                                running_conflict = False
                                unres_exact_dates.clear()
                                if r_dt is not None and r_prec == "exact_day":
                                    unres_exact_dates.add(r_dt)
                            elif "conflict" in c_low:
                                running_conflict = True
                            elif r_dt is not None and r_prec == "exact_day":
                                unres_exact_dates.add(r_dt)
                            is_conf = r_st == "confirmed"
                            was_confirmed_before = first_confirmed_anchor is not None
                            if is_conf and first_confirmed_anchor is None:
                                first_confirmed_anchor = eff_ts
                            r_term = r_st in ("confirmed", "cancelled", "expired_unverified") or (not running_active)
                            r_nver = False if r_term else (
                                r_st == "needs_verification"
                                or running_conflict
                                or r_prec != "exact_day"
                                or (not has_4tuple)
                            )
                            r_active = running_active
                            r_secs = _pit_sectors(eff_ts)
                            r_end = _pit_event_date_end(eff_ts, r_dt, r_prec)
                            if is_conf:
                                if (not was_confirmed_before) or (c_low in ("status_changed", "pruned")):
                                    if r_dt is not None and (r_dt in vis_now or _first_seen_of_date(r_dt) is None):
                                        r_act_dt = r_dt
                                    elif (
                                        last_applied is not None
                                        and last_applied["event_date"] is not None
                                        and last_applied["event_date"] in vis_now
                                    ):
                                        r_act_dt = last_applied["event_date"]
                                    else:
                                        r_act_dt = None
                                    confirmed_actual_date = r_act_dt
                                else:
                                    r_act_dt = confirmed_actual_date
                            else:
                                r_act_dt = None
                            r_anchor = first_confirmed_anchor if is_conf else None
                            self._append_state_version(
                                event_id=v3_eid,
                                record_kind=record_kind,
                                version_seq=seq_counter,
                                revision=r_rev_num,
                                change_type=f"v2_rev:{r_ctype}",
                                impact_sectors=r_secs,
                                impact_level=running_impact,
                                direction="unknown",
                                date_precision=r_prec,
                                event_date=r_dt,
                                event_date_end=r_end,
                                actual_event_date=r_act_dt,
                                status=r_st,
                                confirmed_anchor_utc=r_anchor,
                                has_conflict=running_conflict,
                                needs_verification=r_nver,
                                is_active=r_active,
                                effective_received_at_utc=eff_ts,
                                detail={"imported_from_v2_event_id": v2_eid, "v2_change_type": r_ctype},
                                recorded_at_utc=now_utc,
                            )
                            last_applied = {
                                "revision": r_rev_num,
                                "impact_sectors": r_secs,
                                "impact_level": running_impact,
                                "date_precision": r_prec,
                                "event_date": r_dt,
                                "event_date_end": r_end,
                                "actual_event_date": r_act_dt,
                                "status": r_st,
                                "confirmed_anchor_utc": r_anchor,
                                "has_conflict": running_conflict,
                                "needs_verification": r_nver,
                                "is_active": r_active,
                            }

                        timeline_ts = sorted(
                            {first_rec_utc}
                            | {rts for rts, _, _, _, _ in norm_ev_rows}
                            | {item[0] for item in rev_schedule}
                        )
                        for ts in timeline_ts:
                            due_items = [
                                item
                                for item in rev_schedule
                                if int(item[4]["rev_row_id"]) not in applied_rev_ids and item[0] <= ts
                            ]
                            if not due_items and last_applied is None:
                                _emit_visible_pit_initial(ts, "v2_ro_import_ooo_pit_initial")
                            due_items.sort(key=lambda item: (item[0], item[2], item[3]))
                            ran_clear_at_ts = False
                            for _, _, _, r_row_id, rev_r in due_items:
                                _apply_rev_row(rev_r, ts)
                                applied_rev_ids.add(r_row_id)
                                c_ts = str(rev_r["change_type"] or "").lower()
                                if "rescheduled" in c_ts or "conflict_resolved" in c_ts:
                                    ran_clear_at_ts = True

                            if not ran_clear_at_ts:
                                for rts, row_ev, _, _, _ in norm_ev_rows:
                                    if rts == ts and row_ev["parsed_date_precision"] == "exact_day" and row_ev["parsed_event_date"]:
                                        unres_exact_dates.add(str(row_ev["parsed_event_date"]))

                            if last_applied is not None:
                                prev_eff = max(prev_eff, ts)
                                cur_secs = _pit_sectors(ts)
                                cur_end = _pit_event_date_end(ts, last_applied["event_date"], last_applied["date_precision"])
                                has_deferred_conflict = any(
                                    int(item[4]["rev_row_id"]) not in applied_rev_ids
                                    and item[1] <= ts
                                    and item[0] > ts
                                    and "conflict" in str(item[4]["change_type"] or "").lower()
                                    and "resolved" not in str(item[4]["change_type"] or "").lower()
                                    for item in rev_schedule
                                )
                                interim_conflict = bool(last_applied["has_conflict"]) or (
                                    has_deferred_conflict
                                    and running_active
                                    and last_applied["status"] not in ("confirmed", "cancelled", "expired_unverified")
                                    and len(unres_exact_dates) >= 2
                                )
                                interim_nver = (
                                    False
                                    if (
                                        last_applied["status"] in ("confirmed", "cancelled", "expired_unverified")
                                        or (not running_active)
                                    )
                                    else (
                                        bool(last_applied["needs_verification"])
                                        or interim_conflict
                                        or last_applied["date_precision"] != "exact_day"
                                        or (not has_4tuple)
                                    )
                                )
                                if (
                                    sorted(cur_secs) != sorted(last_applied["impact_sectors"])
                                    or cur_end != last_applied["event_date_end"]
                                    or interim_conflict != bool(last_applied["has_conflict"])
                                    or interim_nver != bool(last_applied["needs_verification"])
                                ):
                                    seq_counter += 1
                                    self._append_state_version(
                                        event_id=v3_eid,
                                        record_kind=record_kind,
                                        version_seq=seq_counter,
                                        revision=last_applied["revision"],
                                        change_type="v2_ro_import_pit_evidence",
                                        impact_sectors=cur_secs,
                                        impact_level=last_applied["impact_level"],
                                        direction="unknown",
                                        date_precision=last_applied["date_precision"],
                                        event_date=last_applied["event_date"],
                                        event_date_end=cur_end,
                                        actual_event_date=last_applied["actual_event_date"],
                                        status="needs_verification" if (interim_conflict and last_applied["status"] in ("upcoming", "rescheduled")) else last_applied["status"],
                                        confirmed_anchor_utc=last_applied["confirmed_anchor_utc"],
                                        has_conflict=interim_conflict,
                                        needs_verification=interim_nver,
                                        is_active=last_applied["is_active"],
                                        effective_received_at_utc=ts,
                                        detail={"imported_from_v2_event_id": v2_eid},
                                        recorded_at_utc=now_utc,
                                    )
                                    last_applied = {
                                        **last_applied,
                                        "impact_sectors": cur_secs,
                                        "event_date_end": cur_end,
                                        "status": "needs_verification" if (interim_conflict and last_applied["status"] in ("upcoming", "rescheduled")) else last_applied["status"],
                                        "has_conflict": interim_conflict,
                                        "needs_verification": interim_nver,
                                    }

                        last_ver = self._latest_version_row(v3_eid)
                        final_eff = max(prev_eff, last_upd_utc)
                        final_pit_end = _pit_event_date_end(final_eff, ev["event_date"], final_prec)
                        final_valid_end = _validated_iso_date_end(ev["event_date_end"], ev["event_date"])
                        final_norm_end = None if final_prec == "exact_day" else (final_pit_end if final_pit_end is not None else final_valid_end)
                        if last_ver is not None and (
                            last_ver["status"] != eff_status
                            or int(last_ver["revision"]) != int(ev["revision"])
                            or last_ver["event_date"] != ev["event_date"]
                            or last_ver["event_date_end"] != final_norm_end
                            or last_ver["date_precision"] != final_prec
                            or sorted(json.loads(last_ver["impact_sectors_json"])) != sorted(imp_sectors)
                            or last_ver["impact_level"] != imp_level
                            or bool(last_ver["has_conflict"]) != bool(ev["has_conflict"])
                            or bool(last_ver["needs_verification"]) != final_nver
                            or bool(last_ver["is_active"]) != bool(ev["is_active"])
                        ):
                            seq_counter += 1
                            anchor_final = (first_confirmed_anchor or final_eff) if eff_status == "confirmed" else None
                            final_act_dt = (
                                (confirmed_actual_date if first_confirmed_anchor is not None else ev["event_date"])
                                if eff_status == "confirmed"
                                else None
                            )
                            self._append_state_version(
                                event_id=v3_eid,
                                record_kind=record_kind,
                                version_seq=seq_counter,
                                revision=int(ev["revision"]),
                                change_type="v2_ro_import_final",
                                impact_sectors=imp_sectors,
                                impact_level=imp_level,
                                direction="unknown",
                                date_precision=final_prec,
                                event_date=ev["event_date"],
                                event_date_end=final_norm_end,
                                actual_event_date=final_act_dt,
                                status=eff_status,
                                confirmed_anchor_utc=anchor_final,
                                has_conflict=bool(ev["has_conflict"]),
                                needs_verification=final_nver,
                                is_active=bool(ev["is_active"]),
                                effective_received_at_utc=final_eff,
                                detail={"imported_from_v2_event_id": v2_eid},
                                recorded_at_utc=now_utc,
                            )
                    else:
                        max_ev_rec = max(t[0] for t in norm_ev_rows)
                        raw_v2_status = str(ev["status"] or "")
                        if raw_v2_status in ("upcoming", "needs_verification", "rescheduled") and bool(ev["is_active"]):
                            final_target = max(first_rec_utc, max_ev_rec)
                        else:
                            final_target = max(first_rec_utc, last_upd_utc, max_ev_rec)
                        earlier_rows = [t for t in norm_ev_rows if t[0] < final_target]
                        if earlier_rows:
                            v2_max_rev = max(1, int(ev["revision"]))
                            link_ids_monotonic = all(
                                int(norm_ev_rows[i][1]["link_id"]) < int(norm_ev_rows[i + 1][1]["link_id"])
                                for i in range(len(norm_ev_rows) - 1)
                            )
                            valid_by_step = (
                                _solve_revisionless_v2_pit_states(
                                    norm_ev_rows,
                                    final_rev=v2_max_rev,
                                    final_prec=final_prec,
                                    final_dt=ev["event_date"],
                                    raw_v2_status=raw_v2_status,
                                    final_conf=bool(ev["has_conflict"]),
                                    final_is_active=bool(ev["is_active"]),
                                )
                                if link_ids_monotonic
                                else None
                            )
                            cum_sectors: set[str] = set()
                            event_has_ambiguous_pit = False
                            for idx, (rts, row_p, _, _, row_secs) in enumerate(earlier_rows):
                                cum_sectors.update(row_secs)
                                r_dict = dict(row_p)
                                p_prec = (
                                    str(r_dict["parsed_date_precision"])
                                    if r_dict.get("parsed_date_precision") in ALLOWED_DATE_PRECISIONS
                                    else "unresolved"
                                )
                                p_dt = r_dict.get("parsed_event_date")
                                step_ts = max(first_rec_utc, rts)
                                p_end = _pit_event_date_end(step_ts, p_dt, p_prec)
                                step_rev_for_lc: int | None = None
                                step_prec_for_lc = p_prec
                                step_dt_for_lc = p_dt
                                step_st_for_lc = ""
                                step_conf_for_lc = False
                                seq_counter += 1
                                if idx == 0 and link_ids_monotonic:
                                    init_nver = (p_prec != "exact_day") or (not has_4tuple)
                                    init_status = "upcoming"
                                    step_rev_for_lc = 1
                                    step_st_for_lc = init_status
                                    self._append_state_version(
                                        event_id=v3_eid,
                                        record_kind=record_kind,
                                        version_seq=seq_counter,
                                        revision=1,
                                        change_type="v2_ro_import_initial",
                                        impact_sectors=sorted(cum_sectors),
                                        impact_level="unknown",
                                        direction="unknown",
                                        date_precision=p_prec,
                                        event_date=p_dt,
                                        event_date_end=p_end,
                                        actual_event_date=None,
                                        status=init_status,
                                        confirmed_anchor_utc=None,
                                        has_conflict=False,
                                        needs_verification=init_nver,
                                        is_active=True,
                                        effective_received_at_utc=step_ts,
                                        detail={"imported_from_v2_event_id": v2_eid},
                                        recorded_at_utc=now_utc,
                                    )
                                else:
                                    step_states = (
                                        valid_by_step[idx]
                                        if (link_ids_monotonic and valid_by_step is not None)
                                        else set()
                                    )
                                    if len(step_states) == 1:
                                        s_rev, s_prec, s_dt, s_st, s_conf = next(iter(step_states))
                                        step_rev_for_lc = s_rev
                                        step_prec_for_lc = s_prec
                                        step_dt_for_lc = s_dt
                                        step_st_for_lc = s_st
                                        step_conf_for_lc = s_conf
                                        v3_st = "needs_verification" if s_st == "awaiting_verification" else s_st
                                        v3_nver = s_conf or (v3_st == "needs_verification") or (s_prec != "exact_day") or (not has_4tuple)
                                        v3_end = _pit_event_date_end(step_ts, s_dt, s_prec)
                                        if s_st == "rescheduled" and not s_conf:
                                            m_ctype = "rescheduled"
                                        elif s_conf:
                                            m_ctype = "conflict_flagged"
                                        else:
                                            m_ctype = "evidence_merged"
                                        self._append_state_version(
                                            event_id=v3_eid,
                                            record_kind=record_kind,
                                            version_seq=seq_counter,
                                            revision=s_rev,
                                            change_type=f"v2_ro_import_step:{m_ctype}",
                                            impact_sectors=sorted(cum_sectors),
                                            impact_level="unknown",
                                            direction="unknown",
                                            date_precision=s_prec,
                                            event_date=s_dt,
                                            event_date_end=v3_end,
                                            actual_event_date=None,
                                            status=v3_st,
                                            confirmed_anchor_utc=None,
                                            has_conflict=s_conf,
                                            needs_verification=v3_nver,
                                            is_active=True,
                                            effective_received_at_utc=step_ts,
                                            detail={"imported_from_v2_event_id": v2_eid},
                                            recorded_at_utc=now_utc,
                                        )
                                    else:
                                        if idx == len(earlier_rows) - 1 or earlier_rows[idx + 1][0] > rts:
                                            event_has_ambiguous_pit = True
                                        ambig_rev = (
                                            1
                                            if idx == 0
                                            else (
                                                min(s[0] for s in step_states)
                                                if step_states
                                                else min(idx + 1, v2_max_rev)
                                            )
                                        )
                                        ambig_detail: dict[str, Any] = {
                                            "imported_from_v2_event_id": v2_eid,
                                            "revisionless_pit_ambiguous": True,
                                            "candidate_state_count": len(step_states),
                                        }
                                        if not link_ids_monotonic:
                                            ambig_detail["out_of_order_link_ids"] = True
                                        self._append_state_version(
                                            event_id=v3_eid,
                                            record_kind=record_kind,
                                            version_seq=seq_counter,
                                            revision=ambig_rev,
                                            change_type="v2_ro_import_ambiguous_missing_revisions",
                                            impact_sectors=sorted(cum_sectors),
                                            impact_level="unknown",
                                            direction="unknown",
                                            date_precision="unresolved",
                                            event_date=None,
                                            event_date_end=None,
                                            actual_event_date=None,
                                            status="needs_verification",
                                            confirmed_anchor_utc=None,
                                            has_conflict=True,
                                            needs_verification=True,
                                            is_active=True,
                                            effective_received_at_utc=step_ts,
                                            detail=ambig_detail,
                                            recorded_at_utc=now_utc,
                                        )

                                # P1-6 (Round 14): If this deterministic due exact_day step could undergo
                                # V2 advance_lifecycle (at 15:00+08:00) before the next visible cutoff,
                                # fail closed at max(step_ts, due_utc) rather than staying upcoming/false.
                                next_ts = (
                                    earlier_rows[idx + 1][0]
                                    if idx + 1 < len(earlier_rows)
                                    else final_target
                                )
                                if (
                                    step_rev_for_lc is not None
                                    and step_st_for_lc in ("upcoming", "rescheduled")
                                    and step_prec_for_lc == "exact_day"
                                    and step_dt_for_lc is not None
                                    and step_ts < next_ts
                                ):
                                    due_utc = normalize_utc_key(f"{step_dt_for_lc}T15:00:00+08:00")
                                    lc_eff = max(step_ts, due_utc)
                                    if lc_eff < next_ts:
                                        lc_possible = False
                                        lc_s: V2State = (
                                            step_rev_for_lc + 1,
                                            step_prec_for_lc,
                                            step_dt_for_lc,
                                            "awaiting_verification",
                                            step_conf_for_lc,
                                        )
                                        if idx + 1 < len(norm_ev_rows) and valid_by_step is not None:
                                            nxt_r = norm_ev_rows[idx + 1][1]
                                            raw_np = nxt_r["parsed_date_precision"]
                                            n_prec = str(raw_np) if raw_np in ALLOWED_DATE_PRECISIONS else "unresolved"
                                            n_dt = nxt_r["parsed_event_date"]
                                            n_choices = (False, True) if (n_prec == "exact_day" and n_dt is not None) else (False,)
                                            if any(
                                                _step_v2_evidence_state(lc_s, n_prec, n_dt, r_flag) in valid_by_step[idx + 1]
                                                for r_flag in n_choices
                                            ):
                                                lc_possible = True
                                        elif (
                                            raw_v2_status in ("awaiting_verification", "expired_unverified")
                                            and v2_max_rev >= step_rev_for_lc + 1
                                        ) or (v2_max_rev >= step_rev_for_lc + 2):
                                            lc_possible = True
                                        if lc_possible:
                                            event_has_ambiguous_pit = True
                                            seq_counter += 1
                                            self._append_state_version(
                                                event_id=v3_eid,
                                                record_kind=record_kind,
                                                version_seq=seq_counter,
                                                revision=min(step_rev_for_lc + 1, v2_max_rev),
                                                change_type="v2_ro_import_ambiguous_missing_revisions",
                                                impact_sectors=sorted(cum_sectors),
                                                impact_level="unknown",
                                                direction="unknown",
                                                date_precision="unresolved",
                                                event_date=None,
                                                event_date_end=None,
                                                actual_event_date=None,
                                                status="needs_verification",
                                                confirmed_anchor_utc=None,
                                                has_conflict=True,
                                                needs_verification=True,
                                                is_active=True,
                                                effective_received_at_utc=lc_eff,
                                                detail={
                                                    "imported_from_v2_event_id": v2_eid,
                                                    "revisionless_pit_ambiguous": True,
                                                    "lifecycle_due_ambiguous": True,
                                                },
                                                recorded_at_utc=now_utc,
                                            )
                            if event_has_ambiguous_pit:
                                ambiguous_revisionless_events += 1
                        seq_counter += 1
                        final_eff = final_target if (eff_status == "confirmed" or seq_counter > 1) else first_rec_utc
                        self._append_state_version(
                            event_id=v3_eid,
                            record_kind=record_kind,
                            version_seq=seq_counter,
                            revision=int(ev["revision"]),
                            change_type="v2_ro_import",
                            impact_sectors=imp_sectors,
                            impact_level=imp_level,
                            direction="unknown",
                            date_precision=final_prec,
                            event_date=ev["event_date"],
                            event_date_end=_pit_event_date_end(final_eff, ev["event_date"], final_prec),
                            actual_event_date=ev["event_date"] if eff_status == "confirmed" else None,
                            status=eff_status,
                            confirmed_anchor_utc=final_eff if eff_status == "confirmed" else None,
                            has_conflict=bool(ev["has_conflict"]),
                            needs_verification=final_nver,
                            is_active=bool(ev["is_active"]),
                            effective_received_at_utc=final_eff,
                            detail={"imported_from_v2_event_id": v2_eid},
                            recorded_at_utc=now_utc,
                        )

                    for ack_r in ([] if had_forbidden_evidence else ack_rows):
                        raw_ack_rev = ack_r["revision"]
                        if type(raw_ack_rev) is not int or raw_ack_rev < 1:
                            acks_skipped_invalid += 1
                            continue
                        try:
                            ack_bd = _parse_iso_date(ack_r["broadcast_date"], "broadcast_date")
                            ack_utc = normalize_utc_key(ack_r["acked_at"])
                        except Invalid:
                            acks_skipped_invalid += 1
                            continue
                        if ack_utc > now_utc:
                            acks_skipped_invalid += 1
                            continue
                        ack_sh_day = instant(ack_utc).astimezone(SHANGHAI_TZ).date().isoformat()
                        if ack_bd > ack_sh_day:
                            acks_skipped_invalid += 1
                            continue
                        ver_at_ack = self._latest_version_row(v3_eid, cutoff_utc=ack_utc)
                        if (
                            ver_at_ack is None
                            or ver_at_ack["record_kind"] != record_kind
                            or int(ver_at_ack["revision"]) != raw_ack_rev
                            or ver_at_ack["change_type"] == "v2_ro_import_ambiguous_missing_revisions"
                        ):
                            acks_skipped_invalid += 1
                            continue
                        cur_ack = self.db.execute(
                            """
                            INSERT OR IGNORE INTO v3_event_reminder_acks (
                                event_id, record_kind, revision, broadcast_date,
                                reminder_key, run_id, trigger_reasons_json, acked_at_utc
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                v3_eid,
                                record_kind,
                                raw_ack_rev,
                                ack_bd,
                                f"{record_kind}:v2imp:{ack_r['reminder_key']}",
                                ack_r["run_id"],
                                ack_r["trigger_reasons_json"],
                                ack_utc,
                            ),
                        )
                        if cur_ack.rowcount > 0:
                            acks_imported += 1

                    self._assert_capacity()
                    self.db.execute("COMMIT")
                    imported += 1
                except Exception:
                    if self.db.in_transaction:
                        self.db.execute("ROLLBACK")
                    raise

        return {
            "status": "OK",
            "source_db": str(src),
            "record_kind": record_kind,
            "imported_events": imported,
            "skipped_events": skipped,
            "skipped_forbidden_events": skipped_forbidden,
            "acks_imported": acks_imported,
            "acks_skipped_invalid": acks_skipped_invalid,
            "ambiguous_revisionless_events": ambiguous_revisionless_events,
        }
