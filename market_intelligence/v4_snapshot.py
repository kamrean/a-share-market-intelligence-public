"""V4 Layer 1 snapshot isolation, read-only V3 overlay, 4D permissions, claims & 8-type deltas."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
import re
from typing import Any, Mapping, Sequence

from .models import Invalid, digest
from .store import external_path
from .v2_contracts import V2Contract, V2Taxonomy, load_v2_contract, load_v2_taxonomy
from .v3_calendar import session_close_utc
from .v3_contracts import V3ExtensionContract, load_v3_extension_contract
from .v3_event_store import V3EventStore
from .v3_market_store import V3MarketStore
from .v3_transport import default_v3_data_dir, normalize_utc_key
from .v4_contracts import V4Contract, load_v4_contract, v4_contract_fingerprint

SHANGHAI_TZ = timezone(timedelta(hours=8))

ALLOWED_RECORD_KINDS = frozenset({"formal", "shadow", "replay", "drill"})
_TRUE_RUMOR_RE = re.compile(
    r"(?:传闻|网传|小道消息|小作文|未经证实|市场消息称|据知情人士|未核实|rumor|unconfirmed|allegedly)",
    re.IGNORECASE,
)


def item_has_tier_a_confirmation(ev: Mapping[str, Any]) -> bool:
    """Return True iff an event's `confirmed` status is backed by actual non-rumor Tier A primary confirmation (R3-P1-02)."""
    if type(ev.get("has_tier_a_confirmation")) is bool:
        return bool(ev["has_tier_a_confirmation"])
    if str(ev.get("effective_status") or "") != "confirmed":
        return False
    actual_d = ev.get("actual_event_date")
    if type(actual_d) is not str or len(actual_d) != 10:
        return False
    try:
        date.fromisoformat(actual_d)
    except ValueError:
        return False
    ev_text = f"{ev.get('title') or ''} {ev.get('summary') or ''}"
    if _TRUE_RUMOR_RE.search(ev_text):
        return False
    ev_rows = ev.get("evidence") or []
    tier_a_rows = [
        r
        for r in ev_rows
        if isinstance(r, Mapping)
        and str(r.get("source_tier") or "") == "tier_a_official"
        and not _TRUE_RUMOR_RE.search(f"{r.get('title') or ''} {r.get('summary') or ''}")
    ]
    if not tier_a_rows:
        return False
    if any("has_occurrence_cue" in r for r in tier_a_rows):
        return any(
            type(r.get("has_occurrence_cue")) in (bool, int) and bool(r.get("has_occurrence_cue"))
            for r in tier_a_rows
        )
    return True
ALLOWED_PERMISSION_PURPOSES = frozenset(
    {"local_storage", "personal_display", "model_outbound", "external_redistribution"}
)
ALLOWED_DELTA_TYPES = frozenset(
    {"added", "strengthened", "weakened", "reversed", "realized", "delayed", "cancelled", "revised"}
)
ALLOWED_CLAIM_KINDS = frozenset({"fact", "attribution", "scenario", "review"})
ALLOWED_CLAIM_TIME_WINDOWS = frozenset({"pre_close", "post_close", "future"})
ALLOWED_CLAIM_GRADES = frozenset(
    {
        "verified_fact",
        "strong_evidence",
        "reasonable_inference",
        "pending_verification",
        "unknown_cause",
        "verifiable_hypothesis",
    }
)
FORBIDDEN_DIRECTIONAL_GRADES = frozenset({"L1", "L2", "L3", "L4", "L5"})

_DEFAULT_LICENSE_PERMISSIONS: dict[str, dict[str, bool]] = {
    lic: {
        "local_storage": True,
        "personal_display": True,
        "model_outbound": True,
        "external_redistribution": False,
    }
    for lic in (
        "public_official",
        "public_disclosure",
        "public_feed",
        "personal_local_table",
        "personal_api_subscription",
        "akshare_public_adapter",
        "bls_public_official",
        "cninfo_public_disclosure",
        "data369_archive_api",
        "eastmoney_fastnews_public_feed",
        "fed_public_official",
        "hkex_public_official",
        "nvidia_public_ir",
        "sina_finance_public_feed",
        "sse_szse_public_stats",
        "swsresearch_public_web",
        "tushare_pro_personal",
        "v2_public_market_bundle",
        "wallstreetcn_public_feed",
    )
}
_DEFAULT_LICENSE_PERMISSIONS.update(
    {
        "display_only_local": {
            "local_storage": True,
            "personal_display": True,
            "model_outbound": False,
            "external_redistribution": False,
        },
        "storage_only_local": {
            "local_storage": True,
            "personal_display": False,
            "model_outbound": False,
            "external_redistribution": False,
        },
        "restricted_personal": {
            "local_storage": True,
            "personal_display": True,
            "model_outbound": False,
            "external_redistribution": False,
        },
    }
)

_HISTORICAL_OVERLAP_MARKERS = (
    "daily_briefs",
    "gemini_brief_budget.sqlite3",
    "p4firstdata_indices.sqlite3",
    "p4firstdata_news.sqlite3",
    "v2_market.sqlite3",
    "v2_events.sqlite3",
    "v2_budget.sqlite3",
    "v3_market.sqlite3",
    "v3_events.sqlite3",
    "v3_eval.sqlite3",
    "v3_corrections.sqlite3",
    "v3_budget.sqlite3",
)

_SNAPSHOT_CORE_KEYS = (
    "schema_version",
    "layer_id",
    "trade_date",
    "as_of_utc",
    "record_kind",
    "replay_tag",
    "eligible_for_forward_stats",
    "v4_contract_fingerprint",
    "prior_snapshot_id",
    "market_analysis",
    "events_analysis",
    "judgment_settlements",
    "tracked_changes",
    "scenarios",
    "deltas",
    "claims",
    "coverage_gaps",
    "evidence_registry",
)


def default_v4_data_dir() -> Path:
    """Return isolated external V4 root directory without touching V1/V2/V3."""
    return Path.home() / ".local" / "share" / "a-share-market-intelligence" / "v4"


def _paths_overlap(a: Path, b: Path) -> bool:
    ra = a.resolve()
    rb = b.resolve()
    return ra == rb or rb in ra.parents or ra in rb.parents


def external_v4_dir(
    data_dir: str | Path,
    *,
    forbidden_roots: Sequence[str | Path] = (),
) -> Path:
    """Validate an external V4 storage root outside Git checkouts and V1/V2/V3 roots & descendants."""
    raw = Path(data_dir)
    if not raw.is_absolute():
        raise Invalid("v4_absolute_external_path_required")
    if raw.exists() and not raw.is_dir():
        raise Invalid("v4_data_dir_must_be_directory")
    probe = external_path(raw / ".v4_dir_probe")
    root = probe.parent.resolve()
    if any(
        part.lower().startswith(("p4firstdata", "p4livenews")) or part.lower() == "daily_briefs"
        for part in root.parts
    ):
        raise Invalid("v4_protected_v1_path_forbidden")

    # Reject overlap or descent into default V2/V3 historical roots or any caller-specified forbidden root
    default_base = Path.home() / ".local" / "share" / "a-share-market-intelligence"
    protected_roots: list[Path] = [default_base / "v2", default_v3_data_dir()]
    for fr in forbidden_roots:
        protected_roots.append(Path(fr))
    for pr in protected_roots:
        if _paths_overlap(root, pr):
            raise Invalid("v4_workspace_must_not_overlap_or_descend_from_historical_root")

    # Walk self and every ancestor up to filesystem root (excluding the shared parent `a-share-market-intelligence`
    # whose sibling `v4/` is the sanctioned V4 home, while blocking direct placement in V1/V2/V3 directories or subdirs)
    default_v4_resolved = default_v4_data_dir().resolve()
    is_under_sanctioned_v4 = root == default_v4_resolved or default_v4_resolved in root.parents
    shared_parent_resolved = default_base.resolve()
    for anc in (root, *root.parents):
        if is_under_sanctioned_v4 and anc == shared_parent_resolved:
            break
        if any((anc / marker).exists() for marker in _HISTORICAL_OVERLAP_MARKERS):
            raise Invalid("v4_workspace_must_not_overlap_v1_v2_or_v3")
    return root


@dataclass(frozen=True, slots=True)
class V4Paths:
    root: Path
    market_db: Path
    events_db: Path
    research_db: Path
    lock_path: Path
    runs_dir: Path
    budget_dir: Path
    benchmark_dir: Path


def v4_paths(
    data_dir: str | Path | None = None,
    *,
    v3_data_dir: str | Path | None = None,
) -> V4Paths:
    """Return canonical isolated paths under the V4 external root."""
    forbidden = (v3_data_dir,) if v3_data_dir is not None else ()
    root = external_v4_dir(default_v4_data_dir() if data_dir is None else data_dir, forbidden_roots=forbidden)
    return V4Paths(
        root=root,
        market_db=root / "market.sqlite3",
        events_db=root / "events.sqlite3",
        research_db=root / "research.sqlite3",
        lock_path=root / ".v4_research.lock",
        runs_dir=root / "runs",
        budget_dir=root / "budget",
        benchmark_dir=root / "benchmark",
    )


def validate_record_kind(record_kind: str) -> str:
    if type(record_kind) is not str or record_kind not in ALLOWED_RECORD_KINDS:
        raise Invalid(f"v4_invalid_record_kind:{record_kind}")
    return record_kind


def default_v4_permission_policy() -> dict[str, dict[str, bool]]:
    """Return a fresh copy of the default 4D license permission matrix (fail-closed for unknown)."""
    return {lic: dict(perms) for lic, perms in _DEFAULT_LICENSE_PERMISSIONS.items()}


def evaluate_license_permissions(
    licenses: Sequence[Any],
    purpose: str,
    *,
    policy: Mapping[str, Mapping[str, bool]] | None = None,
) -> dict[str, Any]:
    """Evaluate 4D permission intersection for a set of upstream licenses (fail-closed on empty/missing/unknown)."""
    if type(purpose) is not str or purpose not in ALLOWED_PERMISSION_PURPOSES:
        raise Invalid(f"v4_invalid_permission_purpose:{purpose}")
    if isinstance(licenses, (str, bytes)) or not isinstance(licenses, Sequence):
        raise Invalid("v4_licenses_must_be_sequence")
    if len(licenses) == 0:
        return {
            "allowed": False,
            "purpose": purpose,
            "licenses": [],
            "denied_licenses": [],
            "unknown_licenses": [],
            "reason": "empty_license_set_denied",
        }
    cleaned: list[str] = []
    for raw in licenses:
        if raw is None or (type(raw) is str and not raw.strip()):
            return {
                "allowed": False,
                "purpose": purpose,
                "licenses": [],
                "denied_licenses": ["__missing_license__"],
                "unknown_licenses": ["__missing_license__"],
                "reason": "missing_license_denied",
            }
        if type(raw) is not str or raw != raw.strip():
            raise Invalid("v4_invalid_license_token")
        cleaned.append(raw)

    unique_licenses = sorted(set(cleaned))
    active_policy = policy if policy is not None else _DEFAULT_LICENSE_PERMISSIONS
    denied: list[str] = []
    unknown: list[str] = []
    for lic in unique_licenses:
        entry = active_policy.get(lic)
        if entry is None:
            unknown.append(lic)
            denied.append(lic)
            continue
        decision = entry.get(purpose)
        if type(decision) is not bool or decision is not True:
            denied.append(lic)
    if denied:
        reason = "unknown_license_denied" if unknown else f"purpose_{purpose}_denied"
        return {
            "allowed": False,
            "purpose": purpose,
            "licenses": unique_licenses,
            "denied_licenses": denied,
            "unknown_licenses": unknown,
            "reason": reason,
        }
    return {
        "allowed": True,
        "purpose": purpose,
        "licenses": unique_licenses,
        "denied_licenses": [],
        "unknown_licenses": [],
        "reason": "allowed",
    }


def _evaluate_all_purposes(
    licenses: Sequence[Any], *, policy: Mapping[str, Mapping[str, bool]] | None = None
) -> dict[str, bool]:
    return {
        p: bool(evaluate_license_permissions(licenses, p, policy=policy)["allowed"])
        for p in sorted(ALLOWED_PERMISSION_PURPOSES)
    }


def filter_events_by_permission(
    events: Sequence[Mapping[str, Any]],
    *,
    purpose: str = "local_storage",
    policy: Mapping[str, Mapping[str, bool]] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Enforce 4D permission gate before calculation/persistence: strip unauthorized evidence rows fail-closed."""
    kept: list[dict[str, Any]] = []
    stats = {"permission_denied_evidence_rows": 0, "permission_denied_events_dropped": 0}
    for ev in events:
        ev_rows = ev.get("evidence") or []
        allowed_rows: list[dict[str, Any]] = []
        for er in ev_rows:
            lic_val = er.get("source_license")
            res = evaluate_license_permissions([lic_val], purpose, policy=policy)
            if not res["allowed"]:
                stats["permission_denied_evidence_rows"] += 1
                continue
            allowed_rows.append(dict(er))
        if not allowed_rows:
            stats["permission_denied_events_dropped"] += 1
            continue
        if len(allowed_rows) == len(ev_rows):
            ev_copy = dict(ev)
            ev_copy["evidence"] = allowed_rows
            kept.append(ev_copy)
        else:
            rebuilt = _rebuild_event_from_valid_evidence(ev, allowed_rows)
            kept.append(rebuilt)
    return kept, stats


def collect_market_snapshot_licenses(snapshots: Sequence[Mapping[str, Any]]) -> list[Any]:
    """Collect licenses across every domain of every contributing market snapshot (preserving missing as None)."""
    licenses: list[Any] = []
    for snap in snapshots:
        domains = snap.get("domains") or {}
        if not domains:
            licenses.append(None)
            continue
        for dom_meta in domains.values():
            lic = dom_meta.get("source_license")
            if type(lic) is str and lic.strip():
                licenses.append(lic.strip())
            else:
                licenses.append(None)
    return licenses


def assert_market_snapshots_permitted(
    snapshots: Sequence[Mapping[str, Any]],
    *,
    purpose: str = "local_storage",
    policy: Mapping[str, Mapping[str, bool]] | None = None,
) -> dict[str, Any]:
    """Enforce 4D permission intersection across all market snapshots participating in a run."""
    licenses = collect_market_snapshot_licenses(snapshots)
    decision = evaluate_license_permissions(licenses, purpose, policy=policy)
    if not decision["allowed"]:
        raise Invalid(f"v4_market_permission_denied:{purpose}:{decision['reason']}")
    return decision


def _json_safe(obj: Any) -> Any:
    if isinstance(obj, Decimal):
        return str(obj)
    if isinstance(obj, dict):
        return {str(k): _json_safe(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_json_safe(v) for v in obj]
    return obj


def _extract_domain_published_utc(dom_meta: Mapping[str, Any]) -> str | None:
    """Return explicit published_at_utc/published_at from domain metadata or lineage if present."""
    for key in ("published_at_utc", "published_at"):
        val = dom_meta.get(key)
        if val is not None:
            return normalize_utc_key(str(val))
    lineage = dom_meta.get("lineage")
    if isinstance(lineage, Mapping):
        for key in ("published_at_utc", "published_at"):
            val = lineage.get(key)
            if val is not None:
                return normalize_utc_key(str(val))
    return None


def _rebuild_event_from_valid_evidence(
    ev: Mapping[str, Any], valid_ev_rows: Sequence[Mapping[str, Any]]
) -> dict[str, Any]:
    """Reconstruct event metadata strictly from PIT-eligible & permission-eligible evidence rows only."""
    ordered_rows = sorted(
        (dict(r) for r in valid_ev_rows),
        key=lambda r: (str(r["received_at_utc"]), str(r.get("link_id") or r.get("evidence_id") or "")),
    )
    lead = ordered_rows[0]
    latest = ordered_rows[-1]

    if any(r.get("source_tier") == "tier_a_official" for r in ordered_rows):
        vis_tier = "tier_a_official"
    elif any(r.get("source_tier") == "legacy_import" for r in ordered_rows):
        vis_tier = "legacy_import"
    else:
        vis_tier = "tier_b_fast_news"

    # Reconstruct impact sectors, level, direction, date & precision strictly from surviving evidence
    sectors_set: set[str] = set()
    impact_rank = {"high": 4, "medium": 3, "low": 2, "unknown": 1}
    best_impact = "unknown"
    directions: set[str] = set()
    ev_date: str | None = None
    ev_date_end: str | None = None
    ev_prec = "unresolved"
    raw_span: str | None = None
    any_reschedule = False
    any_occurrence = False

    for r in ordered_rows:
        raw_secs = r.get("parsed_impact_sectors_json")
        if isinstance(raw_secs, str):
            try:
                parsed_secs = json.loads(raw_secs)
            except ValueError:
                parsed_secs = []
        elif isinstance(raw_secs, list):
            parsed_secs = raw_secs
        else:
            parsed_secs = []
        for sc in parsed_secs:
            if isinstance(sc, str) and sc.strip():
                sectors_set.add(sc.strip())

        imp = str(r.get("parsed_impact_level") or "unknown")
        if impact_rank.get(imp, 1) > impact_rank.get(best_impact, 1):
            best_impact = imp
        d_val = str(r.get("parsed_direction") or "unknown")
        if d_val not in ("", "unknown"):
            directions.add(d_val)
        if r.get("parsed_event_date"):
            ev_date = str(r["parsed_event_date"])
            ev_prec = str(r.get("parsed_date_precision") or ev_prec)
            ev_date_end = str(r["parsed_event_date_end"]) if r.get("parsed_event_date_end") else None
        if r.get("raw_time_span"):
            raw_span = str(r["raw_time_span"])
        if r.get("is_official_reschedule"):
            any_reschedule = True
        if r.get("has_occurrence_cue"):
            any_occurrence = True

    if len(directions) == 1:
        rebuilt_dir = next(iter(directions))
    elif len(directions) > 1:
        rebuilt_dir = "mixed"
    else:
        rebuilt_dir = "unknown"

    # Reconstruct status strictly from surviving evidence (P0-04: NEVER inherit confirmed/actual_event_date/conflict
    # caused by filtered post-cutoff evidence!)
    if any_reschedule:
        rebuilt_status = "rescheduled"
    elif any_occurrence:
        rebuilt_status = "needs_verification"
    else:
        rebuilt_status = "upcoming"

    rebuilt = dict(ev)
    rebuilt["title"] = str(lead.get("title") or "")
    rebuilt["summary"] = str(lead.get("summary") or "")
    rebuilt["raw_time_span"] = raw_span
    rebuilt["source_tier"] = vis_tier
    rebuilt["impact_sectors"] = sorted(sectors_set)
    rebuilt["impact_level"] = best_impact
    rebuilt["direction"] = rebuilt_dir
    rebuilt["effective_event_date"] = ev_date
    rebuilt["event_date_end"] = ev_date_end
    rebuilt["effective_date_precision"] = ev_prec
    rebuilt["effective_status"] = rebuilt_status
    rebuilt["actual_event_date"] = None
    rebuilt["confirmed_anchor_utc"] = None
    rebuilt["has_tier_a_confirmation"] = False
    rebuilt["effective_conflict"] = bool(len(directions) > 1)
    rebuilt["revision"] = len(ordered_rows)
    rebuilt["evidence"] = ordered_rows
    rebuilt["evidence_count_as_of"] = len(ordered_rows)
    rebuilt["source_ids"] = sorted({str(r["source_id"]) for r in ordered_rows if r.get("source_id")})
    rebuilt["source_licenses"] = sorted({str(r["source_license"]) for r in ordered_rows if r.get("source_license")})
    rebuilt["latest_published_at_utc"] = max(str(r["published_at_utc"]) for r in ordered_rows)
    rebuilt["latest_received_at_utc"] = max(str(r["received_at_utc"]) for r in ordered_rows)
    rebuilt["store_origin"] = str(latest.get("store_origin") or ev.get("store_origin") or "v4_events")
    return rebuilt


class V4DualSourceReader:
    """Point-in-time reader overlaying isolated V4 stores over read-only V3 baseline stores.

    Never writes to V1/V2/V3 directories or allows V4 writes inside any V1/V2/V3 root or descendant.
    """

    def __init__(
        self,
        *,
        v4_data_dir: str | Path | None = None,
        v3_data_dir: str | Path | None = None,
        taxonomy: V2Taxonomy | None = None,
        v2_contract: V2Contract | None = None,
        v3_contract: V3ExtensionContract | None = None,
    ) -> None:
        self.v3_root = Path(v3_data_dir).resolve() if v3_data_dir is not None else None
        self.paths = v4_paths(v4_data_dir, v3_data_dir=self.v3_root)
        self.taxonomy = taxonomy if taxonomy is not None else load_v2_taxonomy()
        self.v2_contract = v2_contract if v2_contract is not None else load_v2_contract()
        self.v3_contract = (
            v3_contract
            if v3_contract is not None
            else load_v3_extension_contract(v2_contract=self.v2_contract, v2_taxonomy=self.taxonomy)
        )
        self._v4_market: V3MarketStore | None = None
        self._v3_market: V3MarketStore | None = None
        self._v4_events: V3EventStore | None = None
        self._v3_events: V3EventStore | None = None

        if self.paths.market_db.is_file():
            self._v4_market = V3MarketStore.open_readonly(
                self.paths.market_db, taxonomy=self.taxonomy, contract=self.v3_contract
            )
        if self.v3_root is not None and (self.v3_root / "v3_market.sqlite3").is_file():
            self._v3_market = V3MarketStore.open_readonly(
                self.v3_root / "v3_market.sqlite3", taxonomy=self.taxonomy, contract=self.v3_contract
            )
        if self.paths.events_db.is_file():
            self._v4_events = V3EventStore.open_readonly(self.paths.events_db, taxonomy=self.taxonomy)
        if self.v3_root is not None and (self.v3_root / "v3_events.sqlite3").is_file():
            self._v3_events = V3EventStore.open_readonly(
                self.v3_root / "v3_events.sqlite3", taxonomy=self.taxonomy
            )

    def close(self) -> None:
        for store in (self._v4_market, self._v3_market, self._v4_events, self._v3_events):
            if store is not None:
                store.close()
        self._v4_market = None
        self._v3_market = None
        self._v4_events = None
        self._v3_events = None

    def __enter__(self) -> "V4DualSourceReader":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def list_trade_dates(self, *, record_kind: str = "formal", domain: str = "core_daily") -> list[str]:
        rk = validate_record_kind(record_kind)
        dates: set[str] = set()
        if self._v3_market is not None:
            dates.update(self._v3_market.list_trade_dates(record_kind=rk, domain=domain))
        if self._v4_market is not None:
            dates.update(self._v4_market.list_trade_dates(record_kind=rk, domain=domain))
        return sorted(dates)

    def load_market_snapshot_as_of(
        self,
        trade_date: str,
        as_of_utc: str,
        *,
        record_kind: str = "formal",
        allow_backfill_replay: bool = False,
    ) -> dict[str, Any] | None:
        """Load the freshest PIT-eligible market snapshot across V4 and read-only V3 stores."""
        rk = validate_record_kind(record_kind)
        if type(allow_backfill_replay) is not bool:
            raise Invalid("v4_allow_backfill_replay_must_be_bool")
        cutoff = normalize_utc_key(as_of_utc)
        candidates: list[tuple[str, dict[str, Any]]] = []
        if self._v4_market is not None:
            snap = self._v4_market.load_market_snapshot_as_of(
                trade_date, cutoff, record_kind=rk, allow_backfill_replay=allow_backfill_replay
            )
            if snap is not None:
                candidates.append(("v4_market", snap))
        if self._v3_market is not None:
            snap = self._v3_market.load_market_snapshot_as_of(
                trade_date, cutoff, record_kind=rk, allow_backfill_replay=allow_backfill_replay
            )
            if snap is not None:
                candidates.append(("v3_market_readonly", snap))
        if not candidates:
            return None

        def _rank(item: tuple[str, dict[str, Any]]) -> tuple[int, str, int]:
            origin_label, snap = item
            doms = snap.get("domains") or {}
            core_dom = doms.get("core_daily") or next(iter(doms.values()), {})
            rec_utc = str(core_dom.get("received_at_utc") or "")
            is_v4 = 1 if origin_label == "v4_market" else 0
            return (1 if snap.get("valid_sector_count", 0) > 0 else 0, rec_utc, is_v4)

        origin_label, chosen = max(candidates, key=_rank)
        used_post_cutoff_backfill = False
        used_any_backfill = str(chosen.get("replay_tag", "")) == "backfill_assisted_replay"
        for dom_name, dom_meta in (chosen.get("domains") or {}).items():
            rec_utc = normalize_utc_key(str(dom_meta["received_at_utc"]))
            pub_utc = _extract_domain_published_utc(dom_meta)
            is_bf = dom_meta.get("origin_kind") == "historical_backfill"
            if is_bf:
                used_any_backfill = True
            if pub_utc is not None and pub_utc > cutoff:
                raise Invalid(f"v4_market_published_time_travel:{dom_name}:{pub_utc}>{cutoff}")
            if rec_utc > cutoff:
                if allow_backfill_replay and is_bf:
                    used_post_cutoff_backfill = True
                    continue
                raise Invalid(f"v4_market_time_travel_detected:{dom_name}:{rec_utc}>{cutoff}")

        enriched = dict(chosen)
        enriched["record_kind"] = rk
        enriched["store_origin"] = origin_label
        if used_post_cutoff_backfill or used_any_backfill:
            enriched["replay_tag"] = "backfill_assisted_replay"
            enriched["eligible_for_forward_stats"] = False
        return enriched

    def load_events_as_of(
        self,
        as_of_utc: str,
        *,
        record_kind: str = "formal",
        active_only: bool = False,
    ) -> tuple[list[dict[str, Any]], dict[str, int]]:
        """Overlay PIT events from V4 + read-only V3 with strict published_at<=as_of & received_at<=as_of.

        When any future evidence row is filtered out, metadata/tier/status are rebuilt strictly from
        the surviving PIT-eligible evidence rows so future facts never leak into historical snapshots.
        """
        rk = validate_record_kind(record_kind)
        cutoff = normalize_utc_key(as_of_utc)
        raw_sources: list[tuple[str, list[dict[str, Any]]]] = []
        if self._v3_events is not None:
            raw_sources.append(
                ("v3_events_readonly", self._v3_events.load_events_as_of(cutoff, record_kind=rk, active_only=active_only))
            )
        if self._v4_events is not None:
            raw_sources.append(
                ("v4_events", self._v4_events.load_events_as_of(cutoff, record_kind=rk, active_only=active_only))
            )

        stats = {
            "v3_loaded_count": 0,
            "v4_loaded_count": 0,
            "time_travel_evidence_filtered": 0,
            "time_travel_events_dropped": 0,
            "cross_store_dedup_merged": 0,
        }
        merged_by_key: dict[str, dict[str, Any]] = {}

        for origin_label, rows in raw_sources:
            if origin_label == "v3_events_readonly":
                stats["v3_loaded_count"] = len(rows)
            else:
                stats["v4_loaded_count"] = len(rows)

            for ev in rows:
                ev_rows = ev.get("evidence") or []
                valid_ev_rows: list[dict[str, Any]] = []
                filtered_any = False
                for er in ev_rows:
                    pub_raw = er.get("published_at_utc") or er.get("published_at")
                    rec_raw = er.get("received_at_utc") or er.get("received_at")
                    if pub_raw is None or rec_raw is None:
                        stats["time_travel_evidence_filtered"] += 1
                        filtered_any = True
                        continue
                    pub_utc = normalize_utc_key(str(pub_raw))
                    rec_utc = normalize_utc_key(str(rec_raw))
                    if pub_utc > cutoff or rec_utc > cutoff:
                        stats["time_travel_evidence_filtered"] += 1
                        filtered_any = True
                        continue
                    er_copy = dict(er)
                    er_copy["published_at_utc"] = pub_utc
                    er_copy["received_at_utc"] = rec_utc
                    er_copy["store_origin"] = origin_label
                    valid_ev_rows.append(er_copy)

                if not valid_ev_rows:
                    stats["time_travel_events_dropped"] += 1
                    continue

                if filtered_any:
                    ev_copy = _rebuild_event_from_valid_evidence(ev, valid_ev_rows)
                else:
                    ev_copy = dict(ev)
                    ev_copy["evidence"] = valid_ev_rows
                    ev_copy["evidence_count_as_of"] = len(valid_ev_rows)
                    ev_copy["store_origin"] = origin_label
                    ev_copy["source_ids"] = sorted({str(r["source_id"]) for r in valid_ev_rows if r.get("source_id")})
                    ev_copy["source_licenses"] = sorted(
                        {str(r["source_license"]) for r in valid_ev_rows if r.get("source_license")}
                    )
                    ev_copy["latest_published_at_utc"] = max(r["published_at_utc"] for r in valid_ev_rows)
                    ev_copy["latest_received_at_utc"] = max(r["received_at_utc"] for r in valid_ev_rows)
                    if not any(r.get("source_tier") == "tier_a_official" for r in valid_ev_rows) and ev_copy.get("source_tier") == "tier_a_official":
                        ev_copy = _rebuild_event_from_valid_evidence(ev_copy, valid_ev_rows)

                ckey = str(ev_copy.get("canonical_key") or ev_copy["event_id"])
                if ckey not in merged_by_key:
                    merged_by_key[ckey] = ev_copy
                else:
                    stats["cross_store_dedup_merged"] += 1
                    existing = merged_by_key[ckey]
                    by_evid = {str(r["evidence_id"]): r for r in existing["evidence"]}
                    for r in valid_ev_rows:
                        by_evid.setdefault(str(r["evidence_id"]), r)
                    combined_ev = sorted(by_evid.values(), key=lambda x: (x["received_at_utc"], str(x["evidence_id"])))
                    prefer_new = (
                        ev_copy["latest_received_at_utc"],
                        1 if origin_label == "v4_events" else 0,
                        int(ev_copy.get("revision", 0)),
                    ) > (
                        existing["latest_received_at_utc"],
                        1 if existing.get("store_origin") == "v4_events" else 0,
                        int(existing.get("revision", 0)),
                    )
                    base = dict(ev_copy if prefer_new else existing)
                    base["evidence"] = combined_ev
                    base["evidence_count_as_of"] = len(combined_ev)
                    base["source_ids"] = sorted({str(r["source_id"]) for r in combined_ev if r.get("source_id")})
                    base["source_licenses"] = sorted(
                        {str(r["source_license"]) for r in combined_ev if r.get("source_license")}
                    )
                    base["latest_published_at_utc"] = max(r["published_at_utc"] for r in combined_ev)
                    base["latest_received_at_utc"] = max(r["received_at_utc"] for r in combined_ev)
                    if any(r.get("source_tier") == "tier_a_official" for r in combined_ev):
                        base["source_tier"] = "tier_a_official"
                    # R3-P1-02 & R4-P1-01: Tier A confirmation MUST support the winning record's actual_event_date!
                    tier_a_confirm_dates = {
                        str(x["actual_event_date"])
                        for x in (existing, ev_copy)
                        if item_has_tier_a_confirmation(x) and isinstance(x.get("actual_event_date"), str)
                    }
                    base_actual = base.get("actual_event_date")
                    base["has_tier_a_confirmation"] = bool(
                        str(base.get("effective_status") or "") == "confirmed"
                        and isinstance(base_actual, str)
                        and base_actual in tier_a_confirm_dates
                    )
                    # P1-01b: Preserve cross-store direction conflict when merging V3 and V4 records
                    cross_dirs: set[str] = set()
                    for d_cand in (existing.get("direction"), ev_copy.get("direction")):
                        if isinstance(d_cand, str) and d_cand not in ("", "unknown"):
                            cross_dirs.add(d_cand)
                    for r in combined_ev:
                        rd = r.get("parsed_direction")
                        if isinstance(rd, str) and rd not in ("", "unknown"):
                            cross_dirs.add(rd)
                    base["effective_conflict"] = bool(
                        existing.get("effective_conflict") or ev_copy.get("effective_conflict") or len(cross_dirs) > 1
                    )
                    if len(cross_dirs) > 1:
                        base["direction"] = "mixed"
                    merged_ids = set(existing.get("merged_event_ids") or [str(existing["event_id"])])
                    merged_ids.update(ev_copy.get("merged_event_ids") or [str(ev_copy["event_id"])])
                    base["merged_event_ids"] = sorted(merged_ids)
                    merged_by_key[ckey] = base

        ordered = sorted(
            merged_by_key.values(),
            key=lambda x: (str(x.get("first_received_at_utc") or x["latest_received_at_utc"]), str(x["event_id"])),
        )
        return ordered, stats


def build_research_claim(
    *,
    claim_id: str | None = None,
    kind: str,
    subject_id: str,
    time_window: str,
    statement: str,
    evidence_refs: Sequence[str],
    grade: str,
    invalidation: str,
) -> dict[str, Any]:
    """Construct and validate a canonical 7-field V4 ResearchClaim (forbids L1-L5 in grade)."""
    if type(kind) is not str or kind not in ALLOWED_CLAIM_KINDS:
        raise Invalid(f"v4_claim_invalid_kind:{kind}")
    if type(subject_id) is not str or not subject_id.strip() or subject_id != subject_id.strip():
        raise Invalid("v4_claim_invalid_subject_id")
    if type(time_window) is not str or time_window not in ALLOWED_CLAIM_TIME_WINDOWS:
        raise Invalid(f"v4_claim_invalid_time_window:{time_window}")
    if type(statement) is not str or not statement.strip():
        raise Invalid("v4_claim_empty_statement")
    if isinstance(evidence_refs, (str, bytes)) or not isinstance(evidence_refs, Sequence) or not evidence_refs:
        raise Invalid("v4_claim_evidence_refs_required")
    refs: list[str] = []
    for ref in evidence_refs:
        if type(ref) is not str or not ref.strip() or ref != ref.strip():
            raise Invalid("v4_claim_invalid_evidence_ref")
        refs.append(ref)
    if len(set(refs)) != len(refs):
        raise Invalid("v4_claim_duplicate_evidence_refs")
    if type(grade) is not str or grade in FORBIDDEN_DIRECTIONAL_GRADES or grade not in ALLOWED_CLAIM_GRADES:
        raise Invalid(f"v4_claim_invalid_grade:{grade}")
    if type(invalidation) is not str or not invalidation.strip():
        raise Invalid("v4_claim_invalidation_required")

    payload = {
        "kind": kind,
        "subject_id": subject_id,
        "time_window": time_window,
        "statement": statement.strip(),
        "evidence_refs": refs,
        "grade": grade,
        "invalidation": invalidation.strip(),
    }
    cid = claim_id.strip() if isinstance(claim_id, str) and claim_id.strip() else f"clm_{digest(payload)[:16]}"
    return {"claim_id": cid, **payload}


def validate_research_claim(
    claim: Mapping[str, Any],
    *,
    evidence_registry: Mapping[str, Mapping[str, Any]],
    as_of_utc: str,
    trade_date: str,
) -> dict[str, Any]:
    """Validate a ResearchClaim against frozen evidence registry, PIT cutoff, and per-ref post-close intraday ban."""
    required_7 = ("kind", "subject_id", "time_window", "statement", "evidence_refs", "grade", "invalidation")
    for k in required_7:
        if k not in claim:
            raise Invalid(f"v4_claim_missing_field:{k}")
    normalized = build_research_claim(
        claim_id=str(claim["claim_id"]) if claim.get("claim_id") else None,
        kind=claim["kind"],
        subject_id=claim["subject_id"],
        time_window=claim["time_window"],
        statement=claim["statement"],
        evidence_refs=claim["evidence_refs"],
        grade=claim["grade"],
        invalidation=claim["invalidation"],
    )
    cutoff = normalize_utc_key(as_of_utc)
    close_utc = normalize_utc_key(session_close_utc(trade_date))

    ev_entries: list[Mapping[str, Any]] = []
    for ref in normalized["evidence_refs"]:
        entry = evidence_registry.get(ref)
        if entry is None:
            raise Invalid(f"v4_claim_fabricated_evidence_ref:{ref}")
        pub_raw = entry.get("published_at_utc")
        rec_raw = entry.get("received_at_utc")
        if pub_raw is None or rec_raw is None:
            raise Invalid(f"v4_claim_evidence_missing_timestamps:{ref}")
        pub_utc = normalize_utc_key(str(pub_raw))
        rec_utc = normalize_utc_key(str(rec_raw))
        is_backfill_market = bool(
            entry.get("evidence_kind") == "market"
            and entry.get("replay_tag") == "backfill_assisted_replay"
            and entry.get("backfill_assisted") is True
        )
        if pub_utc > cutoff and not (is_backfill_market and entry.get("has_explicit_published_at") is not True):
            raise Invalid(f"v4_claim_time_travel_ref:{ref}")
        if not is_backfill_market and rec_utc > cutoff:
            raise Invalid(f"v4_claim_time_travel_ref:{ref}")
        # Enforce local_storage permission on cited evidence
        perms = entry.get("permissions")
        if isinstance(perms, Mapping) and perms.get("local_storage") is not True:
            raise Invalid(f"v4_claim_cites_unpermitted_evidence:{ref}")
        ev_entries.append(entry)

    # N02 / P0-05: forbid ANY post-close (or unverified-publish-time) event from explaining pre_close intraday moves
    if normalized["kind"] == "attribution" and normalized["time_window"] == "pre_close":
        for entry in ev_entries:
            if entry.get("evidence_kind") == "event":
                pub_raw = entry.get("published_at_utc")
                if pub_raw is None or normalize_utc_key(str(pub_raw)) > close_utc:
                    raise Invalid(f"v4_post_close_event_cannot_explain_intraday:{normalized['claim_id']}")

    return normalized


def compute_snapshot_deltas(
    *,
    prior_snapshot: Mapping[str, Any] | None,
    market_analysis: Mapping[str, Any],
    events_analysis: Mapping[str, Any],
    judgment_settlements: Sequence[Mapping[str, Any]],
    tracked_changes: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Compute canonical 8-type structured Deltas vs prior frozen snapshot without duplicating unchanged items."""
    deltas: list[dict[str, Any]] = []

    def _add(
        delta_type: str,
        domain: str,
        subject_id: str,
        summary: str,
        evidence_refs: Sequence[str],
        prior_value: Any = None,
        current_value: Any = None,
    ) -> None:
        if delta_type not in ALLOWED_DELTA_TYPES:
            raise Invalid(f"v4_invalid_delta_type:{delta_type}")
        item = {
            "delta_type": delta_type,
            "domain": domain,
            "subject_id": subject_id,
            "summary": summary,
            "prior_value": _json_safe(prior_value),
            "current_value": _json_safe(current_value),
            "evidence_refs": list(evidence_refs),
        }
        item["delta_id"] = f"dlt_{digest(item)[:16]}"
        deltas.append(item)

    prior_sectors: dict[str, Mapping[str, Any]] = {}
    prior_anomalies: set[tuple[str, str]] = set()
    prior_events: dict[str, Mapping[str, Any]] = {}
    if prior_snapshot is not None:
        pm = prior_snapshot.get("market_analysis") or {}
        for row in pm.get("sectors") or []:
            prior_sectors[str(row["sector_code"])] = row
        for anom in pm.get("anomalies") or []:
            prior_anomalies.add((str(anom["anomaly_type"]), str(anom["subject_id"])))
        pe = prior_snapshot.get("events_analysis") or {}
        for ev in pe.get("all_candidates") or []:
            prior_events[str(ev["event_id"])] = ev
            for mid in (ev.get("merged_event_ids") or []):
                if mid:
                    prior_events[str(mid)] = ev

    state_rank = {
        "relative_weak": 0,
        "relative_improving": 1,
        "strength_weakening": 2,
        "sustained_strong": 3,
    }
    market_ref = str(market_analysis.get("market_evidence_ref") or "mkt:unknown")

    # 1. Sector state transitions
    for sec in market_analysis.get("sectors") or []:
        sc = str(sec["sector_code"])
        cur_state = sec.get("confirmed_state")
        prev_sec = prior_sectors.get(sc)
        prev_state = prev_sec.get("confirmed_state") if prev_sec is not None else None
        if cur_state is None:
            continue
        if prev_state is None:
            _add(
                "added",
                "sector_state",
                sc,
                f"{sec['name_zh']}首次确认进入{sec['confirmed_state_zh']}状态",
                [market_ref],
                prior_value=None,
                current_value=cur_state,
            )
        elif cur_state != prev_state:
            if sec.get("immediate_downgraded") or (prev_state == "sustained_strong" and cur_state == "relative_weak"):
                dtype = "reversed"
            elif state_rank.get(cur_state, 0) > state_rank.get(prev_state, 0):
                dtype = "strengthened"
            else:
                dtype = "weakened"
            _add(
                dtype,
                "sector_state",
                sc,
                f"{sec['name_zh']}状态由{prev_sec.get('confirmed_state_zh', prev_state)}转为{sec['confirmed_state_zh']}",
                [market_ref],
                prior_value=prev_state,
                current_value=cur_state,
            )

    # 2. Newly triggered Wave 0 anomalies
    for anom in market_analysis.get("anomalies") or []:
        key = (str(anom["anomaly_type"]), str(anom["subject_id"]))
        if key not in prior_anomalies:
            _add(
                "added",
                "market_anomaly",
                str(anom["subject_id"]),
                str(anom["summary"]),
                [market_ref],
                prior_value=None,
                current_value=anom["anomaly_type"],
            )

    # 3. Events lifecycle & state changes
    for ev in events_analysis.get("all_candidates") or []:
        eid = str(ev["event_id"])
        if ev.get("decision") == "filtered_noise":
            continue
        prev_ev = prior_events.get(eid)
        if prev_ev is None:
            for mid in (ev.get("merged_event_ids") or []):
                if str(mid) in prior_events:
                    prev_ev = prior_events[str(mid)]
                    break
        ev_refs = list(ev.get("evidence_refs") or [])
        if not ev_refs:
            continue
        status = str(ev.get("effective_status") or "")
        is_inconsistent_unverified = ev.get("decision") == "unverified_queue"
        has_valid_actual_date = bool(
            type(ev.get("actual_event_date")) is str
            and len(str(ev.get("actual_event_date"))) == 10
        )
        can_emit_realized = bool(
            status == "confirmed"
            and not is_inconsistent_unverified
            and has_valid_actual_date
            and ev.get("has_tier_a_confirmation") is True
            and int((ev.get("scores_6d") or {}).get("C", 0)) >= 2
        )
        if prev_ev is None:
            if status == "cancelled":
                dtype = "cancelled"
            elif status == "rescheduled":
                dtype = "delayed"
            elif can_emit_realized and ev.get("time_bucket") == "TODAY_OR_PAST":
                dtype = "realized"
            else:
                dtype = "added"
            _add(
                dtype,
                "event",
                eid,
                f"新增跟踪事件：{ev['title']}",
                ev_refs,
                prior_value=None,
                current_value={"status": status, "event_date": ev.get("effective_event_date")},
            )
        else:
            prev_status = str(prev_ev.get("effective_status") or "")
            prev_date = prev_ev.get("effective_event_date")
            cur_date = ev.get("effective_event_date")
            if status != prev_status:
                if can_emit_realized:
                    dtype = "realized"
                elif status == "cancelled":
                    dtype = "cancelled"
                elif status == "rescheduled":
                    dtype = "delayed"
                else:
                    dtype = "revised"
                _add(
                    dtype,
                    "event",
                    eid,
                    f"事件状态变更（{prev_status}→{status}）：{ev['title']}",
                    ev_refs,
                    prior_value=prev_status,
                    current_value=status,
                )
            elif cur_date != prev_date and cur_date is not None and prev_date is not None:
                dtype = "delayed" if str(cur_date) > str(prev_date) else "revised"
                _add(
                    dtype,
                    "event",
                    eid,
                    f"事件日期调整（{prev_date}→{cur_date}）：{ev['title']}",
                    ev_refs,
                    prior_value=prev_date,
                    current_value=cur_date,
                )
            elif int(ev.get("revision", 0)) > int(prev_ev.get("revision", 0)):
                _add(
                    "revised",
                    "event",
                    eid,
                    f"事件信息修订：{ev['title']}",
                    ev_refs,
                    prior_value=int(prev_ev.get("revision", 0)),
                    current_value=int(ev.get("revision", 0)),
                )

    # 4. Judgment settlements
    for js in judgment_settlements:
        new_st = str(js.get("new_status") or "")
        if new_st == "realized":
            _add(
                "realized",
                "judgment",
                str(js["judgment_id"]),
                f"历史判断已兑现：{js['statement']}",
                list(js.get("evidence_refs") or [market_ref]),
                prior_value=js.get("prior_status"),
                current_value=new_st,
            )
        elif new_st == "invalidated":
            _add(
                "reversed",
                "judgment",
                str(js["judgment_id"]),
                f"历史判断已失效：{js['statement']}（原因：{js.get('error_reason', '证伪条件触发')}）",
                list(js.get("evidence_refs") or [market_ref]),
                prior_value=js.get("prior_status"),
                current_value=new_st,
            )
        elif new_st == "expired_insufficient_evidence":
            _add(
                "revised",
                "judgment",
                str(js["judgment_id"]),
                f"历史判断到期证据不足：{js['statement']}",
                list(js.get("evidence_refs") or [market_ref]),
                prior_value=js.get("prior_status"),
                current_value=new_st,
            )

    # 5. Tracked watchlist event updates (already filtered to true deltas; cancelled maps to cancelled!)
    for tc in tracked_changes:
        t_change = str(tc.get("delta_type") or "revised")
        if t_change not in ALLOWED_DELTA_TYPES:
            t_change = "revised"
        _add(
            t_change,
            "tracked_event",
            str(tc["tracked_id"]),
            str(tc["summary"]),
            list(tc.get("evidence_refs") or [market_ref]),
            prior_value=tc.get("prior_status"),
            current_value=tc.get("current_status"),
        )

    return deltas


def build_evidence_registry(
    *,
    market_snapshot: Mapping[str, Any] | None = None,
    market_snapshots: Sequence[Mapping[str, Any]] | None = None,
    events: Sequence[Mapping[str, Any]],
    as_of_utc: str,
    policy: Mapping[str, Mapping[str, bool]] | None = None,
) -> dict[str, dict[str, Any]]:
    """Build deterministic evidence registry with true PIT timestamps and fail-closed 4D permission flags."""
    cutoff = normalize_utc_key(as_of_utc)
    registry: dict[str, dict[str, Any]] = {}

    all_mkt_snaps: list[Mapping[str, Any]] = []
    if market_snapshots is not None:
        all_mkt_snaps = list(market_snapshots)
    elif market_snapshot is not None:
        all_mkt_snaps = [market_snapshot]

    if all_mkt_snaps:
        cur_snap = market_snapshot if market_snapshot is not None else all_mkt_snaps[-1]
        window_licenses = collect_market_snapshot_licenses(all_mkt_snaps)
        window_perms = _evaluate_all_purposes(window_licenses, policy=policy)
        domains = cur_snap.get("domains") or {}

        explicit_pubs: list[str] = []
        rec_times: list[str] = []
        for d in domains.values():
            if d.get("received_at_utc"):
                rec_times.append(normalize_utc_key(str(d["received_at_utc"])))
            p_utc = _extract_domain_published_utc(d)
            if p_utc is not None:
                explicit_pubs.append(p_utc)
                if p_utc > cutoff:
                    raise Invalid(f"v4_market_published_time_travel:{p_utc}>{cutoff}")

        latest_rec = max(rec_times) if rec_times else cutoff
        has_explicit_pub = bool(explicit_pubs)
        effective_pub = max(explicit_pubs) if has_explicit_pub else latest_rec
        replay_tag = str(cur_snap.get("replay_tag", "point_in_time"))
        all_post_cutoff_are_backfill = all(
            normalize_utc_key(str(d["received_at_utc"])) <= cutoff or d.get("origin_kind") == "historical_backfill"
            for d in domains.values()
            if d.get("received_at_utc")
        )
        backfill_assisted = bool(
            latest_rec > cutoff and replay_tag == "backfill_assisted_replay" and all_post_cutoff_are_backfill
        )
        if latest_rec > cutoff and not backfill_assisted:
            raise Invalid(f"v4_market_evidence_time_travel:{latest_rec}>{cutoff}")

        mkt_ref = f"mkt:{cur_snap['trade_date']}:{cur_snap['core_batch_id']}"
        clean_window_lics = sorted({str(x) for x in window_licenses if x is not None})
        registry[mkt_ref] = {
            "evidence_ref": mkt_ref,
            "evidence_kind": "market",
            "trade_date": cur_snap["trade_date"],
            "batch_id": cur_snap["core_batch_id"],
            "contributing_batch_ids": sorted(
                {str(s["core_batch_id"]) for s in all_mkt_snaps if s.get("core_batch_id")}
            ),
            "source_ids": sorted(
                {str(d["source_id"]) for s in all_mkt_snaps for d in (s.get("domains") or {}).values() if d.get("source_id")}
            ),
            "source_licenses": clean_window_lics,
            "has_missing_domain_license": any(x is None for x in window_licenses),
            "published_at_utc": effective_pub,
            "has_explicit_published_at": has_explicit_pub,
            "received_at_utc": latest_rec,
            "store_origin": cur_snap.get("store_origin", "v4_market"),
            "replay_tag": replay_tag,
            "backfill_assisted": backfill_assisted,
            "permissions": window_perms,
        }

    for ev in events:
        for er in ev.get("evidence") or []:
            ref = f"ev:{er['evidence_id']}"
            pub_utc = normalize_utc_key(str(er["published_at_utc"]))
            rec_utc = normalize_utc_key(str(er["received_at_utc"]))
            if pub_utc > cutoff or rec_utc > cutoff:
                raise Invalid(f"v4_event_evidence_time_travel:{ref}")
            raw_lic = er.get("source_license")
            lic_list = [raw_lic] if raw_lic is not None else [None]
            registry[ref] = {
                "evidence_ref": ref,
                "evidence_kind": "event",
                "event_id": str(ev["event_id"]),
                "evidence_id": str(er["evidence_id"]),
                "source_id": str(er.get("source_id") or ""),
                "source_tier": str(er.get("source_tier") or ""),
                "source_licenses": [str(raw_lic)] if (type(raw_lic) is str and raw_lic.strip()) else [],
                "locator": str(er.get("locator") or ""),
                "title": str(er.get("title") or ""),
                "published_at_utc": pub_utc,
                "received_at_utc": rec_utc,
                "store_origin": str(er.get("store_origin") or "v4_events"),
                "permissions": _evaluate_all_purposes(lic_list, policy=policy),
            }

    return registry


def recompute_snapshot_identity(snapshot: Mapping[str, Any]) -> tuple[str, str]:
    """Recompute deterministic (snapshot_id, snapshot_digest) directly from canonical snapshot body (rejects extra unhashed keys)."""
    allowed_keys = frozenset(_SNAPSHOT_CORE_KEYS) | frozenset({"snapshot_id", "snapshot_digest"})
    extra = sorted(set(snapshot.keys()) - allowed_keys)
    if extra:
        raise Invalid(f"v4_snapshot_unexpected_keys:{','.join(extra)}")
    missing = [k for k in _SNAPSHOT_CORE_KEYS if k not in snapshot]
    if missing:
        raise Invalid(f"v4_snapshot_missing_core_keys:{','.join(missing)}")
    core_body = _json_safe({k: snapshot[k] for k in _SNAPSHOT_CORE_KEYS})
    snap_digest = digest(core_body)
    td = str(core_body["trade_date"])
    rk = str(core_body["record_kind"])
    snapshot_id = f"snap_{td.replace('-', '')}_{rk}_{snap_digest[:12]}"
    return snapshot_id, snap_digest


def build_research_snapshot(
    *,
    trade_date: str,
    as_of_utc: str,
    record_kind: str,
    input_record_kind: str | None = None,
    market_snapshot: Mapping[str, Any] | None,
    market_analysis: Mapping[str, Any],
    events_analysis: Mapping[str, Any],
    judgment_settlements: Sequence[Mapping[str, Any]],
    tracked_changes: Sequence[Mapping[str, Any]],
    scenarios: Sequence[Mapping[str, Any]],
    claims: Sequence[Mapping[str, Any]],
    evidence_registry: Mapping[str, Mapping[str, Any]],
    prior_snapshot: Mapping[str, Any] | None = None,
    window_has_backfill: bool = False,
    prior_has_backfill: bool = False,
    coverage_gaps: Sequence[str] = (),
    v4_contract: V4Contract | None = None,
    v2_taxonomy: V2Taxonomy | None = None,
    v2_contract: V2Contract | None = None,
    v3_contract: V3ExtensionContract | None = None,
) -> dict[str, Any]:
    """Assemble and freeze a deterministic V4 Layer-1 ResearchSnapshot with digest & backfill propagation."""
    rk = validate_record_kind(record_kind)
    in_rk = validate_record_kind(input_record_kind if input_record_kind is not None else rk)
    # R3-P0-01: Formal output MUST strictly verify explicit 'formal' record_kind on input, market snapshot & prior snapshot!
    if rk == "formal":
        if in_rk != "formal":
            raise Invalid(f"v4_formal_cannot_consume_non_formal_input:{in_rk}")
        if market_snapshot is not None and market_snapshot.get("record_kind") != "formal":
            raise Invalid(f"v4_formal_cannot_consume_non_formal_market:{market_snapshot.get('record_kind')}")
        if prior_snapshot is not None and prior_snapshot.get("record_kind") != "formal":
            raise Invalid(f"v4_formal_cannot_consume_non_formal_prior:{prior_snapshot.get('record_kind')}")

    cutoff = normalize_utc_key(as_of_utc)
    v2_tax = v2_taxonomy if v2_taxonomy is not None else load_v2_taxonomy()
    v2_con = v2_contract if v2_contract is not None else load_v2_contract()
    v3_con = v3_contract if v3_contract is not None else load_v3_extension_contract(
        v2_contract=v2_con, v2_taxonomy=v2_tax
    )
    v4_con = v4_contract if v4_contract is not None else load_v4_contract(
        v2_contract=v2_con, v2_taxonomy=v2_tax, v3_contract=v3_con
    )
    fp = v4_contract_fingerprint(
        v4_contract=v4_con, v2_taxonomy=v2_tax, v2_contract=v2_con, v3_contract=v3_con
    )

    validated_claims = [
        validate_research_claim(c, evidence_registry=evidence_registry, as_of_utc=cutoff, trade_date=trade_date)
        for c in claims
    ]
    deltas = compute_snapshot_deltas(
        prior_snapshot=prior_snapshot,
        market_analysis=market_analysis,
        events_analysis=events_analysis,
        judgment_settlements=judgment_settlements,
        tracked_changes=tracked_changes,
    )

    base_replay_tag = (
        str(market_snapshot.get("replay_tag", "point_in_time")) if market_snapshot is not None else "missing_market"
    )
    market_domains_have_backfill = bool(
        market_snapshot is not None
        and any(
            d.get("origin_kind") == "historical_backfill"
            for d in (market_snapshot.get("domains") or {}).values()
            if isinstance(d, Mapping)
        )
    )
    prior_was_backfill = bool(
        prior_has_backfill
        or (prior_snapshot is not None and str(prior_snapshot.get("replay_tag", "")) == "backfill_assisted_replay")
    )
    has_any_backfill = bool(
        base_replay_tag == "backfill_assisted_replay"
        or market_domains_have_backfill
        or window_has_backfill
        or prior_was_backfill
    )
    replay_tag = "backfill_assisted_replay" if has_any_backfill else base_replay_tag

    eligible_for_forward = bool(
        rk == "formal"
        and in_rk == "formal"
        and market_snapshot is not None
        and market_snapshot.get("record_kind") == "formal"
        and (prior_snapshot is None or prior_snapshot.get("record_kind") == "formal")
        and market_snapshot.get("eligible_for_forward_stats") is True
        and replay_tag == "point_in_time"
        and not has_any_backfill
    )

    gaps: list[str] = []
    for g in list(coverage_gaps) + list(market_analysis.get("coverage_gaps") or []) + list(
        events_analysis.get("coverage_gaps") or []
    ):
        gs = str(g).strip()
        if gs and gs not in gaps:
            gaps.append(gs)

    core_body = _json_safe(
        {
            "schema_version": 1,
            "layer_id": "intelligence_core",
            "trade_date": trade_date,
            "as_of_utc": cutoff,
            "record_kind": rk,
            "replay_tag": replay_tag,
            "eligible_for_forward_stats": eligible_for_forward,
            "v4_contract_fingerprint": fp,
            "prior_snapshot_id": prior_snapshot["snapshot_id"] if prior_snapshot is not None else None,
            "market_analysis": market_analysis,
            "events_analysis": events_analysis,
            "judgment_settlements": list(judgment_settlements),
            "tracked_changes": list(tracked_changes),
            "scenarios": list(scenarios),
            "deltas": deltas,
            "claims": validated_claims,
            "coverage_gaps": gaps,
            "evidence_registry": evidence_registry,
        }
    )
    snapshot_id, snap_digest = recompute_snapshot_identity(core_body)
    return {
        "snapshot_id": snapshot_id,
        "snapshot_digest": snap_digest,
        **core_body,
    }
